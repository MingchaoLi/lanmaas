package service

import (
	"fmt"
	"net/http"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/gin-gonic/gin"
)

// DecideRelayRetry is the single retry decision for relay attempts. The reason
// is recorded in the request policy decision events of the log details.
func DecideRelayRetry(c *gin.Context, err *types.NewAPIError, retryTimes int) PolicyDecision {
	if err == nil {
		return PolicyDecision{Action: "stop", Reason: "request_completed", Source: "system"}
	}
	if c != nil && c.Writer != nil && c.Writer.Written() && c.Writer.Status() != http.StatusSwitchingProtocols {
		return PolicyDecision{Action: "stop", Reason: "response_committed", Source: "system"}
	}
	if ShouldSkipRetryAfterChannelAffinityFailure(c) {
		source := RequestPolicy(c).SessionModeSource
		if source == "" {
			source = "session_rule"
		}
		return PolicyDecision{Action: "stop", Reason: "strict_session", Source: source}
	}
	if GetChannelConstraints(c).SuppressesRetry() {
		return PolicyDecision{Action: "stop", Reason: "pinned_channel", Source: "channel_constraint"}
	}
	if types.IsChannelError(err) {
		return PolicyDecision{Action: "retry", Reason: "channel_error", Source: "system"}
	}
	if types.IsSkipRetryError(err) {
		return PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}
	}
	if retryTimes <= 0 {
		return PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}
	}
	code := err.StatusCode
	if code >= 200 && code < 300 {
		return PolicyDecision{Action: "stop", Reason: "system_retry_exclusion", Source: "system"}
	}
	if code < 100 || code > 599 {
		return PolicyDecision{Action: "retry", Reason: "unrecognized_status", Source: "system"}
	}
	if operation_setting.IsAlwaysSkipRetryCode(err.GetErrorCode()) || operation_setting.IsAlwaysSkipRetryStatusCode(code) {
		return PolicyDecision{Action: "stop", Reason: "system_retry_exclusion", Source: "system"}
	}
	if operation_setting.ShouldRetryByStatusCode(code) {
		return PolicyDecision{Action: "retry", Reason: "retry_status_matched", Source: "global"}
	}
	return PolicyDecision{Action: "stop", Reason: "status_not_retryable", Source: "global"}
}

func ShouldRetryRelayError(c *gin.Context, openaiErr *types.NewAPIError, retryTimes int) bool {
	return DecideRelayRetry(c, openaiErr, retryTimes).Action == "retry"
}

// upstreamRequestTrace keeps attribution available even if writing the log fails.
func upstreamRequestTrace(c *gin.Context, channelID, statusCode int) map[string]any {
	event := map[string]any{
		"channel_id":                 channelID,
		"status_code":                statusCode,
		"request_id":                 c.GetString(common.RequestIdKey),
		"upstream_request_id":        c.GetString(common.UpstreamRequestIdKey),
		"upstream_request_id_source": UpstreamRequestIDSource(c),
	}
	if alternates, exists := c.Get(upstreamRequestIDAlternatesKey); exists && alternates != nil {
		event[upstreamRequestIDAlternatesKey] = alternates
	}
	return event
}

func logUpstreamUsageAnomaly(c *gin.Context, channelID, statusCode int, issue *relaycommon.UpstreamUsageIssue) {
	event := upstreamRequestTrace(c, channelID, statusCode)
	event["upstream_usage_issue"] = issue
	logger.LogError(c, common.LogText("upstream usage anomaly: %s", common.GetJsonString(event)))
}

// relayErrorLogCode keeps provider-controlled error codes safe for logs and policy events.
func relayErrorLogCode(err *types.NewAPIError) string {
	code := string(err.GetErrorCode())
	if len(code) > 128 {
		return string(types.ErrorCodeBadResponse)
	}
	for _, char := range code {
		if ('a' <= char && char <= 'z') || ('A' <= char && char <= 'Z') || ('0' <= char && char <= '9') ||
			char == '_' || char == '-' || char == '.' || char == ':' {
			continue
		}
		return string(types.ErrorCodeBadResponse)
	}
	return string(PublicRelayErrorCode(err.GetErrorCode()))
}

func ProcessChannelError(c *gin.Context, channelError types.ChannelError, err *types.NewAPIError, relayInfo *relaycommon.RelayInfo) {
	if err == nil {
		return
	}
	RecordRelayDiagnosticFailure(c, "relay", err)
	upstreamURLs := common.UpstreamAddresses(c)
	var usageIssue *relaycommon.UpstreamUsageIssue
	if relayInfo != nil {
		usageIssue = relayInfo.UpstreamUsageIssue
	}
	hasUpstreamTrace := c.GetString(common.UpstreamRequestIdKey) != "" && UpstreamRequestIDSource(c) != ""
	publicErr := PublicRelayError(err)
	recordRelayFailedAnomaly(c, channelError.ChannelId, err, relayInfo, hasUpstreamTrace)
	switch {
	case usageIssue != nil:
		logUpstreamUsageAnomaly(c, channelError.ChannelId, err.StatusCode, usageIssue)
	case hasUpstreamTrace:
		event := upstreamRequestTrace(c, channelError.ChannelId, err.StatusCode)
		event["error_code"] = relayErrorLogCode(err)
		event["message"] = common.LocalLogPreview(publicErr.MaskSensitiveError(upstreamURLs...))
		logger.LogError(c, common.LogText("upstream request error: %s", common.GetJsonString(event)))
	default:
		logger.LogError(c, common.LogText("channel error (channel #%d, status code: %d): %s", channelError.ChannelId, err.StatusCode, common.LocalLogPreview(publicErr.MaskSensitiveErrorWithStatusCode(upstreamURLs...))))
	}
	if ShouldDisableChannel(err) && channelError.AutoBan {
		reason := publicErr.MaskSensitiveErrorWithStatusCode(upstreamURLs...)
		gopool.Go(func() {
			DisableChannel(channelError, reason)
		})
	}

	// Keep confirmed usage anomalies and traceable upstream failures even
	// when general error logging is disabled. Use the same insert per attempt.
	recordError := types.IsRecordErrorLog(err)
	generalErrorLog := recordError && constant.ErrorLogEnabled
	if usageIssue != nil || generalErrorLog || (recordError && hasUpstreamTrace) {
		userId := c.GetInt("id")
		tokenName := c.GetString("token_name")
		modelName := c.GetString("original_model")
		tokenId := c.GetInt("token_id")
		userGroup := c.GetString("group")
		other := model.NewLogOther()
		if c.Request != nil && c.Request.URL != nil {
			other.SetPublic("request_path", c.Request.URL.Path)
		}
		other.SetPublic("error_type", publicErr.GetErrorType())
		other.SetPublic("error_code", relayErrorLogCode(err))
		other.SetPublic("status_code", err.StatusCode)
		AppendRelayLogAdminInfo(c, relayInfo, other)
		AppendResponseModelLogInfo(relayInfo, other)
		AppendTaskPluginContextAuditInfo(c, other)
		startTime := common.GetContextKeyTime(c, constant.ContextKeyRequestStartTime)
		if startTime.IsZero() {
			startTime = time.Now()
		}
		useTimeSeconds := int(time.Since(startTime).Seconds())
		var content string
		switch {
		case usageIssue != nil:
			content = fmt.Sprintf("status_code=%d, upstream usage anomaly (%s)", err.StatusCode, usageIssue.Code)
		case generalErrorLog:
			content = publicErr.MaskSensitiveErrorWithStatusCode(upstreamURLs...)
		default:
			content = fmt.Sprintf("status_code=%d, upstream request failed", err.StatusCode)
		}
		model.RecordErrorLog(c, userId, channelError.ChannelId, modelName, tokenName, content, tokenId, useTimeSeconds, common.GetContextKeyBool(c, constant.ContextKeyIsStream), userGroup, other)
	}
}
