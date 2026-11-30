package controller

import (
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// logFilterFromQuery reads the log search shared by the log list and the log
// export. Username and channel are read only for administrators.
func logFilterFromQuery(c *gin.Context, admin bool) model.LogFilter {
	logType, _ := strconv.Atoi(c.Query("type"))
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	filter := model.LogFilter{
		Type:              logType,
		StartTimestamp:    startTimestamp,
		EndTimestamp:      endTimestamp,
		ModelName:         c.Query("model_name"),
		TokenName:         c.Query("token_name"),
		Group:             c.Query("group"),
		RequestId:         c.Query("request_id"),
		UpstreamRequestId: c.Query("upstream_request_id"),
	}
	if admin {
		filter.Username = c.Query("username")
		filter.Channel, _ = strconv.Atoi(c.Query("channel"))
		filter.UpstreamUsageIssueOnly = c.Query("upstream_usage_issue_only") == "true"
	}
	return filter
}

func allowUpstreamUsageIssueFilter(c *gin.Context, all bool) bool {
	if c.Query("upstream_usage_issue_only") != "true" || (all && c.GetInt("role") >= common.RoleAdminUser) {
		return true
	}
	common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters: {{error}}", map[string]any{
		"error": "the upstream usage anomaly filter requires the administrator log view",
	}))
	return false
}

func limitUpstreamUsageIssueRange(filter *model.LogFilter) error {
	const maxDays = 1
	const daySeconds = 24 * 3600
	now := common.GetTimestamp()
	if filter.EndTimestamp == 0 || filter.EndTimestamp > now {
		filter.EndTimestamp = now
	}
	if filter.StartTimestamp == 0 && filter.EndTimestamp > 0 {
		filter.StartTimestamp = max(1, filter.EndTimestamp-3600)
	}
	if filter.StartTimestamp <= 0 || filter.StartTimestamp > filter.EndTimestamp {
		return common.NewMessage("End time must be after start time")
	}
	if filter.EndTimestamp-filter.StartTimestamp > daySeconds {
		return common.NewMessage("The time range cannot exceed {{days}} days", map[string]any{"days": maxDays})
	}
	return nil
}

// limitLogTimeRange returns the start of a log or dashboard search kept within
// the longest log time range. A missing start reaches back the whole range, and
// time after now does not count toward it.
func limitLogTimeRange(startTimestamp int64, endTimestamp int64) (int64, error) {
	maxRange := operation_setting.GetLogSetting().MaxRangeSeconds()
	end := common.GetTimestamp()
	if endTimestamp != 0 {
		end = min(end, endTimestamp)
	}
	if startTimestamp < 0 || end < startTimestamp {
		return 0, common.NewMessage("End time must be after start time")
	}
	if startTimestamp == 0 {
		return max(0, end-maxRange), nil
	}
	if end-startTimestamp > maxRange {
		return 0, common.NewMessage("The time range cannot exceed {{days}} days", map[string]any{"days": maxRange / (24 * 60 * 60)})
	}
	return startTimestamp, nil
}

func GetAllLogs(c *gin.Context) {
	if !allowUpstreamUsageIssueFilter(c, true) {
		return
	}
	pageInfo := common.GetPageQuery(c)
	filter := logFilterFromQuery(c, true)
	ctx := c.Request.Context()
	if filter.UpstreamUsageIssueOnly {
		if err := limitUpstreamUsageIssueRange(&filter); err != nil {
			common.ApiErrorStatus(c, http.StatusBadRequest, err)
			return
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	logs, total, err := model.GetAllLogs(ctx, filter, pageInfo.GetStartIdx(), pageInfo.GetPageSize())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if c.GetInt("role") < common.RoleRootUser {
		model.FormatAdminLogs(logs)
	} else {
		model.FormatRootLogs(logs)
	}
	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(logs)
	common.ApiSuccess(c, pageInfo)
	return
}

func GetUserLogs(c *gin.Context) {
	if !allowUpstreamUsageIssueFilter(c, false) {
		return
	}
	pageInfo := common.GetPageQuery(c)
	filter := logFilterFromQuery(c, false)
	if c.GetInt("role") < common.RoleAdminUser {
		startTimestamp, err := limitLogTimeRange(filter.StartTimestamp, filter.EndTimestamp)
		if err != nil {
			common.ApiError(c, err)
			return
		}
		filter.StartTimestamp = startTimestamp
	}
	logs, total, err := model.GetUserLogs(c.GetInt("id"), filter, pageInfo.GetStartIdx(), pageInfo.GetPageSize())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	pageInfo.SetTotal(int(total))
	pageInfo.SetItems(logs)
	common.ApiSuccess(c, pageInfo)
	return
}

// ExportAllLogs streams every user's logs matching the search.
func ExportAllLogs(c *gin.Context) {
	if !allowUpstreamUsageIssueFilter(c, true) {
		return
	}
	exportLogs(c, true)
}

// ExportUserLogs streams the caller's own logs matching the search.
func ExportUserLogs(c *gin.Context) {
	if !allowUpstreamUsageIssueFilter(c, false) {
		return
	}
	if c.GetInt("role") < common.RoleAdminUser && !operation_setting.GetLogSetting().UserExportEnabled {
		common.ApiErrorT(c, "Log export is disabled")
		return
	}
	exportLogs(c, false)
}

// exportLogs streams log records, then returns the row count or failure.
func exportLogs(c *gin.Context, all bool) {
	if c.Query("summary_by") != "" {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters: {{error}}", map[string]any{
			"error": "monthly export is available under Reconciliation",
		}))
		return
	}
	filter := logFilterFromQuery(c, all)
	if filter.UpstreamUsageIssueOnly {
		if err := limitUpstreamUsageIssueRange(&filter); err != nil {
			common.ApiErrorStatus(c, http.StatusBadRequest, err)
			return
		}
	} else {
		startTimestamp, err := limitLogTimeRange(filter.StartTimestamp, filter.EndTimestamp)
		if err != nil {
			common.ApiError(c, err)
			return
		}
		filter.StartTimestamp = startTimestamp
	}

	userId := c.GetInt("id")
	release, ok, err := service.AcquireLogExportLock(userId)
	if err != nil {
		common.SysError(common.LogText("failed to lock log export: %s", err.Error()))
		common.ApiErrorT(c, "Failed to export logs")
		return
	}
	if !ok {
		common.ApiErrorT(c, "Another log export is running. Try again after it finishes.")
		return
	}
	defer release()

	c.Header("Content-Type", "application/x-ndjson; charset=utf-8")
	c.Header("Cache-Control", "no-store")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)

	count := 0
	includeEvidence := all && c.GetInt("role") >= common.RoleRootUser && !c.GetBool("use_access_token") && c.Query("include_diagnostics") == "true"
	if includeEvidence {
		if err := recordRelayEvidenceAccess(c, "relay_evidence.export", "", true, http.StatusOK); err != nil {
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
	}
	writeLog := func(log *model.Log) error {
		var record any = log
		if includeEvidence {
			var diagnostic any
			if gjson.Get(log.Other, "admin_info.relay_diagnostic_capture").String() == "disabled" {
				// This request's immutable capture setting excludes raw evidence.
				// Historical rows without the marker still consult shared storage.
				diagnostic = gin.H{"reason": "not_captured_pending_expired_or_evicted"}
			} else {
				evidence, evidenceErr := service.ReadRelayEvidence(log.RequestId)
				if evidenceErr == nil {
					if decodeErr := common.Unmarshal(evidence, &diagnostic); decodeErr != nil {
						diagnostic = gin.H{"reason": "invalid_evidence_file"}
					}
				} else {
					diagnostic = gin.H{"reason": evidenceErr.Error()}
				}
			}
			record = struct {
				*model.Log
				Diagnostics any `json:"diagnostics"`
			}{log, diagnostic}
		}
		line, err := common.Marshal(record)
		if err != nil {
			return err
		}
		if _, err := c.Writer.Write(append(line, '\n')); err != nil {
			return err
		}
		count++
		return nil
	}
	ctx := c.Request.Context()
	if filter.UpstreamUsageIssueOnly {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	if all {
		err = model.StreamAllLogs(ctx, filter, c.GetInt("role"), writeLog)
	} else {
		err = model.StreamUserLogs(ctx, userId, filter, writeLog)
	}
	if c.Request.Context().Err() != nil {
		return
	}
	// The status is already sent, so the result object becomes the last line.
	if err != nil {
		common.SysError(common.LogText("failed to export logs: %s", err.Error()))
		common.ApiErrorT(c, "Failed to export logs")
		return
	}
	common.ApiSuccess(c, gin.H{"count": count})
}

// Deprecated: SearchAllLogs 已废弃，前端未使用该接口。
func SearchAllLogs(c *gin.Context) {
	common.ApiErrorT(c, "This API is deprecated")
}

// Deprecated: SearchUserLogs 已废弃，前端未使用该接口。
func SearchUserLogs(c *gin.Context) {
	common.ApiErrorT(c, "This API is deprecated")
}

func GetLogByKey(c *gin.Context) {
	tokenId := c.GetInt("token_id")
	if tokenId == 0 {
		common.ApiErrorI18n(c, i18n.MsgTokenInvalid)
		return
	}
	logs, err := model.GetLogByTokenId(tokenId)
	if err != nil {
		c.JSON(200, gin.H{
			"success": false,
			"message": err.Error(),
		})
		return
	}
	c.JSON(200, gin.H{
		"success": true,
		"message": "",
		"data":    logs,
	})
}

func GetLogsStat(c *gin.Context) {
	logType, _ := strconv.Atoi(c.Query("type"))
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	tokenName := c.Query("token_name")
	username := c.Query("username")
	modelName := c.Query("model_name")
	channel, _ := strconv.Atoi(c.Query("channel"))
	group := c.Query("group")
	stat, err := model.SumUsedQuota(logType, startTimestamp, endTimestamp, modelName, username, tokenName, channel, group)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	//tokenNum := model.SumUsedToken(logType, startTimestamp, endTimestamp, modelName, username, "")
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data": gin.H{
			"quota": stat.Quota,
			"rpm":   stat.Rpm,
			"tpm":   stat.Tpm,
		},
	})
	return
}

func GetLogsSelfStat(c *gin.Context) {
	username := c.GetString("username")
	logType, _ := strconv.Atoi(c.Query("type"))
	startTimestamp, _ := strconv.ParseInt(c.Query("start_timestamp"), 10, 64)
	endTimestamp, _ := strconv.ParseInt(c.Query("end_timestamp"), 10, 64)
	if c.GetInt("role") < common.RoleAdminUser {
		var err error
		if startTimestamp, err = limitLogTimeRange(startTimestamp, endTimestamp); err != nil {
			common.ApiError(c, err)
			return
		}
	}
	tokenName := c.Query("token_name")
	modelName := c.Query("model_name")
	channel, _ := strconv.Atoi(c.Query("channel"))
	group := c.Query("group")
	quotaNum, err := model.SumUsedQuota(logType, startTimestamp, endTimestamp, modelName, username, tokenName, channel, group)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	//tokenNum := model.SumUsedToken(logType, startTimestamp, endTimestamp, modelName, username, tokenName)
	c.JSON(200, gin.H{
		"success": true,
		"message": "",
		"data": gin.H{
			"quota": quotaNum.Quota,
			"rpm":   quotaNum.Rpm,
			"tpm":   quotaNum.Tpm,
			//"token": tokenNum,
		},
	})
	return
}

// GetRelayDiagnosticEvidence exposes bounded, redacted evidence to roots only.
func GetRelayDiagnosticEvidence(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	if c.GetInt("role") < common.RoleRootUser || c.GetBool("use_access_token") {
		_ = recordRelayEvidenceAccess(c, "relay_evidence.read", c.Param("request_id"), false, http.StatusForbidden)
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	data, err := service.ReadRelayEvidence(c.Param("request_id"))
	if err != nil {
		_ = recordRelayEvidenceAccess(c, "relay_evidence.read", c.Param("request_id"), false, http.StatusNotFound)
		c.JSON(http.StatusNotFound, gin.H{"success": false, "reason": err.Error()})
		return
	}
	if auditErr := recordRelayEvidenceAccess(c, "relay_evidence.read", c.Param("request_id"), true, http.StatusOK); auditErr != nil {
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	c.Data(http.StatusOK, "application/json; charset=utf-8", data)
}

func recordRelayEvidenceAccess(c *gin.Context, action, requestID string, success bool, status int) error {
	if c.GetInt("id") <= 0 {
		return errors.New("authenticated audit identity unavailable")
	}
	username := c.GetString("username")
	if username == "" {
		username = "unavailable"
	}
	params := map[string]any{}
	if len(requestID) <= 128 {
		params["target_request_id_sha256"] = hex.EncodeToString(common.Sha256Raw([]byte(requestID)))
	}
	return model.RecordAuditLog(c, model.AuditLog{
		UserId: c.GetInt("id"), Username: username, ActorRole: c.GetInt("role"),
		Category: model.AuditCategoryOperation, Action: action, Content: action, Status: status, Success: success,
		Other: model.AuditOther{Op: &model.AuditOperation{Action: action, Params: params}},
	})
}
