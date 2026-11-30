package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	kitdto "github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/system_setting"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestShouldRetryRelayErrorHonorsChannelPinOnChannelError(t *testing.T) {
	err := types.NewError(errors.New("channel failed"), types.ErrorCodeChannelNoAvailableKey)
	for _, test := range []struct {
		name      string
		pin       *dto.ChannelPin
		wantRetry bool
	}{
		{name: "unrestricted channel error", wantRetry: true},
		{
			name: "single attempt pin suppresses channel error retry",
			pin: &dto.ChannelPin{
				ChannelId: 1, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt,
			},
			wantRetry: false,
		},
		{
			name: "origin task pin permits retry on the same channel",
			pin: &dto.ChannelPin{
				ChannelId: 1, Source: dto.PinSourceOriginTask, Rank: dto.PinRankOriginTask, RetryMode: dto.PinRetrySameChannel,
			},
			wantRetry: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			if test.pin != nil {
				GetChannelConstraints(c).AddPin(*test.pin)
			}
			assert.Equal(t, test.wantRetry, ShouldRetryRelayError(c, err, 1))
		})
	}
}

func TestProcessChannelErrorMasksDisableReasonAndNotification(t *testing.T) {
	previousDB, previousType := model.DB, common.MainDatabaseType()
	previousCache, previousRedis := common.MemoryCacheEnabled, common.RedisEnabled
	previousAutoDisable, previousErrorLog := common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled
	previousNotifyLimit := constant.NotifyLimitCount
	previousClient, previousWorker := httpClient, system_setting.WorkerUrl
	fetch := system_setting.GetFetchSetting()
	previousFetch := *fetch
	t.Cleanup(func() {
		model.DB = previousDB
		common.SetMainDatabaseType(previousType)
		common.MemoryCacheEnabled, common.RedisEnabled = previousCache, previousRedis
		common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled = previousAutoDisable, previousErrorLog
		constant.NotifyLimitCount = previousNotifyLimit
		httpClient, system_setting.WorkerUrl = previousClient, previousWorker
		*fetch = previousFetch
	})
	database, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := database.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, database.AutoMigrate(&model.Channel{}, &model.Ability{}, &model.User{}))
	model.DB = database
	common.SetMainDatabaseType(common.DatabaseTypeSQLite)
	common.MemoryCacheEnabled, common.RedisEnabled = false, false
	common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled = true, false
	constant.NotifyLimitCount = 10
	channel := &model.Channel{Name: "relay-review", Key: "fixture-key", Type: 1, Status: common.ChannelStatusEnabled, Group: "default", Models: "test-model"}
	require.NoError(t, channel.Insert())
	notifications := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		notifications <- body
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	httpClient, system_setting.WorkerUrl = server.Client(), ""
	fetch.EnableSSRFProtection = false
	settings, err := common.Marshal(kitdto.UserSetting{NotifyType: kitdto.NotifyTypeWebhook, WebhookUrl: server.URL})
	require.NoError(t, err)
	root := &model.User{Username: "notification-test-root", Role: common.RoleRootUser, Status: common.UserStatusEnabled, Setting: string(settings)}
	require.NoError(t, database.Create(root).Error)
	notifyKey := fmt.Sprintf("%d:%s:%s", root.Id, formatNotifyType(channel.Id, common.ChannelStatusAutoDisabled), time.Now().Format("2006010215"))
	notifyLimitStore.Delete(notifyKey)
	t.Cleanup(func() { notifyLimitStore.Delete(notifyKey) })
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, "https://private.example.com")
	apiErr := types.NewErrorWithStatusCode(errors.New("upstream https://private.example.com/path?token=review-token api_key:review-secret"), types.ErrorCodeChannelNoAvailableKey, http.StatusUnauthorized)
	ProcessChannelError(c, types.ChannelError{ChannelId: channel.Id, ChannelName: channel.Name, AutoBan: true}, apiErr, nil)
	var notification WebhookPayload
	select {
	case payload := <-notifications:
		require.NoError(t, common.Unmarshal(payload, &notification))
	case <-time.After(5 * time.Second):
		t.Fatal("automatic channel-disable notification was not delivered")
	}
	loaded, err := model.GetChannelById(channel.Id, true)
	require.NoError(t, err)
	assert.Equal(t, common.ChannelStatusAutoDisabled, loaded.Status)
	wantReason := "status_code=401, Upstream request failed"
	assert.Equal(t, wantReason, loaded.GetOtherInfo()["status_reason"])
	assert.Contains(t, notification.Content, wantReason)
	assert.NotContains(t, notification.Content, "review-token")
	assert.NotContains(t, notification.Content, "review-secret")
	assert.Equal(t, http.StatusUnauthorized, apiErr.StatusCode)
}

func TestProcessChannelErrorKeepsUpstreamTracesWithGeneralLoggingDisabled(t *testing.T) {
	previousDB, previousLogDB := model.DB, model.LOG_DB
	previousMain, previousLog := common.MainDatabaseType(), common.LogDatabaseType()
	previousRedis, previousErrorLog := common.RedisEnabled, constant.ErrorLogEnabled
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Log{}))
	require.NoError(t, db.Create(&model.User{Id: 7, Username: "anomaly-owner", Group: "default"}).Error)
	model.DB, model.LOG_DB = db, db
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	common.RedisEnabled = false
	constant.ErrorLogEnabled = false
	t.Cleanup(func() {
		model.DB, model.LOG_DB = previousDB, previousLogDB
		common.SetDatabaseTypes(previousMain, previousLog)
		common.RedisEnabled, constant.ErrorLogEnabled = previousRedis, previousErrorLog
		require.NoError(t, sqlDB.Close())
	})

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	c.Set("id", 7)
	c.Set("username", "anomaly-owner")
	c.Set(common.RequestIdKey, "local-error-id")
	channel := types.ChannelError{ChannelId: 11}
	apiErr := types.NewOpenAIError(errors.New("private-response-payload"), types.ErrorCodeBadResponseBody, http.StatusBadGateway)
	ProcessChannelError(c, channel, apiErr, nil)
	var count int64
	require.NoError(t, db.Model(&model.Log{}).Count(&count).Error)
	assert.Zero(t, count)

	var console bytes.Buffer
	common.LogWriterMu.Lock()
	previousErrorWriter, previousWriter := gin.DefaultErrorWriter, gin.DefaultWriter
	gin.DefaultErrorWriter = &console
	gin.DefaultWriter = &console
	common.LogWriterMu.Unlock()
	t.Cleanup(func() {
		common.LogWriterMu.Lock()
		gin.DefaultErrorWriter = previousErrorWriter
		gin.DefaultWriter = previousWriter
		common.LogWriterMu.Unlock()
	})
	CaptureUpstreamRequestID(c, http.Header{"X-Request-Id": {"proxy-error-id"}})
	CaptureUpstreamRequestIDFromBody(c, []byte(`{"request_id":"provider-error-id"}`))
	malformedCode := strings.Repeat("long-provider-error-code", 4096)
	malformedError := types.NewOpenAIError(errors.New("provider request failed"), types.ErrorCode(malformedCode), http.StatusBadGateway)
	RecordPolicyFailure(c, channel.ChannelId, malformedError, PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"})
	ProcessChannelError(c, channel, malformedError, nil)
	var trace model.Log
	require.NoError(t, db.Where("request_id = ?", "local-error-id").Take(&trace).Error)
	assert.Equal(t, "provider-error-id", trace.UpstreamRequestId)
	assert.Equal(t, model.LogTypeError, trace.Type)
	assert.Zero(t, trace.Quota)
	assert.Contains(t, trace.Other, `"upstream_request_id_source":"response.request_id"`)
	assert.Contains(t, trace.Other, `"upstream_request_id_alternates":[{"id":"proxy-error-id","source":"X-Request-Id"}]`)
	assert.NotContains(t, trace.Other, `"upstream_usage_issue"`)
	assert.Contains(t, trace.Other, `"error_code":"bad_response"`)
	assert.NotContains(t, trace.Other, "long-provider-error-code")
	assert.NotContains(t, console.String(), "long-provider-error-code")
	assert.NotContains(t, trace.Content, "private-response-payload")
	assert.Contains(t, console.String(), `"upstream_request_id":"provider-error-id"`)

	ResetUpstreamRequestID(c)
	ProcessChannelError(c, channel, apiErr, nil)
	require.NoError(t, db.Model(&model.Log{}).Count(&count).Error)
	assert.EqualValues(t, 1, count, "a retry without an upstream trace must not inherit the previous attempt's ID")

	c.Set(common.RequestIdKey, "local-anomaly-id")
	CaptureUpstreamRequestID(c, http.Header{"X-Request-Id": {"proxy-id"}})
	CaptureUpstreamRequestIDFromBody(c, []byte(`{"request_id":"provider-anomaly-id"}`))
	info := &relaycommon.RelayInfo{UpstreamUsageIssue: &relaycommon.UpstreamUsageIssue{
		Protocol: "openai_chat", Code: "invalid_usage_fields", Fields: []string{"prompt_tokens"},
	}}
	ProcessChannelError(c, channel, apiErr, info)
	var rows []model.Log
	require.NoError(t, db.Where("request_id = ?", "local-anomaly-id").Find(&rows).Error)
	require.Len(t, rows, 1)
	assert.Equal(t, "local-anomaly-id", rows[0].RequestId)
	assert.Equal(t, "provider-anomaly-id", rows[0].UpstreamRequestId)
	assert.Contains(t, rows[0].Other, `"upstream_usage_issue"`)
	assert.Contains(t, rows[0].Other, `"upstream_request_id_alternates":[{"id":"proxy-id","source":"X-Request-Id"}]`)

	constant.ErrorLogEnabled = true
	c.Set(common.RequestIdKey, "second-local-anomaly-id")
	ProcessChannelError(c, channel, apiErr, nil)
	require.NoError(t, db.Model(&model.Log{}).Count(&count).Error)
	assert.EqualValues(t, 3, count)
	require.NoError(t, db.Where("request_id = ?", "second-local-anomaly-id").Take(&model.Log{}).Error)

	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:fail-usage-anomaly-log", func(tx *gorm.DB) {
		_ = tx.AddError(errors.New("fixture insert unavailable"))
	}))
	console.Reset()
	c.Set(common.RequestIdKey, "failed-write-local-id")
	ProcessChannelError(c, channel, apiErr, info)
	assert.Contains(t, console.String(), `"request_id":"failed-write-local-id"`)
	assert.Contains(t, console.String(), `"upstream_request_id":"provider-anomaly-id"`)
	assert.Contains(t, console.String(), `"fields":["prompt_tokens"]`)
	assert.NotContains(t, console.String(), "private-response-payload")

	constant.ErrorLogEnabled = false
	console.Reset()
	ProcessChannelError(c, channel, apiErr, nil)
	assert.Contains(t, console.String(), `"request_id":"failed-write-local-id"`)
	assert.Contains(t, console.String(), `"upstream_request_id":"provider-anomaly-id"`)
	assert.NotContains(t, console.String(), `"upstream_usage_issue"`)
}

// Only addresses the admin configured are masked: a channel on the base URL
// new-api presets reaches a public official endpoint, and so do adaptors that
// build official endpoints themselves.
func TestUpstreamAddressesMaskOnlyConfiguredAddresses(t *testing.T) {
	for _, tc := range []struct {
		name        string
		channelType int
		baseURL     string
		origin      string
		proxyEnv    string
		message     string
		want        string
	}{
		{
			name:        "preset base URL stays readable",
			channelType: constant.ChannelTypeAnthropic,
			baseURL:     "https://api.anthropic.com",
			origin:      "https://api.anthropic.com",
			message:     "request to https://api.anthropic.com/v1/messages failed, see https://platform.claude.com/docs/en/build-with-claude/task-budgets",
			want:        "request to https://api.anthropic.com/v1/messages failed, see https://platform.claude.com/docs/en/build-with-claude/task-budgets",
		},
		{
			name:        "official endpoint built by the adaptor stays readable",
			channelType: constant.ChannelTypeVertexAi,
			origin:      "https://us-central1-aiplatform.googleapis.com",
			message:     "request to https://us-central1-aiplatform.googleapis.com/v1/projects failed",
			want:        "request to https://us-central1-aiplatform.googleapis.com/v1/projects failed",
		},
		{
			name:        "configured base URL is masked",
			channelType: constant.ChannelTypeOpenAI,
			baseURL:     "https://relay.private.example",
			origin:      "https://relay.private.example",
			message:     "request to https://relay.private.example/v1/chat/completions failed",
			want:        "request to https://***.example/***/***/*** failed",
		},
		{
			name:        "absolute Advanced Custom route is masked",
			channelType: constant.ChannelTypeAdvancedCustom,
			origin:      "https://route.private.example",
			message:     "dial tcp: lookup route.private.example: no such host",
			want:        "dial tcp: lookup ***.***.example: no such host",
		},
		{
			name:        "environment proxy is masked on a preset channel",
			channelType: constant.ChannelTypeAnthropic,
			baseURL:     "https://api.anthropic.com",
			proxyEnv:    "http://egress.private.invalid:8080",
			message:     "proxyconnect tcp: dial tcp: lookup egress.private.invalid: no such host",
			want:        "proxyconnect tcp: dial tcp: lookup ***.***.invalid: no such host",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HTTPS_PROXY", tc.proxyEnv)
			t.Setenv("HTTP_PROXY", "")
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			common.SetContextKey(c, constant.ContextKeyChannelType, tc.channelType)
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, tc.baseURL)
			common.SetContextKey(c, constant.ContextKeyUpstreamRequestOrigin, tc.origin)
			apiErr := types.NewErrorWithStatusCode(errors.New(tc.message), types.ErrorCodeBadResponseStatusCode, http.StatusBadGateway)

			assert.Equal(t, tc.want, apiErr.ToOpenAIError(common.UpstreamAddresses(c)...).Message)
		})
	}
}

func TestDecideRelayRetryReasons(t *testing.T) {
	upstream := func(status int) *types.NewAPIError {
		return types.NewOpenAIError(errors.New("upstream"), types.ErrorCodeBadResponseStatusCode, status)
	}
	for _, tc := range []struct {
		name    string
		err     *types.NewAPIError
		retries int
		setup   func(*gin.Context)
		want    PolicyDecision
	}{
		{name: "retry status matched", err: upstream(http.StatusTooManyRequests), retries: 1, want: PolicyDecision{Action: "retry", Reason: "retry_status_matched", Source: "global"}},
		{name: "status outside retry rules", err: upstream(http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "stop", Reason: "status_not_retryable", Source: "global"}},
		{name: "attempt budget exhausted", err: upstream(http.StatusTooManyRequests), retries: 0, want: PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}},
		{name: "always skipped status", err: upstream(http.StatusGatewayTimeout), retries: 1, want: PolicyDecision{Action: "stop", Reason: "system_retry_exclusion", Source: "system"}},
		{name: "success status never retries", err: upstream(http.StatusOK), retries: 1, want: PolicyDecision{Action: "stop", Reason: "system_retry_exclusion", Source: "system"}},
		{name: "skip retry error", err: types.NewErrorWithStatusCode(errors.New("local"), types.ErrorCodeInvalidRequest, http.StatusBadRequest, types.ErrOptionWithSkipRetry()), retries: 1, want: PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}},
		{name: "channel error retries without budget", err: types.NewError(errors.New("no key"), types.ErrorCodeChannelNoAvailableKey), retries: 0, want: PolicyDecision{Action: "retry", Reason: "channel_error", Source: "system"}},
		{name: "single attempt pin", err: upstream(http.StatusTooManyRequests), retries: 1, setup: func(c *gin.Context) {
			GetChannelConstraints(c).AddPin(dto.ChannelPin{ChannelId: 1, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt})
		}, want: PolicyDecision{Action: "stop", Reason: "pinned_channel", Source: "channel_constraint"}},
		{name: "strict session", err: upstream(http.StatusTooManyRequests), retries: 1, setup: func(c *gin.Context) {
			c.Set(ginKeyChannelAffinitySkipRetry, true)
			RequestPolicy(c).SessionModeSource = "global"
		}, want: PolicyDecision{Action: "stop", Reason: "strict_session", Source: "global"}},
		{name: "nil error", retries: 1, want: PolicyDecision{Action: "stop", Reason: "request_completed", Source: "system"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			if tc.setup != nil {
				tc.setup(c)
			}
			decision := DecideRelayRetry(c, tc.err, tc.retries)
			assert.Equal(t, tc.want, decision)
			assert.Equal(t, tc.want.Action == "retry", ShouldRetryRelayError(c, tc.err, tc.retries))
		})
	}
}

func TestRequestPolicyEventsReachLogAdminInfo(t *testing.T) {
	previousAutoDisable := common.AutomaticDisableChannelEnabled
	common.AutomaticDisableChannelEnabled = true
	t.Cleanup(func() { common.AutomaticDisableChannelEnabled = previousAutoDisable })
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	c.Set("auto_ban", true)
	c.Set("channel_id", 7)
	state := RequestPolicy(c)
	state.BeginAttempt(&model.Channel{Id: 7}, "default")
	apiErr := types.NewOpenAIError(errors.New("invalid credential"), types.ErrorCodeBadResponseStatusCode, http.StatusUnauthorized)
	RecordPolicyFailure(c, 7, apiErr, DecideRelayRetry(c, apiErr, 0))

	failed := model.NewLogOther()
	AppendRelayLogAdminInfo(c, nil, failed)
	events, ok := failed.Snapshot()["admin_info"].(map[string]any)["request_policy"].([]PolicyEvent)
	require.True(t, ok, "a failed relay exposes its decision events to administrators")
	require.Len(t, events, 3)
	assert.Equal(t, PolicyDecision{Action: "attempt", Reason: "channel_selected", Source: "routing"}, events[0].Decision)
	assert.Equal(t, "default", events[0].Group)
	assert.Equal(t, PolicyDecision{Action: "failure", Reason: "upstream_failure", Source: "upstream"}, events[1].Decision)
	assert.Equal(t, http.StatusUnauthorized, events[1].Status)
	assert.Equal(t, PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}, events[2].Decision)
	assert.Equal(t, "channel_disable_requested", events[2].Health, "the health entry follows the automatic disable rules")
	common.SetContextKey(c, constant.ContextKeyChannelIsMultiKey, true)
	RecordPolicyFailure(c, 7, apiErr, DecideRelayRetry(c, apiErr, 0))
	assert.Equal(t, "key_disable_requested", state.Events()[4].Health)

	state.BeginAttempt(&model.Channel{Id: 8}, "default")
	c.Set("channel_id", 8)
	MarkRequestPolicySuccess(c, nil)
	MarkRequestPolicySuccess(c, nil)
	succeeded := model.NewLogOther()
	AppendRelayLogAdminInfo(c, nil, succeeded)
	events, ok = succeeded.Snapshot()["admin_info"].(map[string]any)["request_policy"].([]PolicyEvent)
	require.True(t, ok, "a successful relay exposes its decision events to administrators")
	require.Len(t, events, 7, "the outcome is recorded once")
	assert.Equal(t, PolicyDecision{Action: "success", Reason: "request_completed", Source: "upstream"}, events[6].Decision)
	assert.Equal(t, 8, events[6].ChannelID)
	assert.Equal(t, 2, events[6].Attempt)
	assert.True(t, state.Successful)

	untouched, _ := gin.CreateTestContext(httptest.NewRecorder())
	other := model.NewLogOther()
	AppendRelayLogAdminInfo(untouched, nil, other)
	assert.NotContains(t, other.Snapshot()["admin_info"], "request_policy", "requests without decisions do not carry an empty record")
}

func TestRelayAnomalyCaptureKeepsAttemptEvidenceAndExcludesSuccess(t *testing.T) {
	previousDB, previousType := model.LOG_DB, common.LogDatabaseType()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, db.AutoMigrate(&model.RelayAnomaly{}))
	model.LOG_DB = db
	common.SetLogDatabaseType(common.DatabaseTypeSQLite)
	t.Setenv("RELAY_ANOMALY_CAPTURE_ENABLED", "true")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() {
		flushContext, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		assert.NoError(t, FlushRelayAnomalyWrites(flushContext))
		model.LOG_DB = previousDB
		common.SetLogDatabaseType(previousType)
		assert.NoError(t, sqlDB.Close())
	})

	const requestID = "anomaly-test-multi-attempt"
	const clientSecret = "gateway-reusable-bearer-key"
	const providerSecret = "upstream-reusable-api-key"
	const sessionSecret = "gateway-reusable-session-cookie"
	const payloadSecret = "body-reusable-password"
	largeText := strings.Repeat("p", 25<<10)
	clientBody := `{"model":"test","messages":[{"content":"` + largeText +
		`"}],"api_key":"` + payloadSecret + `","metadata":{"input_tokens":10}}`
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(clientBody))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.Header.Set("Authorization", "Bearer "+clientSecret)
	c.Request.Header.Set("Cookie", "session="+sessionSecret)
	c.Set(common.RequestIdKey, requestID)
	bodyStorage, err := common.GetBodyStorage(c)
	require.NoError(t, err)
	defer bodyStorage.Close()

	finish := BeginRelayAnomalyCapture(c)
	AdvanceRelayAnomalyAttempt(c)
	upstreamBodyStorage, err := common.CreateBodyStorage([]byte(clientBody))
	require.NoError(t, err)
	upstreamRequest, err := http.NewRequest(http.MethodPost, "https://vendor.invalid/messages?key="+providerSecret, common.NewReplayableBodyReader(upstreamBodyStorage))
	require.NoError(t, err)
	upstreamRequest.GetBody = upstreamBodyStorage.NewReader
	upstreamRequest.Header.Set("Content-Type", "application/json")
	upstreamRequest.Header.Set("X-Api-Key", providerSecret)
	CaptureRelayUpstreamRequest(c, upstreamRequest)
	require.NoError(t, upstreamBodyStorage.Close())
	_, err = upstreamRequest.GetBody()
	require.ErrorIs(t, err, common.ErrStorageClosed)

	upstreamBody := `{"error":"` + largeText + " " + providerSecret + " " + clientSecret + " " + sessionSecret +
		`","authorization":"` + payloadSecret + `","authorization":"[REDACTED]"}`
	firstResponse := &http.Response{
		StatusCode:    502,
		Header:        http.Header{"Content-Type": {"application/json"}, "X-Request-Id": {"provider-first"}, "Set-Cookie": {"session=" + sessionSecret}},
		Body:          io.NopCloser(strings.NewReader(upstreamBody)),
		ContentLength: int64(len(upstreamBody)),
	}
	apiErr := RelayHTTPErrorHandler(c, firstResponse, false)
	recordRelayFailedAnomaly(c, 15, apiErr, &relaycommon.RelayInfo{}, true)
	AdvanceRelayAnomalyAttempt(c)
	ResetUpstreamRequestID(c)
	upstreamRequest.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(clientBody)), nil
	}
	CaptureRelayUpstreamRequest(c, upstreamRequest)
	secondResponse := &http.Response{
		StatusCode:    200,
		Header:        http.Header{"Content-Type": {"text/event-stream"}, "X-Request-Id": {"provider-second"}},
		Body:          io.NopCloser(strings.NewReader("data: [DONE]\n\n" + strings.Repeat("data: ignored\n\n", 2500))),
		ContentLength: -1,
	}
	CaptureUpstreamRequestID(c, secondResponse.Header)
	CaptureRelayUpstreamResponse(c, secondResponse)
	_, err = io.Copy(io.Discard, secondResponse.Body)
	require.NoError(t, err)
	CaptureRelayAnomalyFrame(c, `{"usage":{"prompt_tokens":"bad"},"secret":"`+payloadSecret+`"}`)
	c.Writer.Header().Set("Content-Type", "application/json")
	_, err = c.Writer.WriteString(`{"message":"` + largeText + `"}`)
	require.NoError(t, err)
	info := &relaycommon.RelayInfo{IsStream: true, UpstreamUsageIssue: &relaycommon.UpstreamUsageIssue{
		Protocol: "openai_chat", Code: "invalid_usage_fields", Fields: []string{"prompt_tokens"},
	}}
	RecordRelaySuccessfulAnomaly(c, info)
	finish()

	normal, _ := gin.CreateTestContext(httptest.NewRecorder())
	normal.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	normal.Set(common.RequestIdKey, "ordinary")
	finishNormal := BeginRelayAnomalyCapture(normal)
	AdvanceRelayAnomalyAttempt(normal)
	normal.Status(http.StatusOK)
	_, err = normal.Writer.WriteString("ok")
	require.NoError(t, err)
	RecordRelaySuccessfulAnomaly(normal, &relaycommon.RelayInfo{})
	finishNormal()

	require.NoError(t, FlushRelayAnomalyWrites(ctx))
	rows, total, err := model.ListRelayAnomalies(ctx, model.RelayAnomalyFilter{}, 0, 10)
	require.NoError(t, err)
	require.EqualValues(t, 2, total)
	assert.Equal(t, []string{"provider-second", "provider-first"}, []string{rows[0].UpstreamRequestID, rows[1].UpstreamRequestID})
	assert.Equal(t, []int{2, 1}, []int{rows[0].Attempt, rows[1].Attempt})
	assert.Equal(t, "usage", rows[0].Kind)
	assert.Equal(t, []string{"prompt_tokens"}, rows[0].UsageFields)
	assert.Empty(t, rows[0].Payload)
	assert.NoError(t, model.StreamRelayAnomalies(ctx, model.RelayAnomalyFilter{Kind: "upstream_error"}, func(row *model.RelayAnomaly) error {
		assert.Equal(t, "provider-first", row.UpstreamRequestID)
		assert.Empty(t, row.Payload)
		return nil
	}))

	for _, metadata := range rows {
		row, err := model.GetRelayAnomaly(ctx, metadata.ID)
		require.NoError(t, err)
		assert.Greater(t, len(row.Payload), 64<<10)
		for _, secret := range []string{clientSecret, providerSecret, sessionSecret, payloadSecret} {
			assert.NotContains(t, string(row.Payload), secret)
		}
		var evidence relayAnomalyPayload
		require.NoError(t, common.Unmarshal(row.Payload, &evidence))
		require.NotNil(t, evidence.ClientRequest)
		require.NotNil(t, evidence.ClientRequest.Body)
		assert.Contains(t, *evidence.ClientRequest.Body, `"input_tokens":10`)
		require.NotNil(t, evidence.UpstreamRequest)
		require.NotNil(t, evidence.UpstreamRequest.Body)
		assert.Contains(t, *evidence.UpstreamRequest.Body, `"input_tokens":10`)
		assert.Equal(t, "/messages", evidence.UpstreamRequest.Path)
		assert.Equal(t, []string{relayEvidenceRedacted}, evidence.UpstreamRequest.Headers["X-Api-Key"])
		require.NotNil(t, evidence.UpstreamResponse)
		require.NotNil(t, evidence.UpstreamResponse.Body)
		if row.Attempt == 1 {
			assert.Equal(t, 502, row.UpstreamStatusCode)
			assert.Equal(t, "no_response_written", evidence.ClientResponseReason)
			assert.Nil(t, evidence.ClientResponse)
			assert.True(t, evidence.UpstreamResponse.BodyComplete)
		} else {
			assert.Equal(t, 200, row.ClientStatusCode)
			assert.True(t, evidence.UpstreamResponse.BodyTruncated)
			require.NotNil(t, evidence.ClientResponse)
			require.NotNil(t, evidence.UpstreamAnomalyFrame)
			require.NotNil(t, evidence.UpstreamAnomalyFrame.Body)
			assert.Contains(t, *evidence.UpstreamAnomalyFrame.Body, `"prompt_tokens":"bad"`)
		}
		row.ID = 0
		require.NoError(t, model.SaveRelayAnomaly(ctx, row))
	}
	_, total, err = model.ListRelayAnomalies(ctx, model.RelayAnomalyFilter{}, 0, 10)
	require.NoError(t, err)
	assert.EqualValues(t, 2, total)
}
