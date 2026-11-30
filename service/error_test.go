package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResetStatusCode(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name             string
		statusCode       int
		statusCodeConfig string
		expectedCode     int
	}{
		{
			name:             "map string value",
			statusCode:       429,
			statusCodeConfig: `{"429":"503"}`,
			expectedCode:     503,
		},
		{
			name:             "map int value",
			statusCode:       429,
			statusCodeConfig: `{"429":503}`,
			expectedCode:     503,
		},
		{
			name:             "skip invalid string value",
			statusCode:       429,
			statusCodeConfig: `{"429":"bad-code"}`,
			expectedCode:     429,
		},
		{
			name:             "skip status code 200",
			statusCode:       200,
			statusCodeConfig: `{"200":503}`,
			expectedCode:     200,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			newAPIError := &types.NewAPIError{
				StatusCode: tc.statusCode,
			}
			ResetStatusCode(newAPIError, tc.statusCodeConfig)
			require.Equal(t, tc.expectedCode, newAPIError.StatusCode)
		})
	}
}

func TestRelayErrorHandlerDoesNotLogInvalidJSONBody(t *testing.T) {
	withDebugEnabled(t, false)

	body := strings.Repeat("b", common.LocalLogContentLimit+256)
	var logBuffer bytes.Buffer

	common.LogWriterMu.Lock()
	oldWriter := gin.DefaultErrorWriter
	gin.DefaultErrorWriter = &logBuffer
	common.LogWriterMu.Unlock()
	t.Cleanup(func() {
		common.LogWriterMu.Lock()
		gin.DefaultErrorWriter = oldWriter
		common.LogWriterMu.Unlock()
	})

	resp := &http.Response{
		StatusCode: http.StatusInternalServerError,
		Body:       io.NopCloser(strings.NewReader(body)),
	}

	newAPIError := RelayErrorHandler(context.Background(), resp, false)

	require.NotNil(t, newAPIError)
	require.Equal(t, "bad response status code 500", newAPIError.Error())
	require.NotContains(t, logBuffer.String(), body)
	require.NotContains(t, logBuffer.String(), strings.Repeat("b", common.LocalLogContentLimit+1))
}

func TestRelayErrorHandlerReplacesUntrustedStructuredMessage(t *testing.T) {
	message := strings.Repeat("c", common.LocalLogContentLimit+256)
	body := `{"message":"` + message + `"}`
	resp := &http.Response{
		StatusCode: http.StatusInternalServerError,
		Body:       io.NopCloser(strings.NewReader(body)),
	}

	newAPIError := RelayErrorHandler(context.Background(), resp, false)

	require.NotNil(t, newAPIError)
	require.Equal(t, "Upstream request failed", newAPIError.Error())
	require.NotContains(t, newAPIError.Error(), message)
}

func TestRelayErrorHandlerReplacesUntrustedOpenAIMessage(t *testing.T) {
	message := strings.Repeat("d", common.LocalLogContentLimit+256)
	body := `{"error":{"message":"` + message + `","type":"server_error","code":"server_error"}}`
	resp := &http.Response{
		StatusCode: http.StatusInternalServerError,
		Body:       io.NopCloser(strings.NewReader(body)),
	}

	newAPIError := RelayErrorHandler(context.Background(), resp, false)

	require.NotNil(t, newAPIError)
	require.Equal(t, "Upstream request failed", newAPIError.Error())
	require.NotContains(t, newAPIError.Error(), message)
}

func TestUpstreamRequestIDUsesProviderEvidencePerAttempt(t *testing.T) {
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	ctx.Set(common.RequestIdKey, "lanmaas-local-id")
	headers := make(http.Header)
	headers.Set(common.RequestIdKey, "intermediate-gateway-id")
	headers.Set("Request-Id", "provider-header-id")
	CaptureUpstreamRequestID(ctx, headers)
	assert.False(t, ShouldCopyUpstreamHeader(ctx, common.RequestIdKey, headers.Values(common.RequestIdKey)))
	CaptureUpstreamRequestIDFromStream(ctx, `{"id":"message-id"}`)
	CaptureUpstreamRequestIDFromStream(ctx, `{"req\u0075est_id":"provider-body-id"}`)
	CaptureUpstreamRequestIDFromStream(ctx, `{"request_id":"subsequent-body-id"}`)
	assert.Equal(t, "provider-body-id", ctx.GetString(common.UpstreamRequestIdKey))
	assert.Equal(t, upstreamRequestIDBodySource, UpstreamRequestIDSource(ctx))
	alternates, _ := ctx.Get(upstreamRequestIDAlternatesKey)
	assert.ElementsMatch(t, []upstreamRequestIDReference{
		{ID: "intermediate-gateway-id", Source: common.RequestIdKey},
		{ID: "provider-header-id", Source: "Request-Id"},
	}, alternates)

	ResetUpstreamRequestID(ctx)
	headers.Set("Apim-Request-Id", "provider-specific-id")
	CaptureUpstreamRequestID(ctx, headers)
	CaptureUpstreamRequestIDFromBody(ctx, []byte(`{"request_id":"provider-body-id"}`))
	assert.Equal(t, "provider-specific-id", ctx.GetString(common.UpstreamRequestIdKey))
	assert.Equal(t, "Apim-Request-Id", UpstreamRequestIDSource(ctx))
	alternates, _ = ctx.Get(upstreamRequestIDAlternatesKey)
	assert.ElementsMatch(t, []upstreamRequestIDReference{
		{ID: "intermediate-gateway-id", Source: common.RequestIdKey},
		{ID: "provider-header-id", Source: "Request-Id"},
		{ID: "provider-body-id", Source: upstreamRequestIDBodySource},
	}, alternates)

	ResetUpstreamRequestID(ctx)
	headers.Del("Request-Id")
	headers.Del("Apim-Request-Id")
	headers.Set("X-Request-Id", strings.Repeat("a", 129))
	CaptureUpstreamRequestID(ctx, headers)
	assert.Equal(t, "intermediate-gateway-id", ctx.GetString(common.UpstreamRequestIdKey))
	resp := &http.Response{StatusCode: http.StatusBadGateway,
		Body: io.NopCloser(strings.NewReader(`{"request_id":"provider-error-id","id":"msg_object_id","error":{"type":"api_error","message":"invalid usage"}}`))}
	upstreamError := RelayHTTPErrorHandler(ctx, resp, false)
	require.NotNil(t, upstreamError)
	assert.Equal(t, "Upstream request failed", upstreamError.Error())
	assert.Equal(t, "provider-error-id", ctx.GetString(common.UpstreamRequestIdKey))
	assert.Equal(t, "response.request_id", UpstreamRequestIDSource(ctx))
	alternates, _ = ctx.Get(upstreamRequestIDAlternatesKey)
	assert.Equal(t, []upstreamRequestIDReference{{ID: "intermediate-gateway-id", Source: common.RequestIdKey}}, alternates)

	ResetUpstreamRequestID(ctx)
	headers.Del(common.RequestIdKey)
	CaptureUpstreamRequestID(ctx, headers)
	CaptureUpstreamRequestIDFromBody(ctx, []byte(`{"id":"msg_object_id","request_id":"invalid\nvalue"}`))
	assert.Empty(t, ctx.GetString(common.UpstreamRequestIdKey))
	assert.Empty(t, UpstreamRequestIDSource(ctx))
	alternates, _ = ctx.Get(upstreamRequestIDAlternatesKey)
	assert.Nil(t, alternates)
	assert.Equal(t, "lanmaas-local-id", ctx.GetString(common.RequestIdKey))
}

type interruptedErrorResponse struct {
	payload string
	closed  bool
}

func (body *interruptedErrorResponse) Read(p []byte) (int, error) {
	return copy(p, body.payload), errors.New("response reset")
}

func (body *interruptedErrorResponse) Close() error {
	body.closed = true
	return nil
}

func TestRelayHTTPErrorHandlerKeepsCompleteIDFromInterruptedResponse(t *testing.T) {
	for _, tc := range []struct {
		payload string
		want    string
	}{
		{payload: `{"request_id":"received-id","error":`, want: "received-id"},
		{payload: `{"request_id":"incomplete-id`},
	} {
		ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		body := &interruptedErrorResponse{payload: tc.payload}
		upstreamError := RelayHTTPErrorHandler(ctx, &http.Response{StatusCode: http.StatusBadGateway, Body: body}, false)
		require.NotNil(t, upstreamError)
		assert.Equal(t, http.StatusBadGateway, upstreamError.StatusCode)
		assert.True(t, body.closed)
		assert.Equal(t, tc.want, ctx.GetString(common.UpstreamRequestIdKey))
	}
}

func TestRelayErrorHandlerDoesNotLogBodyWhenDebugEnabled(t *testing.T) {
	withDebugEnabled(t, true)

	body := strings.Repeat("e", common.LocalLogContentLimit+256)
	var logBuffer bytes.Buffer

	common.LogWriterMu.Lock()
	oldWriter := gin.DefaultErrorWriter
	gin.DefaultErrorWriter = &logBuffer
	common.LogWriterMu.Unlock()
	t.Cleanup(func() {
		common.LogWriterMu.Lock()
		gin.DefaultErrorWriter = oldWriter
		common.LogWriterMu.Unlock()
	})

	resp := &http.Response{
		StatusCode: http.StatusInternalServerError,
		Body:       io.NopCloser(strings.NewReader(body)),
	}

	newAPIError := RelayErrorHandler(context.Background(), resp, false)

	require.NotNil(t, newAPIError)
	require.NotContains(t, logBuffer.String(), "[truncated")
	require.NotContains(t, logBuffer.String(), body)
}

func withDebugEnabled(t *testing.T, enabled bool) {
	t.Helper()

	oldDebug := common.DebugEnabled
	common.DebugEnabled = enabled
	t.Cleanup(func() {
		common.DebugEnabled = oldDebug
	})
}

func TestMidjourneyFailureUsesSafeResponseWithDiagnosticsOff(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS", "off")
	withDebugEnabled(t, true)
	const secret = "mj-private-marker-do-not-export"
	for _, test := range []struct {
		name     string
		status   int
		body     string
		accepted bool
	}{
		{"failure", 400, `{"code":24,"description":"` + secret + `","result":"` + secret + `","properties":{"private":"` + secret + `"}}`, false},
		{"accepted-code-failed-task", 200, `{"code":21,"description":"` + secret + `","result":"` + secret + `","properties":{"status":"FAILURE","private":"` + secret + `"}}`, false},
		{"accepted", 200, `{"code":22,"description":"queued","result":"task-id","properties":{"numberOfQueues":1}}`, true},
		{"bad-json", 502, secret, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			}))
			defer upstream.Close()
			previous := httpClient
			httpClient = upstream.Client()
			defer func() { httpClient = previous }()
			var output bytes.Buffer
			common.LogWriterMu.Lock()
			old := gin.DefaultErrorWriter
			gin.DefaultErrorWriter = &output
			common.LogWriterMu.Unlock()
			defer func() { common.LogWriterMu.Lock(); gin.DefaultErrorWriter = old; common.LogWriterMu.Unlock() }()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/mj/submit/imagine", strings.NewReader(`{"prompt":"hello"}`))
			StartRelayDiagnostics(c)
			response, body, err := DoMidjourneyHttpRequest(c, time.Second, upstream.URL)
			if test.name == "bad-json" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, test.status, response.StatusCode)
			if test.accepted {
				require.Equal(t, test.body, string(body))
				require.True(t, RecordMidjourneyPolicyResponse(c, response, err))
			} else {
				encoded, e := common.Marshal(response)
				require.NoError(t, e)
				require.NotContains(t, string(encoded), secret)
				require.NotContains(t, string(body), secret)
				require.False(t, RecordMidjourneyPolicyResponse(c, response, err))
			}
			require.NotContains(t, output.String(), secret)
		})
	}
}
