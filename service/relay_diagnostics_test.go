package service

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestRelayDiagnosticsPreserveExchangeAndFailure(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "errors")
	dir := filepath.Join(t.TempDir(), "private")
	t.Setenv("RELAY_DIAGNOSTICS_DIR", dir)
	t.Setenv("RELAY_DIAGNOSTICS_CHANNELS", "")
	const body = `{"messages":[{"content":"hello"}],"api_key":"private-key-123"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, body, string(b))
		if r.URL.Path == "/first" {
			w.Header().Set("request-id", "req-first")
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"error\",\"request_id\":\"body-first\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"private-key-123\"}}\n\n")
			return
		}
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = io.WriteString(w, `{"message":"queue timed out"}`)
	}))
	defer server.Close()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	c.Set(common.RequestIdKey, "local-test-123")
	StartRelayDiagnostics(c)
	original, err := io.ReadAll(c.Request.Body)
	require.NoError(t, err)
	require.Equal(t, body, string(original))
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{}}
	info.ChannelId, info.ApiKey = 15, "private-key-123"
	for _, path := range []string{"/first", "/second"} {
		BeginRelayDiagnosticAttempt(c, info)
		req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer private-key-123")
		resp, err := RelayHTTPClient(c, info, server.Client()).Do(req)
		require.NoError(t, err)
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NotEmpty(t, data)
		if path == "/first" {
			CaptureUpstreamRequestID(c, resp.Header)
			for line := range strings.SplitSeq(string(data), "\n") {
				if frame, ok := strings.CutPrefix(line, "data: "); ok {
					ObserveRelayStreamData(c, frame)
					CaptureUpstreamRequestIDFromStream(c, frame)
				}
			}
			AppendRelayDiagnostics(c, model.NewLogOther())
			assert.Equal(t, "body-first", c.GetString(common.UpstreamRequestIdKey))
			assert.Equal(t, upstreamRequestIDBodySource, UpstreamRequestIDSource(c))
		}
		require.NoError(t, resp.Body.Close())
	}
	state := relayDiagnostics(c)
	require.Len(t, state.Attempts, 2)
	assert.Equal(t, "upstream_envelope", state.Failure.Stage)
	assert.Equal(t, "upstream_http", state.Attempts[1].Failure.Stage)
	assert.Equal(t, 504, state.Attempts[1].HTTPStatus)
	assert.Empty(t, state.Attempts[1].Identifiers)
	assert.NotEmpty(t, state.Attempts[1].MissingID)
	assert.Empty(t, c.GetString(common.UpstreamRequestIdKey))
	FinishRelayDiagnostics(c)
	saved, err := ReadRelayEvidence("local-test-123")
	require.NoError(t, err)
	assert.NotContains(t, string(saved), "private-key-123")
	assert.Contains(t, string(saved), "req-first")
	assert.Contains(t, string(saved), "body-first")
	assert.Contains(t, string(saved), "[REDACTED]")
	entry, err := lookupRelayEvidenceEntry(dir, "relay-local-test-123.json")
	require.NoError(t, err)
	infoFile, err := os.Stat(filepath.Join(dir, entry.Segment))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0600), infoFile.Mode().Perm())
	expired := relayEvidenceJob{ID: "expired-evidence", Data: []byte(`{}`), Created: time.Now().Add(-diagnosticRetention - time.Minute).UnixMilli()}
	require.NoError(t, commitRelayEvidenceBatch(dir, []relayEvidenceJob{expired})[0])
	_, err = ReadRelayEvidence("expired-evidence")
	require.ErrorContains(t, err, "expired")
}

func TestRelayUpstreamEnvelopeClassification(t *testing.T) {
	for _, tc := range []struct {
		body    string
		failure bool
	}{
		{`{"type":"error","message":"failed","error":{"type":"overloaded_error","message":"busy"}}`, true},
		{`{"request_id":"abc","code":"Throttling","message":"slow down"}`, true},
		{`{"type":"message","message":{"content":[]}}`, false},
		{`{"message":"ordinary successful message"}`, false},
		{`{"error":null}`, false},
		{`{"error":false,"message":"normal"}`, false},
		{`{"error":0,"message":"normal"}`, false},
		{`{"error":[],"message":"normal"}`, false},
		{`{"error":{}}`, false},
		{`{"error":"upstream failed"}`, true},
	} {
		t.Run(tc.body, func(t *testing.T) { assert.Equal(t, tc.failure, RelayUpstreamEnvelopeError([]byte(tc.body)) != nil) })
	}
}

type diagnosticTestTransport func(*http.Request) (*http.Response, error)

func (f diagnosticTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRelayDiagnosticExchangeLimitDoesNotReuseIdentifier(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Set(common.RequestIdKey, "limit-test")
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelId: 15}}
	BeginRelayDiagnosticAttempt(c, info)
	client := &http.Client{Transport: diagnosticTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"X-Request-Id": []string{"old-id"}}, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})}
	for range diagnosticAttemptLimit + 1 {
		req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
		require.NoError(t, err)
		resp, err := RelayHTTPClient(c, info, client).Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}
	state := relayDiagnostics(c)
	assert.Len(t, state.Attempts, diagnosticAttemptLimit)
	assert.Equal(t, 1, state.Omitted)
	assert.Empty(t, state.current.Identifiers)
	assert.Equal(t, "exchange_limit_exceeded", state.current.MissingID)
}

func TestRelayDiagnosticRawBoundsAndMetadataPrivacy(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "errors")
	t.Setenv("RELAY_DIAGNOSTICS_DIR", filepath.Join(t.TempDir(), "private"))
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header.Set("Authorization", "Bearer private-incoming-token")
	c.Set(common.RequestIdKey, "bounds-test")
	StartRelayDiagnostics(c)
	RecordRelayDiagnosticFailure(c, "request_validation", io.ErrUnexpectedEOF)
	state := relayDiagnostics(c)
	assert.Contains(t, state.current.secrets, "private-incoming-token")
	state.current = nil
	payload := strings.Repeat("a", diagnosticProbeLimit*2)
	client := &http.Client{Transport: diagnosticTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 500, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(payload))}, nil
	})}
	req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
	require.NoError(t, err)
	resp, err := RelayHTTPClient(c, nil, client).Do(req)
	require.NoError(t, err)
	observed, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, payload, string(observed))
	assert.LessOrEqual(t, len(state.current.prefix)+len(state.current.tail), diagnosticBodyLimit)
	assert.True(t, state.current.Truncated)
	assert.Equal(t, "request_validation", state.Failure.Stage)
	FinishRelayDiagnostics(c)
	data, err := ReadRelayEvidence("bounds-test")
	require.NoError(t, err)
	assert.Less(t, len(data), diagnosticRecordLimit)
}

func TestRelayDiagnosticMetadataExcludesRawFailure(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header.Set("Authorization", "Bearer known-secret-123")
	StartRelayDiagnostics(c)
	RecordRelayDiagnosticFailure(c, "request_validation", fmt.Errorf("private conversation known-secret-123 %s", strings.Repeat("x", 10000)))
	other := model.NewLogOther()
	AppendRelayDiagnostics(c, other)
	metadata := other.JSONString()
	assert.NotContains(t, metadata, "private conversation")
	assert.NotContains(t, metadata, "known-secret-123")
	assert.Less(t, len(metadata), 4096)
}

func TestRelayDiagnosticTerminalFailureIsRecordedBeforeLogSnapshot(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	stream := relaycommon.NewStreamStatus()
	stream.SetEndReason(relaycommon.StreamEndReasonEOF, nil)
	stream.RequireTerminal()
	info := &relaycommon.RelayInfo{StreamStatus: stream, ChannelMeta: &relaycommon.ChannelMeta{}}
	other := model.NewLogOther()
	AppendRelayLogAdminInfo(c, info, other)
	assert.Contains(t, other.JSONString(), "stream_incomplete")
}

func TestRelayDiagnosticLocalFailureEvidencePreservesRedactedCause(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "errors")
	t.Setenv("RELAY_DIAGNOSTICS_DIR", filepath.Join(t.TempDir(), "private"))
	t.Setenv("RELAY_DIAGNOSTICS_CHANNELS", "")
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header.Set("Authorization", "Bearer local-secret-123")
	c.Set(common.RequestIdKey, "local-failure-test")
	RecordRelayDiagnosticFailure(c, "request_validation", fmt.Errorf("invalid JSON local-secret-123"))
	other := model.NewLogOther()
	AppendRelayDiagnostics(c, other)
	assert.NotContains(t, other.JSONString(), "invalid JSON")
	FinishRelayDiagnostics(c)
	evidence, err := ReadRelayEvidence("local-failure-test")
	require.NoError(t, err)
	assert.Contains(t, string(evidence), "invalid JSON")
	assert.NotContains(t, string(evidence), "local-secret-123")
}

func TestRelayDiagnosticProviderIdentifierHeaders(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	for _, header := range relayRequestIDHeaders {
		t.Run(header, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			client := &http.Client{Transport: diagnosticTestTransport(func(*http.Request) (*http.Response, error) {
				h := make(http.Header)
				h.Set(header, "provider-id-123")
				h.Set("Content-Type", "application/json; private=do-not-log")
				return &http.Response{StatusCode: 429, Header: h, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
			})}
			req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
			require.NoError(t, err)
			resp, err := RelayHTTPClient(c, nil, client).Do(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			state := relayDiagnostics(c)
			require.Len(t, state.current.Identifiers, 1)
			assert.Equal(t, RelayIdentifier{Kind: "request", Source: "header:" + header, Value: "provider-id-123"}, state.current.Identifiers[0])
			assert.Equal(t, "application/json", state.current.ContentType)
			assert.Empty(t, state.current.MissingID)
		})
	}
}

func TestRelayDiagnosticFragmentedSSEKeepsIdentifierKinds(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	payload := "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg-123\"},\"trace_id\":\"trace-123\"}\n\ndata: {\"type\":\"error\",\"request_id\":\"req-123\",\"error\":{\"message\":\"busy\"}}\n\n"
	client := &http.Client{Transport: diagnosticTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(iotest.OneByteReader(strings.NewReader(payload)))}, nil
	})}
	req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
	require.NoError(t, err)
	resp, err := RelayHTTPClient(c, nil, client).Do(req)
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, payload, string(body))
	for line := range strings.SplitSeq(payload, "\n") {
		if data, ok := strings.CutPrefix(line, "data: "); ok {
			ObserveRelayStreamData(c, data)
		}
	}
	state := relayDiagnostics(c)
	require.Len(t, state.current.Identifiers, 3)
	assert.Contains(t, state.current.Identifiers, RelayIdentifier{Kind: "completion", Source: "sse:message.id", Value: "msg-123"})
	assert.Contains(t, state.current.Identifiers, RelayIdentifier{Kind: "trace", Source: "sse:trace_id", Value: "trace-123"})
	assert.Contains(t, state.current.Identifiers, RelayIdentifier{Kind: "request", Source: "sse:request_id", Value: "req-123"})
	assert.Equal(t, "upstream_envelope", state.Failure.Stage)
}

func TestRelayDiagnosticDiskBudgetEvictsOldestEvidence(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	older := filepath.Join(dir, "relay-old.json")
	file, err := os.Create(older)
	require.NoError(t, err)
	require.NoError(t, file.Truncate(diagnosticStoreBudget))
	require.NoError(t, file.Close())
	past := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(older, past, past))
	newer := filepath.Join(dir, "relay-new.json")
	require.NoError(t, os.WriteFile(newer, []byte(`{}`), 0600))
	require.NoError(t, pruneRelayEvidence(dir, 1024))
	_, err = os.Stat(older)
	assert.True(t, os.IsNotExist(err))
	_, err = os.Stat(newer)
	assert.NoError(t, err)
}

func TestRelayDiagnosticStartupExpiresEvidenceWithCaptureDisabled(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	t.Setenv("RELAY_DIAGNOSTICS_DIR", dir)
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	path := filepath.Join(dir, "relay-expired.json")
	require.NoError(t, os.WriteFile(path, []byte(`{}`), 0600))
	past := time.Now().Add(-diagnosticRetention - time.Minute)
	require.NoError(t, os.Chtimes(path, past, past))
	InitRelayDiagnosticStore()
	_, err := os.Stat(path)
	assert.True(t, os.IsNotExist(err))
}

func TestRelayDiagnosticTransportFailuresPreserveClassification(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	for _, tc := range []struct {
		name    string
		failure error
		code    string
	}{
		{"cancelled", context.Canceled, "context_cancelled"},
		{"timeout", context.DeadlineExceeded, "timeout"},
		{"connection", io.ErrUnexpectedEOF, "transport_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			client := &http.Client{Transport: diagnosticTestTransport(func(*http.Request) (*http.Response, error) { return nil, tc.failure })}
			req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
			require.NoError(t, err)
			_, err = RelayHTTPClient(c, nil, client).Do(req)
			require.ErrorIs(t, err, tc.failure)
			state := relayDiagnostics(c)
			assert.Equal(t, tc.code, state.Failure.Code)
			assert.Equal(t, "response_headers_not_received", state.current.MissingID)
			assert.Zero(t, state.current.HTTPStatus)
		})
	}
}

func TestRelayDiagnosticFailedHandshakeAndWriteKeepTheirStage(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	for _, stage := range []string{"tls", "request_write"} {
		t.Run(stage, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			client := &http.Client{Transport: diagnosticTestTransport(func(req *http.Request) (*http.Response, error) {
				trace := httptrace.ContextClientTrace(req.Context())
				if stage == "tls" {
					trace.TLSHandshakeStart()
					trace.TLSHandshakeDone(tls.ConnectionState{}, io.ErrUnexpectedEOF)
				} else {
					trace.WroteRequest(httptrace.WroteRequestInfo{Err: io.ErrUnexpectedEOF})
				}
				return nil, io.ErrUnexpectedEOF
			})}
			req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
			require.NoError(t, err)
			_, err = RelayHTTPClient(c, nil, client).Do(req)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			assert.Equal(t, stage, relayDiagnostics(c).Failure.Stage)
		})
	}
}

func TestRelayDiagnosticStatusMappingPreservesUpstreamAndInternalStatus(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	client := &http.Client{Transport: diagnosticTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 429, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"error":{"type":"rate_limit_error","message":"busy"}}`))}, nil
	})}
	req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
	require.NoError(t, err)
	resp, err := RelayHTTPClient(c, nil, client).Do(req)
	require.NoError(t, err)
	apiErr := RelayErrorHandler(c, resp, false)
	require.NotNil(t, apiErr)
	ResetStatusCode(apiErr, `{"429":"504"}`)
	RecordRelayDiagnosticFailure(c, "relay", apiErr)
	state := relayDiagnostics(c)
	assert.Equal(t, 429, state.current.HTTPStatus)
	assert.Equal(t, 429, state.current.InternalStatus)
	assert.Equal(t, 504, state.current.GatewayStatus)
}

func TestRelayDiagnosticProductionContextKeepsPreMappingStatusAndSafeError(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "errors")
	t.Setenv("RELAY_DIAGNOSTICS_DIR", filepath.Join(t.TempDir(), "evidence"))
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"messages":[{"content":"synthetic diagnostic input"}]}`))
	c.Set(common.RequestIdKey, "production-context")
	StartRelayDiagnostics(c)
	_, err := io.ReadAll(c.Request.Body)
	require.NoError(t, err)
	raw := `{"error":{"code":"rate_limit_error","message":"synthetic sensitive provider message Bearer synthetic-credential"}}`
	client := &http.Client{Transport: diagnosticTestTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 429, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(raw))}, nil
	})}
	req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
	require.NoError(t, err)
	resp, err := RelayHTTPClient(c, nil, client).Do(req)
	require.NoError(t, err)
	apiErr := RelayErrorHandler(c.Request.Context(), resp, true)
	require.NotNil(t, apiErr)
	assert.NotContains(t, apiErr.Error(), "sensitive provider")
	assert.NotContains(t, apiErr.Error(), "synthetic-credential")
	ResetStatusCode(apiErr, `{"429":504}`)
	RecordRelayDiagnosticFailure(c, "relay", apiErr)
	c.Writer.WriteHeader(504)
	FinishRelayDiagnostics(c)
	evidence, err := ReadRelayEvidence("production-context")
	require.NoError(t, err)
	assert.Contains(t, string(evidence), "synthetic diagnostic input")
	assert.Contains(t, string(evidence), "synthetic sensitive provider message")
	assert.NotContains(t, string(evidence), "synthetic-credential")
	state := relayDiagnostics(c)
	assert.Equal(t, 429, state.current.InternalStatus)
	assert.Equal(t, 504, state.current.GatewayStatus)
	assert.Equal(t, 504, state.ClientStatus)
}

func TestRelayDiagnosticCleanupReadErrorCannotReplaceTimeout(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	StartRelayDiagnostics(c)
	state := relayDiagnostics(c)
	attempt := &RelayAttempt{StartedAt: time.Now().UnixMilli()}
	state.current = attempt
	state.Attempts = append(state.Attempts, attempt)
	stream := relaycommon.NewStreamStatus()
	stream.SetEndReason(relaycommon.StreamEndReasonTimeout, nil)
	PrepareRelayDiagnosticClose(c, stream)
	reader := &diagnosticResponseBody{ReadCloser: io.NopCloser(iotest.ErrReader(fmt.Errorf("http2: response body closed"))), state: state, attempt: attempt}
	_, err := reader.Read(make([]byte, 1))
	require.Error(t, err)
	assert.Equal(t, "stream_timeout", state.Failure.Stage)
	assert.NotContains(t, state.current.failureDetail, "body closed")
}

func TestRelayDiagnosticFailureFragmentSurvivesTransportReadAhead(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "errors")
	t.Setenv("RELAY_DIAGNOSTICS_DIR", filepath.Join(t.TempDir(), "evidence"))
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Set(common.RequestIdKey, "failure-fragment")
	StartRelayDiagnostics(c)
	state := relayDiagnostics(c)
	attempt := &RelayAttempt{CaptureReason: "enabled", stream: true, StartedAt: time.Now().UnixMilli()}
	state.current = attempt
	state.Attempts = append(state.Attempts, attempt)
	event := `{"type":"error","request_id":"failure-event-id","error":{"message":"synthetic failure fragment"}}`
	payload := strings.Repeat("normal leading bytes\n", 1000) + "data: " + event + "\n\n" + strings.Repeat("normal trailing bytes\n", 1000)
	body := &diagnosticResponseBody{ReadCloser: io.NopCloser(strings.NewReader(payload)), state: state, attempt: attempt}
	_, err := io.ReadAll(body)
	require.NoError(t, err)
	assert.Nil(t, state.Failure, "transport must not classify an SSE event ahead of its consumer")
	ObserveRelayStreamData(c, event)
	FinishRelayDiagnostics(c)
	data, err := ReadRelayEvidence("failure-fragment")
	require.NoError(t, err)
	var saved struct {
		Attempts []struct {
			Prefix   string `json:"response_prefix"`
			Tail     string `json:"response_tail"`
			Fragment string `json:"failure_fragment"`
		}
	}
	require.NoError(t, common.Unmarshal(data, &saved))
	require.Len(t, saved.Attempts, 1)
	assert.NotContains(t, saved.Attempts[0].Prefix, "synthetic failure fragment")
	assert.NotContains(t, saved.Attempts[0].Tail, "synthetic failure fragment")
	assert.Contains(t, saved.Attempts[0].Fragment, "synthetic failure fragment")
}

func TestRelayEvidenceReplicaProcess(t *testing.T) {
	if role := os.Getenv("RELAY_EVIDENCE_TEST_ROLE"); role != "" {
		id := os.Getenv("RELAY_EVIDENCE_TEST_ID")
		if role == "write" {
			require.NoError(t, writeRelayEvidence(id, []byte(`{"marker":"synthetic shared evidence"}`)))
		} else {
			data, err := ReadRelayEvidence(id)
			require.NoError(t, err)
			assert.Contains(t, string(data), "synthetic shared evidence")
		}
		return
	}
	dir := filepath.Join(t.TempDir(), "shared")
	require.NoError(t, os.MkdirAll(dir, 0700))
	t.Setenv("RELAY_DIAGNOSTICS_DIR", dir)
	commands := make([]*exec.Cmd, 0, 2)
	for _, id := range []string{"replica-one", "replica-two"} {
		command := exec.Command(os.Args[0], "-test.run=^TestRelayEvidenceReplicaProcess$")
		command.Env = append(os.Environ(), "RELAY_EVIDENCE_TEST_ROLE=write", "RELAY_EVIDENCE_TEST_ID="+id)
		require.NoError(t, command.Start())
		commands = append(commands, command)
	}
	for _, command := range commands {
		require.NoError(t, command.Wait())
	}
	for _, id := range []string{"replica-one", "replica-two"} {
		command := exec.Command(os.Args[0], "-test.run=^TestRelayEvidenceReplicaProcess$")
		command.Env = append(os.Environ(), "RELAY_EVIDENCE_TEST_ROLE=read", "RELAY_EVIDENCE_TEST_ID="+id)
		output, err := command.CombinedOutput()
		require.NoError(t, err, string(output))
	}
	expired := relayEvidenceJob{ID: "expired-replica", Data: []byte(`{}`), Created: time.Now().Add(-diagnosticRetention - time.Minute).UnixMilli()}
	require.NoError(t, commitRelayEvidenceBatch(dir, []relayEvidenceJob{expired})[0])
	_, err := ReadRelayEvidence("expired-replica")
	require.ErrorContains(t, err, "expired")
	_, err = ReadRelayEvidence("replica-two")
	require.NoError(t, err)
}

func TestRelayDiagnosticWebSocketSessionIdentifierIsNotRequestIdentifier(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "errors")
	t.Setenv("RELAY_DIAGNOSTICS_DIR", filepath.Join(t.TempDir(), "evidence"))
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodGet, "/v1/realtime", nil)
	c.Set(common.RequestIdKey, "websocket-session")
	StartRelayDiagnostics(c)
	ObserveRelayWebSocketHandshake(c, nil, &http.Response{StatusCode: 101, Header: make(http.Header)}, nil, time.Now())
	frame := []byte(`{"header":{"sid":"session-synthetic-123","code":10110,"message":"synthetic websocket error"}}`)
	ObserveRelayWebSocketFrame(c, frame)
	state := relayDiagnostics(c)
	assert.Contains(t, state.current.Identifiers, RelayIdentifier{Kind: "session", Source: "websocket:header.sid", Value: "session-synthetic-123"})
	assert.NotEmpty(t, state.current.MissingID)
	assert.Empty(t, c.GetString(common.UpstreamRequestIdKey))
	FinishRelayDiagnostics(c)
	evidence, err := ReadRelayEvidence("websocket-session")
	require.NoError(t, err)
	assert.Contains(t, string(evidence), "synthetic websocket error")
	assert.Contains(t, string(evidence), "session-synthetic-123")
}

func BenchmarkRelayDiagnosticsDelivery(b *testing.B) {
	const event = `{"id":"chatcmpl-synthetic","object":"chat.completion.chunk","model":"synthetic","choices":[{"index":0,"delta":{"content":"synthetic streamed output"}}]}`
	payload := strings.Repeat("data: "+event+"\n\n", 300)
	gin.SetMode(gin.TestMode)
	for _, mode := range []string{"off", "default", "capture"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			for b.Loop() {
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
				state := &RelayDiagnosticState{disabled: mode == "off"}
				attempt := &RelayAttempt{stream: true, StartedAt: time.Now().UnixMilli()}
				if mode == "capture" {
					attempt.CaptureReason = "enabled"
				}
				state.current = attempt
				state.Attempts = []*RelayAttempt{attempt}
				c.Set(diagnosticContextKey, state)
				var reader io.Reader = strings.NewReader(payload)
				if mode != "off" {
					reader = &diagnosticResponseBody{ReadCloser: io.NopCloser(reader), state: state, attempt: attempt}
				}
				scanner := bufio.NewScanner(reader)
				for scanner.Scan() {
					data, ok := strings.CutPrefix(scanner.Text(), "data: ")
					if !ok {
						continue
					}
					if mode != "off" {
						ObserveRelayStreamData(c, data)
					}
					var decoded dto.ChatCompletionsStreamResponse
					if err := common.UnmarshalJsonStr(data, &decoded); err != nil {
						b.Fatal(err)
					}
				}
				if err := scanner.Err(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRelayDiagnosticProviderFeeBoundaryUsesTrustedRouteAndSafeError(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	for _, off := range []bool{false, true} {
		for _, provider := range []int{constant.ChannelTypeAnthropic, constant.ChannelTypeXai} {
			t.Run(fmt.Sprintf("off=%t/provider=%d", off, provider), func(t *testing.T) {
				if off {
					t.Setenv("RELAY_DIAGNOSTICS", "off")
				} else {
					t.Setenv("RELAY_DIAGNOSTICS", "")
				}
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
				info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: provider}}
				raw := `{"error":{"message":"synthetic private Failed check: SAFETY_CHECK_TYPE","type":"server_error","code":"synthetic-secret","param":"synthetic-secret","metadata":{"private":"synthetic-secret"}}}`
				client := &http.Client{Transport: diagnosticTestTransport(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: 400, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(raw))}, nil
				})}
				req, err := http.NewRequest(http.MethodPost, "https://example.invalid", nil)
				require.NoError(t, err)
				response, err := RelayHTTPClient(c, info, client).Do(req)
				require.NoError(t, err)
				apiErr := RelayErrorHandler(c.Request.Context(), response, false)
				require.NotNil(t, apiErr)
				assert.Equal(t, provider == constant.ChannelTypeXai, apiErr.GetErrorCode() == types.ErrorCodeViolationFeeGrokCSAM)
				encoded, err := common.Marshal(apiErr.ToOpenAIError())
				require.NoError(t, err)
				assert.NotContains(t, string(encoded), "synthetic-secret")
				assert.NotContains(t, string(encoded), "synthetic private")
				assert.NotContains(t, string(encoded), CSAMViolationMarker)
			})
		}
	}
}

func TestRelayDiagnosticPublicStreamMetadataDoesNotContainErrorOriginals(t *testing.T) {
	state := relaycommon.NewStreamStatus()
	original := errors.New("synthetic sensitive stream exception")
	state.SetEndReason(relaycommon.StreamEndReasonHandlerStop, original)
	state.RecordError(original.Error())
	info := &relaycommon.RelayInfo{IsStream: true, StreamStatus: state}
	other := model.NewLogOther()
	appendStreamStatus(info, other)
	assert.NotContains(t, other.JSONString(), original.Error())
	assert.NotContains(t, state.Summary(), original.Error())
	snapshot, err := common.Marshal(state.OutcomeSnapshot())
	require.NoError(t, err)
	assert.NotContains(t, string(snapshot), original.Error())
}

func TestRelayEvidenceRestartRebuildsLostIndexFromDurableSegments(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "shared")
	require.NoError(t, os.MkdirAll(dir, 0700))
	t.Setenv("RELAY_DIAGNOSTICS_DIR", dir)
	require.NoError(t, writeRelayEvidence("recover-after-index-loss", []byte(`{"marker":"synthetic durable segment"}`)))
	require.NoError(t, os.Remove(filepath.Join(dir, ".evidence-index.jsonl")))
	diagnosticStoreLock.Lock()
	delete(diagnosticIndexCache, dir)
	diagnosticStoreLock.Unlock()
	InitRelayDiagnosticStore()
	diagnosticReadIndexes.Delete(dir)
	data, err := ReadRelayEvidence("recover-after-index-loss")
	require.NoError(t, err)
	assert.Contains(t, string(data), "synthetic durable segment")
}

func TestPublicRelayErrorCopiesSafeFieldsAndPreservesInternalOptions(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	const secret = "synthetic-provider-private-marker"
	original := types.WithOpenAIError(types.OpenAIError{Message: secret, Type: secret, Code: secret, Param: secret, Metadata: []byte(`{"private":"` + secret + `"}`)}, 503, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
	safe := PublicRelayError(original)
	require.NotSame(t, original, safe)
	assert.Equal(t, 503, safe.StatusCode)
	assert.True(t, types.IsSkipRetryError(safe))
	assert.False(t, types.IsRecordErrorLog(safe))
	assert.Contains(t, original.Error(), secret)
	assert.NotContains(t, safe.Error(), secret)
	assert.Empty(t, safe.Metadata)
	encoded, err := common.Marshal(safe.ToOpenAIError())
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), secret)
	encoded, err = common.Marshal(safe.ToClaudeError())
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), secret)
	RecordPolicyFailure(c, 1, original, PolicyDecision{Action: "stop", Reason: "test"})
	RecordRequestPolicyTermination(c, original)
	records, err := common.Marshal(RequestPolicy(c).Events())
	require.NoError(t, err)
	assert.NotContains(t, string(records), secret)
	assert.Equal(t, secret, string(original.GetErrorCode()))
}

func TestRelayPublicSDKAndOpaqueErrorsNeverReachOrdinaryLogsOrExports(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_CAPTURE", "")
	previousDB, previousLogDB := model.DB, model.LOG_DB
	previousMain, previousLog := common.MainDatabaseType(), common.LogDatabaseType()
	previousRedis, previousMemory := common.RedisEnabled, common.MemoryCacheEnabled
	previousAuto, previousLogs := common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled
	database, err := gorm.Open(sqlite.Open("file:"+common.NewRequestId()+"?mode=memory&cache=shared"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, database.AutoMigrate(&model.User{}, &model.Log{}, &model.Channel{}))
	sqlDB, err := database.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(4)
	model.DB, model.LOG_DB = database, database
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	common.RedisEnabled, common.MemoryCacheEnabled = false, false
	common.AutomaticDisableChannelEnabled = false
	constant.ErrorLogEnabled = true
	t.Cleanup(func() {
		model.DB, model.LOG_DB = previousDB, previousLogDB
		common.SetDatabaseTypes(previousMain, previousLog)
		common.RedisEnabled, common.MemoryCacheEnabled = previousRedis, previousMemory
		common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled = previousAuto, previousLogs
		_ = sqlDB.Close()
	})
	user := model.User{Id: 298501, Username: "synthetic-private-error-owner", AffCode: "synthetic-private-error-owner", Status: common.UserStatusEnabled, Role: common.RoleCommonUser, Group: "default"}
	require.NoError(t, database.Create(&user).Error)
	require.NoError(t, database.Create(&model.Channel{Id: 1, Name: "synthetic", Type: constant.ChannelTypeAws}).Error)
	const secret = "synthetic-upstream-private-marker"
	for _, mode := range []string{"", "off"} {
		for _, style := range []string{"opaque", "sdk"} {
			t.Run(mode+"/"+style, func(t *testing.T) {
				t.Setenv("RELAY_DIAGNOSTICS", mode)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
				id := "safe-export-" + mode + "-" + style
				c.Set(common.RequestIdKey, id)
				c.Set("id", user.Id)
				c.Set("username", user.Username)
				c.Set("original_model", "synthetic-sdk-model")
				var original *types.NewAPIError
				if style == "sdk" {
					original = types.NewOpenAIError(errors.New(secret), types.ErrorCodeAwsInvokeError, 503)
				} else {
					original = types.WithOpenAIError(types.OpenAIError{Message: secret, Type: secret, Code: secret, Param: secret, Metadata: []byte(`{"private":"` + secret + `"}`)}, 503)
				}
				beforeDecision := DecideRelayRetry(c, original, 1)
				beforeCode := original.GetErrorCode()
				var output bytes.Buffer
				common.LogWriterMu.Lock()
				oldErrorWriter, oldWriter := gin.DefaultErrorWriter, gin.DefaultWriter
				gin.DefaultErrorWriter, gin.DefaultWriter = &output, &output
				common.LogWriterMu.Unlock()
				ProcessChannelError(c, types.ChannelError{ChannelId: 1, ChannelType: constant.ChannelTypeAws}, original, &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelId: 1}})
				common.LogWriterMu.Lock()
				gin.DefaultErrorWriter, gin.DefaultWriter = oldErrorWriter, oldWriter
				common.LogWriterMu.Unlock()
				assert.NotContains(t, output.String(), secret)
				assert.Contains(t, original.Error(), secret)
				assert.Equal(t, beforeCode, original.GetErrorCode())
				assert.Equal(t, beforeDecision, DecideRelayRetry(c, original, 1))
				safe := PublicRelayError(original)
				api, err := common.Marshal(safe.ToOpenAIError())
				require.NoError(t, err)
				assert.NotContains(t, string(api), secret)
				var stored model.Log
				require.NoError(t, database.Where("request_id = ?", id).First(&stored).Error)
				encoded, err := common.Marshal(stored)
				require.NoError(t, err)
				assert.NotContains(t, string(encoded), secret)
				var exported []byte
				require.NoError(t, model.StreamAllLogs(context.Background(), model.LogFilter{RequestId: id}, common.RoleRootUser, func(row *model.Log) error {
					line, e := common.Marshal(row)
					exported = append(exported, line...)
					return e
				}))
				assert.NotEmpty(t, exported)
				assert.NotContains(t, string(exported), secret)
			})
		}
	}
}

func TestRelayEvidenceEvictionPreservesNewestAndReplaysTombstones(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	t.Setenv("RELAY_DIAGNOSTICS_DIR", dir)
	now := time.Now()
	for i := range 6 {
		name := filepath.Join(dir, fmt.Sprintf("relay-eviction-%d.json", i))
		require.NoError(t, os.WriteFile(name, []byte(`{}`), 0600))
		created := now.Add(time.Duration(i-6) * time.Minute)
		require.NoError(t, os.Chtimes(name, created, created))
	}
	require.NoError(t, withRelayEvidenceIndex(dir, func(index *relayEvidenceIndex, journal *os.File) error {
		// Reserve all but four bytes: only the two newest two-byte records fit.
		return evictRelayEvidence(dir, index, journal, diagnosticDataBudget-4, 0)
	}))
	for i := range 6 {
		body, err := ReadRelayEvidence(fmt.Sprintf("eviction-%d", i))
		if i < 4 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			assert.JSONEq(t, `{}`, string(body))
		}
	}
	expired := relayEvidenceJob{ID: "eviction-expired-segment", Data: []byte(`{}`), Created: now.Add(-diagnosticRetention - time.Minute).UnixMilli()}
	require.NoError(t, commitRelayEvidenceBatch(dir, []relayEvidenceJob{expired})[0])
	require.NoError(t, withRelayEvidenceIndex(dir, func(index *relayEvidenceIndex, journal *os.File) error {
		return evictRelayEvidence(dir, index, journal, 0, 0)
	}))
	// Reconstruct the writer cache exactly as a restarted replica does. Removed
	// segments and legacy entries must not be resurrected from the index journal.
	diagnosticStoreLock.Lock()
	delete(diagnosticIndexCache, dir)
	diagnosticStoreLock.Unlock()
	require.NoError(t, withRelayEvidenceIndex(dir, func(index *relayEvidenceIndex, journal *os.File) error { return nil }))
	_, err := ReadRelayEvidence(expired.ID)
	require.Error(t, err)
	body, err := ReadRelayEvidence("eviction-5")
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(body))
}

func TestRelayEvidenceReaderRefreshesAfterPartialAppendReplacementAndTruncation(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	t.Setenv("RELAY_DIAGNOSTICS_DIR", dir)
	jobs := []relayEvidenceJob{
		{ID: "reader-first", Data: []byte(`{"source":"first"}`), Created: time.Now().UnixMilli()},
		{ID: "reader-second", Data: []byte(`{"source":"second"}`), Created: time.Now().UnixMilli()},
	}
	for _, err := range commitRelayEvidenceBatch(dir, jobs) {
		require.NoError(t, err)
	}
	first, err := lookupRelayEvidenceEntry(dir, "relay-reader-first.json")
	require.NoError(t, err)
	second, err := lookupRelayEvidenceEntry(dir, "relay-reader-second.json")
	require.NoError(t, err)
	firstLine, err := common.Marshal(first)
	require.NoError(t, err)
	firstLine = append(firstLine, '\n')
	secondLine, err := common.Marshal(second)
	require.NoError(t, err)
	secondLine = append(secondLine, '\n')
	path := filepath.Join(dir, ".evidence-index.jsonl")
	require.NoError(t, os.WriteFile(path, nil, 0600))
	for range 2 {
		_, err = ReadRelayEvidence("reader-first")
		require.Error(t, err)
	}
	// A tail without its newline is uncommitted. The next lookup must revisit
	// that offset after the other process completes the record.
	split := len(firstLine) / 2
	require.NoError(t, os.WriteFile(path, firstLine[:split], 0600))
	_, err = ReadRelayEvidence("reader-first")
	require.Error(t, err)
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	require.NoError(t, err)
	_, err = file.Write(firstLine[split:])
	require.NoError(t, err)
	require.NoError(t, file.Close())
	body, err := ReadRelayEvidence("reader-first")
	require.NoError(t, err)
	assert.JSONEq(t, string(jobs[0].Data), string(body))
	// Snapshot replacement can retain the same byte length while changing inode.
	replacement := path + ".replacement"
	require.NoError(t, os.WriteFile(replacement, secondLine, 0600))
	require.NoError(t, os.Rename(replacement, path))
	_, err = ReadRelayEvidence("reader-first")
	require.Error(t, err)
	body, err = ReadRelayEvidence("reader-second")
	require.NoError(t, err)
	assert.JSONEq(t, string(jobs[1].Data), string(body))
	require.NoError(t, os.Truncate(path, 0))
	_, err = ReadRelayEvidence("reader-second")
	require.Error(t, err)
	// EOF misses cannot freeze the cache: later additions remain visible.
	require.NoError(t, os.WriteFile(path, firstLine, 0600))
	body, err = ReadRelayEvidence("reader-first")
	require.NoError(t, err)
	assert.JSONEq(t, string(jobs[0].Data), string(body))
}
