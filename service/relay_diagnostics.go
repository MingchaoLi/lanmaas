package service

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

var relayTraceIDHeaders = []string{"traceparent", "x-amzn-trace-id", "x-cloud-trace-context", "x-b3-traceid", "x-tt-logid"}

var relayRequestIDHeaders = []string{"x-request-id", "request-id", "x-amzn-requestid", "x-ms-request-id", "apim-request-id", "x-oneapi-request-id", "x-tc-requestid"}

type relayDiagnosticContextKey struct{}

const diagnosticContextKey = "relay_diagnostics"
const diagnosticBodyLimit = 16 << 10
const diagnosticProbeLimit = 64 << 10
const diagnosticAttemptLimit = 32

type RelayIdentifier struct {
	Kind   string `json:"kind"`
	Source string `json:"source"`
	Value  string `json:"value"`
}

type RelayFailure struct {
	Stage   string `json:"stage"`
	Code    string `json:"code"`
	Message string `json:"message"`
	At      int64  `json:"at"`
}

type RelayAttempt struct {
	Attempt         int               `json:"attempt"`
	Exchange        int               `json:"exchange"`
	ChannelID       int               `json:"channel_id"`
	Model           string            `json:"model"`
	StartedAt       int64             `json:"started_at"`
	ElapsedMS       int64             `json:"elapsed_ms"`
	HTTPStatus      int               `json:"upstream_status"`
	GatewayStatus   int               `json:"gateway_error_status,omitempty"`
	InternalStatus  int               `json:"internal_error_status,omitempty"`
	ContentType     string            `json:"content_type"`
	BytesRead       int64             `json:"bytes_read"`
	BodyComplete    bool              `json:"body_complete"`
	FirstByteMS     int64             `json:"first_byte_ms"`
	Identifiers     []RelayIdentifier `json:"identifiers"`
	MissingID       string            `json:"missing_id,omitempty"`
	Failure         *RelayFailure     `json:"failure,omitempty"`
	FailureDetail   string            `json:"failure_detail,omitempty"`
	FailureFragment string            `json:"failure_fragment,omitempty"`
	ErrorContext    string            `json:"error_context,omitempty"`
	errorContext    []byte
	failureDetail   string
	Request         string `json:"request,omitempty"`
	ResponsePrefix  string `json:"response_prefix,omitempty"`
	ResponseTail    string `json:"response_tail,omitempty"`
	Truncated       bool   `json:"truncated"`
	CaptureReason   string `json:"capture_reason"`
	request         []byte
	prefix          []byte
	tail            []byte
	probe           []byte
	stream          bool
	probeOverflow   bool
	readDone        bool
	streamObserved  bool
	closing         bool
	failureFragment []byte
	phase           string
	secrets         []string
}

type RelayDiagnosticState struct {
	mu                sync.Mutex
	RequestID         string          `json:"request_id"`
	Node              string          `json:"node"`
	ClientStatus      int             `json:"client_status"`
	Failure           *RelayFailure   `json:"failure,omitempty"`
	Attempts          []*RelayAttempt `json:"attempts"`
	Omitted           int             `json:"omitted_exchanges"`
	Capture           string          `json:"capture"`
	OriginalRequest   string          `json:"original_request,omitempty"`
	OriginalTruncated bool            `json:"original_truncated"`
	capture           bool
	disabled          bool
	channelFilter     map[int]bool
	original          []byte
	secrets           []string
	current           *RelayAttempt
	attempt           int
	channelType       int
	channelID         int
	model             string
}

// StartRelayDiagnostics never reads ahead. The normal body storage/validation
// path drives this tee, including invalid requests rejected before transport.
func StartRelayDiagnostics(c *gin.Context) {
	if c == nil || c.Request == nil {
		return
	}
	if _, ok := c.Get(diagnosticContextKey); ok {
		return
	}
	state := &RelayDiagnosticState{disabled: os.Getenv("RELAY_DIAGNOSTICS") == "off", RequestID: c.GetString(common.RequestIdKey), Node: common.NodeName[:min(len(common.NodeName), 256)], Capture: "disabled"}
	state.capture = !state.disabled && os.Getenv("RELAY_DIAGNOSTICS_CAPTURE") == "errors" && os.Getenv("RELAY_DIAGNOSTICS_DIR") != ""
	if state.capture {
		state.Capture = "errors_only"
	}
	if value := os.Getenv("RELAY_DIAGNOSTICS_CHANNELS"); value != "" {
		state.channelFilter = make(map[int]bool)
		for part := range strings.SplitSeq(value, ",") {
			if id, err := strconv.Atoi(strings.TrimSpace(part)); err == nil && id > 0 {
				state.channelFilter[id] = true
			}
		}
	}
	for _, secret := range relayHeaderSecrets(c.Request.Header) {
		state.addSecret(secret)
	}
	c.Set(diagnosticContextKey, state)
	c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), relayDiagnosticContextKey{}, state))
	if state.capture && c.Request.Body != nil {
		c.Request.Body = &diagnosticRequestBody{ReadCloser: c.Request.Body, state: state}
	}
}

func relayDiagnostics(c *gin.Context) *RelayDiagnosticState {
	if c == nil {
		return nil
	}
	StartRelayDiagnostics(c)
	value, ok := c.Get(diagnosticContextKey)
	if !ok {
		return nil
	}
	return value.(*RelayDiagnosticState)
}

func BeginRelayDiagnosticAttempt(c *gin.Context, info *relaycommon.RelayInfo) {
	state := relayDiagnostics(c)
	if state == nil {
		return
	}
	ResetUpstreamRequestID(c) // an earlier channel's ID is never the current channel's ID
	state.mu.Lock()
	defer state.mu.Unlock()
	state.attempt = RequestPolicy(c).Attempts
	state.channelID, state.model = 0, ""
	state.channelType = 0
	if info != nil && info.ChannelMeta != nil {
		state.channelID, state.model = info.ChannelId, info.UpstreamModelName
		state.channelType = info.ChannelType
		state.addSecret(info.ApiKey)
		for part := range strings.SplitSeq(info.ApiKey, "|") {
			state.addSecret(part)
		}
	}
	if info != nil && c.GetInt("channel_id") > 0 {
		state.channelID = c.GetInt("channel_id")
	}
	state.current = nil
}

// RelayHTTPClient wraps only the request-local client copy, preserving the
// shared transport, proxy, redirect, timeout, GetBody and SDK retry contracts.
func RelayHTTPClient(c *gin.Context, info *relaycommon.RelayInfo, client *http.Client) *http.Client {
	state := relayDiagnostics(c)
	if state == nil {
		return client
	}
	state.mu.Lock()
	if info != nil && info.ChannelMeta != nil {
		state.channelID, state.model = info.ChannelId, info.UpstreamModelName
		state.channelType = info.ChannelType
		state.addSecret(info.ApiKey)
		for part := range strings.SplitSeq(info.ApiKey, "|") {
			state.addSecret(part)
		}
	}
	state.mu.Unlock()
	if state.disabled {
		return client
	}
	return relayHTTPClientWithState(client, state)
}

// RelayHTTPClientForContext observes plugin fetches only when they inherit an
// active gateway request; background polling does not invent a local request ID.
func RelayHTTPClientForContext(ctx context.Context, client *http.Client) *http.Client {
	state, _ := ctx.Value(relayDiagnosticContextKey{}).(*RelayDiagnosticState)
	if state == nil || state.disabled {
		return client
	}
	return relayHTTPClientWithState(client, state)
}

func relayHTTPClientWithState(client *http.Client, state *RelayDiagnosticState) *http.Client {
	copyClient := *client
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	copyClient.Transport = &relayDiagnosticTransport{base: transport, state: state}
	return &copyClient
}

type relayDiagnosticTransport struct {
	base  http.RoundTripper
	state *RelayDiagnosticState
}

func (t *relayDiagnosticTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	s := t.state
	s.mu.Lock()
	if len(s.Attempts) >= diagnosticAttemptLimit {
		s.Omitted++
		s.current = &RelayAttempt{Attempt: s.attempt, ChannelID: s.channelID, MissingID: "exchange_limit_exceeded", CaptureReason: "exchange_limit_exceeded", secrets: slices.Clone(s.secrets)}
		s.mu.Unlock()
		return t.base.RoundTrip(req)
	}
	a := &RelayAttempt{Attempt: s.attempt, Exchange: len(s.Attempts) + 1, ChannelID: s.channelID, Model: s.model[:min(len(s.model), 256)], StartedAt: time.Now().UnixMilli(), MissingID: "response_headers_not_received", CaptureReason: "disabled", phase: "connect"}
	for _, secret := range relayHeaderSecrets(req.Header) {
		s.addSecret(secret)
	}
	if req.URL.User != nil {
		s.addSecret(req.URL.User.Username())
		if password, ok := req.URL.User.Password(); ok {
			s.addSecret(password)
		}
	}
	a.secrets = slices.Clone(s.secrets)
	for key, values := range req.URL.Query() {
		lower := strings.ToLower(key)
		if lower == "key" || strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "signature") || strings.Contains(lower, "api_key") {
			for _, secret := range values {
				s.addSecret(secret)
			}
			a.secrets = slices.Clone(s.secrets)
		}
	}
	if s.capture {
		a.CaptureReason = "enabled"
		if s.channelFilter != nil && !s.channelFilter[a.ChannelID] {
			a.CaptureReason = "channel_not_selected"
		}
	}
	s.current = a
	s.Attempts = append(s.Attempts, a)
	s.mu.Unlock()
	trace := &httptrace.ClientTrace{
		DNSStart:          func(httptrace.DNSStartInfo) { s.setPhase(a, "dns") },
		ConnectStart:      func(string, string) { s.setPhase(a, "connect") },
		TLSHandshakeStart: func() { s.setPhase(a, "tls") },
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if err == nil {
				s.setPhase(a, "response_headers")
			}
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err != nil {
				s.setPhase(a, "request_write")
			} else {
				s.setPhase(a, "response_headers")
			}
		},
		GotFirstResponseByte: func() { s.mu.Lock(); a.FirstByteMS = time.Now().UnixMilli() - a.StartedAt; s.mu.Unlock() },
	}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	if req.Body != nil && a.CaptureReason == "enabled" {
		req.Body = &diagnosticRequestBody{ReadCloser: req.Body, state: s, attempt: a}
	}
	resp, err := t.base.RoundTrip(req)
	s.mu.Lock()
	a.ElapsedMS = time.Now().UnixMilli() - a.StartedAt
	if resp != nil {
		a.HTTPStatus, a.ContentType = resp.StatusCode, relayDiagnosticContentType(resp.Header.Get("Content-Type"))
		a.stream = strings.Contains(strings.ToLower(a.ContentType), "text/event-stream")
		a.MissingID = "no_request_id_in_observed_headers_or_body"
		for _, name := range relayRequestIDHeaders {
			s.addIdentifier(a, "request", "header:"+name, resp.Header.Get(name))
		}
		for _, name := range relayTraceIDHeaders {
			s.addIdentifier(a, "trace", "header:"+name, resp.Header.Get(name))
		}
		if resp.StatusCode >= 400 {
			s.fail(a, "upstream_http", "http_status", http.StatusText(resp.StatusCode))
		}
		if resp.Body != nil {
			resp.Body = &diagnosticResponseBody{ReadCloser: resp.Body, state: s, attempt: a}
		}
	}
	if err != nil {
		code := "transport_error"
		var networkError net.Error
		if errors.Is(err, context.Canceled) {
			code = "context_cancelled"
		} else if errors.As(err, &networkError) && networkError.Timeout() {
			code = "timeout"
		}
		s.fail(a, a.phase, code, err.Error())
	}
	s.mu.Unlock()
	return resp, err
}

func (s *RelayDiagnosticState) setPhase(a *RelayAttempt, phase string) {
	s.mu.Lock()
	a.phase = phase
	s.mu.Unlock()
}
func (s *RelayDiagnosticState) fail(a *RelayAttempt, stage, code, message string) {
	if len(code) > 64 || !relayIdentifierPattern.MatchString(code) || redactRelayEvidence(code, a.secrets) != code {
		code = "upstream_error"
	}
	code = string(PublicRelayErrorCode(types.ErrorCode(code)))
	failure := &RelayFailure{Stage: stage, Code: code, Message: "Upstream request failed", At: time.Now().UnixMilli()}
	if a.Failure == nil {
		a.Failure = failure
		a.failureDetail = redactRelayEvidence(message[:min(len(message), 4096)], a.secrets)
	}
	if s.Failure == nil {
		s.Failure = failure
	}
}
func (s *RelayDiagnosticState) addIdentifier(a *RelayAttempt, kind, source, value string) {
	value = strings.TrimSpace(value)
	if len(value) == 0 || len(value) > 128 || !relayIdentifierPattern.MatchString(value) || redactRelayEvidence(value, a.secrets) != value {
		return
	}
	item := RelayIdentifier{Kind: kind, Source: source, Value: value}
	if !slices.Contains(a.Identifiers, item) && len(a.Identifiers) < 16 {
		a.Identifiers = append(a.Identifiers, item)
	}
	if kind == "request" {
		a.MissingID = ""
	}
}

func (s *RelayDiagnosticState) observeJSON(a *RelayAttempt, data []byte, source string) bool {
	root := gjson.ParseBytes(data)
	if !root.IsObject() {
		return false
	}
	// These explicitly named request identifiers are not completion/task IDs.
	for _, path := range []string{"request_id", "requestId", "requestID", "RequestId", "Response.RequestId", "error.request_id"} {
		result := root.Get(path)
		if result.Type == gjson.String {
			s.addIdentifier(a, "request", source+":"+path, result.String())
		}
	}
	for _, path := range []string{"trace_id", "traceId"} {
		result := root.Get(path)
		if result.Type == gjson.String {
			s.addIdentifier(a, "trace", source+":"+path, result.String())
		}
	}
	if id := root.Get("id"); id.Type == gjson.String {
		object := root.Get("object").String()
		event := root.Get("type").String()
		if strings.HasPrefix(object, "chat.completion") || object == "response" || event == "message" {
			s.addIdentifier(a, "completion", source+":id", id.String())
		}
	}
	for _, path := range []string{"message.id", "response.id", "responseId"} {
		if id := root.Get(path); id.Type == gjson.String {
			s.addIdentifier(a, "completion", source+":"+path, id.String())
		}
	}
	if id := root.Get("output.task_id"); id.Type == gjson.String {
		s.addIdentifier(a, "task", source+":output.task_id", id.String())
	}
	if id := root.Get("header.sid"); id.Type == gjson.String {
		s.addIdentifier(a, "session", source+":header.sid", id.String())
	}
	if upstreamErr := RelayUpstreamEnvelopeError(data); upstreamErr != nil {
		detail := gjson.GetBytes(data, "error.message").String()
		if detail == "" {
			detail = gjson.GetBytes(data, "message").String()
		}
		if detail == "" {
			detail = gjson.GetBytes(data, "error").String()
		}
		s.fail(a, "upstream_envelope", string(upstreamErr.GetErrorCode()), detail)
		return true
	}
	return false
}

type diagnosticRequestBody struct {
	io.ReadCloser
	state   *RelayDiagnosticState
	attempt *RelayAttempt
}

func (r *diagnosticRequestBody) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.state.mu.Lock()
	if r.attempt == nil {
		remaining := diagnosticBodyLimit - len(r.state.original)
		r.state.original = append(r.state.original, p[:min(n, remaining)]...)
		if n > remaining {
			r.state.OriginalTruncated = true
		}
	} else {
		remaining := diagnosticBodyLimit - len(r.attempt.request)
		r.attempt.request = append(r.attempt.request, p[:min(n, remaining)]...)
		if n > remaining {
			r.attempt.Truncated = true
		}
	}
	r.state.mu.Unlock()
	return n, err
}

type diagnosticResponseBody struct {
	io.ReadCloser
	state   *RelayDiagnosticState
	attempt *RelayAttempt
}

func (r *diagnosticResponseBody) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	s, a := r.state, r.attempt
	s.mu.Lock()
	defer s.mu.Unlock()
	a.BytesRead += int64(n)
	a.ElapsedMS = time.Now().UnixMilli() - a.StartedAt
	if a.CaptureReason == "enabled" {
		const half = diagnosticBodyLimit / 2
		if a.prefix == nil {
			a.prefix = make([]byte, 0, half)
		}
		remaining := half - len(a.prefix)
		a.prefix = append(a.prefix, p[:min(n, remaining)]...)
		if a.tail == nil {
			a.tail = make([]byte, 0, half)
		}
		if n >= half {
			a.tail = a.tail[:half]
			copy(a.tail, p[n-half:n])
		} else {
			if excess := len(a.tail) + n - half; excess > 0 {
				copy(a.tail, a.tail[excess:])
				a.tail = a.tail[:len(a.tail)-excess]
			}
			a.tail = append(a.tail, p[:n]...)
		}
		if a.BytesRead > diagnosticBodyLimit {
			a.Truncated = true
		}
	}
	// SSE is observed by the scanner at delivery time, never by transport read-ahead.
	if !a.stream && !a.probeOverflow {
		if len(a.probe)+n <= diagnosticProbeLimit {
			a.probe = append(a.probe, p[:n]...)
		} else {
			a.probeOverflow = true
		}
	}
	if err != nil {
		if !a.stream && !a.probeOverflow {
			s.observeJSON(a, a.probe, "body")
		}
		if a.probeOverflow && a.MissingID != "" {
			a.MissingID = "request_id_not_observed_within_probe_limit"
		}
		if err != io.EOF && !a.closing {
			s.fail(a, "response_read", "read_error", err.Error())
		}
		a.readDone = true
		a.BodyComplete = err == io.EOF
	}
	return n, err
}
func (r *diagnosticResponseBody) Close() error {
	r.state.mu.Lock()
	r.attempt.closing = true
	if r.attempt.MissingID != "" && !r.attempt.readDone {
		r.attempt.MissingID = "request_id_not_observed_before_body_closed"
	}
	if !r.attempt.stream && !r.attempt.probeOverflow && !r.attempt.readDone {
		r.state.observeJSON(r.attempt, r.attempt.probe, "body")
	}
	r.state.mu.Unlock()
	return r.ReadCloser.Close()
}

// ObserveRelayStreamData is called before any protocol DTO is decoded. It also
// covers custom scanners and lets error-event IDs survive malformed DTOs.
func ObserveRelayStreamData(c *gin.Context, data string) {
	s := relayDiagnostics(c)
	if s == nil || s.disabled {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.current
	if a == nil {
		return
	}
	if len(data) > diagnosticProbeLimit {
		a.probeOverflow = true
		a.Truncated = true
		if a.MissingID != "" {
			a.MissingID = "request_id_not_observed_within_probe_limit"
		}
		if a.CaptureReason == "enabled" && len(a.failureFragment) == 0 && strings.Contains(data, `"error"`) {
			a.failureFragment = []byte(data[:diagnosticBodyLimit])
		}
		return
	}
	// Ordinary content frames need no JSON walk. Keep the first completion/session
	// identifier, then observe only explicitly named request/trace IDs or errors.
	candidateError := strings.Contains(data, `"error"`) || strings.Contains(data, `"code"`) || strings.Contains(data, `"type":"error"`)
	candidateID := a.MissingID != "" && (strings.Contains(data, `"request_id"`) || strings.Contains(data, `"requestId"`) || strings.Contains(data, `"RequestId"`) || strings.Contains(data, `"requestID"`))
	if !a.streamObserved || candidateError || candidateID {
		a.streamObserved = true
		observedError := s.observeJSON(a, []byte(data), "sse")
		if observedError && len(a.failureFragment) == 0 && a.CaptureReason == "enabled" {
			a.failureFragment = []byte(data[:min(len(data), diagnosticBodyLimit)])
		}
	}
}

// PrepareRelayDiagnosticClose records a known stream outcome before cancelling
// reads. An error caused by our own Close cannot replace this cause.
func PrepareRelayDiagnosticClose(c *gin.Context, stream *relaycommon.StreamStatus) {
	RecordRelayDiagnosticStream(c, stream)
	s := relayDiagnostics(c)
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.current != nil {
		s.current.closing = true
	}
	s.mu.Unlock()
}

func relayDiagnosticsFromContext(ctx context.Context) *RelayDiagnosticState {
	if c, ok := ctx.(*gin.Context); ok {
		return relayDiagnostics(c)
	}
	state, _ := ctx.Value(relayDiagnosticContextKey{}).(*RelayDiagnosticState)
	return state
}

func RecordRelayDiagnosticFailureContext(ctx context.Context, stage string, err error) {
	if err == nil {
		return
	}
	s := relayDiagnosticsFromContext(ctx)
	if s != nil {
		s.recordFailure(stage, err)
	}
}

func RecordRelayDiagnosticFailure(c *gin.Context, stage string, err error) {
	if err == nil {
		return
	}
	s := relayDiagnostics(c)
	if s == nil {
		return
	}
	s.recordFailure(stage, err)
	s.mu.Lock()
	s.collectRequestIDs(c)
	s.mu.Unlock()
}

func (s *RelayDiagnosticState) recordFailure(stage string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current == nil {
		s.current = &RelayAttempt{Attempt: s.attempt, ChannelID: s.channelID, Model: s.model[:min(len(s.model), 256)], StartedAt: time.Now().UnixMilli(), MissingID: "no_http_response", CaptureReason: "disabled", secrets: slices.Clone(s.secrets)}
		if s.capture {
			s.current.CaptureReason = "enabled"
			if s.channelFilter != nil && !s.channelFilter[s.current.ChannelID] {
				s.current.CaptureReason = "channel_not_selected"
			}
		}
		if len(s.Attempts) < diagnosticAttemptLimit {
			s.Attempts = append(s.Attempts, s.current)
		}
	}
	code := "local_error"
	var apiErr *types.NewAPIError
	if errors.As(err, &apiErr) {
		if s.current.CaptureReason == "enabled" && len(s.current.errorContext) == 0 {
			if encoded, encodeErr := common.Marshal(apiErr.ToOpenAIError()); encodeErr == nil {
				s.current.errorContext = slices.Clone(encoded[:min(len(encoded), diagnosticBodyLimit)])
			}
		}
		code = string(apiErr.GetErrorCode())
		if s.current.InternalStatus == 0 {
			s.current.InternalStatus = apiErr.StatusCode
		}
		s.current.GatewayStatus = apiErr.StatusCode
	}
	s.fail(s.current, stage, code, err.Error())
}

func AppendRelayDiagnostics(c *gin.Context, other *model.LogOther) {
	s := relayDiagnostics(c)
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Snapshot before serializing: stream readers may still be finishing close.
	attempts := make([]RelayAttempt, 0, len(s.Attempts))
	for _, a := range s.Attempts {
		copyAttempt := *a
		copyAttempt.Identifiers = slices.Clone(a.Identifiers)
		copyAttempt.Request, copyAttempt.ResponsePrefix, copyAttempt.ResponseTail, copyAttempt.FailureDetail = "", "", "", ""
		copyAttempt.FailureFragment = ""
		copyAttempt.ErrorContext = ""
		attempts = append(attempts, copyAttempt)
	}
	other.SetAdmin("relay_attempts", attempts)
	other.SetAdmin("relay_diagnostic_capture", s.Capture)
	other.SetAdmin("relay_omitted_exchanges", s.Omitted)
	other.SetAdmin("relay_diagnostic_node", s.Node)
	s.collectRequestIDs(c)
}

// collectRequestIDs preserves transport-discovered identifiers without
// overwriting a more authoritative ID parsed by the provider handler.
func (s *RelayDiagnosticState) collectRequestIDs(c *gin.Context) {
	if s.current == nil {
		return
	}
	for _, id := range s.current.Identifiers {
		if id.Kind == "request" {
			rememberUpstreamRequestID(c, id.Value, id.Source)
		}
	}
}

var relayIdentifierPattern = regexp.MustCompile(`^[A-Za-z0-9._:/=+;-]+$`)
var relayCredentialPattern = regexp.MustCompile(`(?i)("?(?:authorization|proxy-authorization|cookie|set-cookie|api[_-]?key|access[_-]?token|refresh[_-]?token|session[_-]?token|password|client[_-]?secret|private[_-]?key|secret[_-]?key|signature)"?\s*[:=]\s*)(?:"(?:\\.|[^"\\])*"?|[^\s,}\r\n]+)`)
var relayBearerPattern = regexp.MustCompile(`(?i)\b(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+`)
var relayKeyPattern = regexp.MustCompile(`\b(?:sk-[A-Za-z0-9_-]{8,}|eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+)`)

func relayHeaderSecrets(headers http.Header) []string {
	var values []string
	for key, list := range headers {
		lower := strings.ToLower(key)
		if strings.Contains(lower, "authorization") || strings.Contains(lower, "cookie") || strings.Contains(lower, "api-key") || strings.Contains(lower, "apikey") {
			for _, value := range list {
				if value != "" {
					values = append(values, value)
					if _, token, ok := strings.Cut(value, " "); ok && token != "" {
						values = append(values, token)
					}
				}
			}
		}
	}
	return values
}
func redactRelayEvidence(value string, secrets []string) string {
	for _, secret := range secrets {
		if secret != "" {
			value = strings.ReplaceAll(value, secret, "[REDACTED]")
		}
	}
	value = relayCredentialPattern.ReplaceAllString(value, `${1}"[REDACTED]"`)
	value = relayBearerPattern.ReplaceAllString(value, "[REDACTED]")
	return relayKeyPattern.ReplaceAllString(value, "[REDACTED]")
}

// RelayUpstreamEnvelopeError rejects only explicit error envelopes, never a
// bare string or the ordinary message field of a successful protocol object.
func RelayUpstreamEnvelopeError(data []byte) *types.NewAPIError {
	if !gjson.ValidBytes(data) {
		return nil
	}
	root := gjson.ParseBytes(data)
	errorValue := root.Get("error")
	code := root.Get("code")
	message := root.Get("message")
	explicitError := (errorValue.Type == gjson.String && errorValue.String() != "") || (errorValue.IsObject() && errorValue.Raw != "{}")
	flatError := code.Exists() && code.String() != "" && code.String() != "0" && code.String() != "200" && message.Type == gjson.String && root.Get("request_id").Type == gjson.String
	if !explicitError && !flatError && root.Get("type").String() != "error" {
		return nil
	}
	if errorValue.IsObject() {
		if errorMessage := errorValue.Get("message"); errorMessage.Type == gjson.String {
			message = errorMessage
		}
		if errorCode := errorValue.Get("code"); errorCode.Exists() {
			code = errorCode
		} else if errorType := errorValue.Get("type"); errorType.Type == gjson.String {
			code = errorType
		}
	} else if errorValue.Type == gjson.String {
		message = errorValue
	}
	if message.Type != gjson.String || message.String() == "" {
		return nil
	}
	errorCode := code.String()
	if errorCode == "" || len(errorCode) > 64 || !relayIdentifierPattern.MatchString(errorCode) || relayKeyPattern.MatchString(errorCode) {
		errorCode = "upstream_error"
	}
	errorCode = relayPublicErrorCode(errorCode)
	return types.WithOpenAIError(types.OpenAIError{Message: "Upstream request failed", Type: "upstream_error", Code: errorCode}, http.StatusBadGateway)
}

func RecordRelayDiagnosticStream(c *gin.Context, stream *relaycommon.StreamStatus) {
	if stream == nil {
		return
	}
	outcome := stream.OutcomeSnapshot()
	normal := outcome.EndReason == relaycommon.StreamEndReasonDone || outcome.EndReason == relaycommon.StreamEndReasonEOF || outcome.EndReason == relaycommon.StreamEndReasonHandlerStop
	if normal && !outcome.HasErrors && (!outcome.ExpectsTerminal || outcome.Response == relaycommon.ResponseOutcomeCompleted) {
		return
	}
	if outcome.Cause != nil {
		RecordRelayDiagnosticFailure(c, "stream_"+string(outcome.EndReason), outcome.Cause)
		return
	}
	if outcome.ExpectsTerminal && outcome.Response != relaycommon.ResponseOutcomeCompleted {
		RecordRelayDiagnosticFailure(c, "stream_incomplete", errors.New("upstream ended without a successful terminal event"))
		return
	}
	RecordRelayDiagnosticFailure(c, "stream_"+string(outcome.EndReason), errors.New("stream did not complete successfully"))
}

// ObserveRelayWebSocketHandshake records HTTP handshake identifiers without
// reading handshake bodies or interfering with websocket frames.
func ObserveRelayWebSocketHandshake(c *gin.Context, info *relaycommon.RelayInfo, response *http.Response, err error, started time.Time) {
	s := relayDiagnostics(c)
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a := &RelayAttempt{Attempt: s.attempt, Exchange: len(s.Attempts) + 1, ChannelID: s.channelID, Model: s.model[:min(len(s.model), 256)], StartedAt: started.UnixMilli(), ElapsedMS: time.Since(started).Milliseconds(), MissingID: "no_request_id_in_handshake", CaptureReason: "disabled", secrets: slices.Clone(s.secrets)}
	if info != nil && info.ChannelMeta != nil {
		a.ChannelID, a.Model = info.ChannelId, info.UpstreamModelName[:min(len(info.UpstreamModelName), 256)]
		a.secrets = append(a.secrets, info.ApiKey)
	}
	if s.capture && (s.channelFilter == nil || s.channelFilter[a.ChannelID]) {
		a.CaptureReason = "enabled"
	}
	s.current = a
	if len(s.Attempts) >= diagnosticAttemptLimit {
		s.Omitted++
		a.MissingID = "exchange_limit_exceeded"
		return
	}
	s.Attempts = append(s.Attempts, a)
	if response != nil {
		a.HTTPStatus, a.ContentType = response.StatusCode, relayDiagnosticContentType(response.Header.Get("Content-Type"))
		for _, name := range relayRequestIDHeaders {
			s.addIdentifier(a, "request", "header:"+name, response.Header.Get(name))
		}
		for _, name := range relayTraceIDHeaders {
			s.addIdentifier(a, "trace", "header:"+name, response.Header.Get(name))
		}
	} else {
		a.MissingID = "response_headers_not_received"
	}
	if err != nil {
		s.fail(a, "websocket_handshake", "handshake_error", err.Error())
	}
}

func relayDiagnosticContentType(value string) string {
	if value == "" {
		return ""
	}
	if len(value) > 1024 {
		return "invalid_or_oversized_content_type"
	}
	mediaType, _, err := mime.ParseMediaType(value)
	if err != nil || len(mediaType) > 128 {
		return "invalid_or_oversized_content_type"
	}
	return mediaType
}

// addSecret is called while state is private or its mutex is held. Excessive
// credential material disables raw capture instead of weakening redaction.
func (s *RelayDiagnosticState) addSecret(value string) {
	if value == "" || slices.Contains(s.secrets, value) {
		return
	}
	if len(s.secrets) >= 128 || len(value) > 8192 {
		s.capture = false
		s.Capture = "disabled_credential_limit"
		return
	}
	s.secrets = append(s.secrets, value)
}

// ObserveRelayWebSocketFrame captures protocol correlation independently from
// the HTTP handshake and records bounded raw failing frames only when enabled.
func ObserveRelayWebSocketFrame(c *gin.Context, data []byte) {
	s := relayDiagnostics(c)
	if s == nil || s.disabled || len(data) > diagnosticProbeLimit {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.current
	if a == nil {
		return
	}
	s.observeJSON(a, data, "websocket")
	code := gjson.GetBytes(data, "header.code")
	if code.Exists() && code.Int() != 0 {
		s.fail(a, "websocket_frame", "upstream_error", gjson.GetBytes(data, "header.message").String())
		if a.CaptureReason == "enabled" || s.capture {
			a.failureFragment = slices.Clone(data[:min(len(data), diagnosticBodyLimit)])
		}
	}
}

// Public errors contain only protocol-defined categories. Arbitrary upstream
// codes, parameter names and messages are retained exclusively in root evidence.
func relayPublicErrorCode(value string) string {
	switch value {
	case "invalid_request_error", "authentication_error", "permission_error", "not_found_error", "request_too_large", "rate_limit_error", "api_error", "overloaded_error", "server_error", "model_not_found", "insufficient_quota", "context_length_exceeded", "content_policy_violation",
		"invalid_api_key", "api_key_invalid", "api_key_expired", "api_key_service_blocked", "invalid_authentication", "unauthenticated", "permission_denied", "access_denied", "quota_exceeded", "resource_exhausted", "rate_limit_exceeded", "internal_error", "service_unavailable", "insufficient_user_quota", "pre_consume_token_quota_failed", "invalid_request", "invalid_argument", "sensitive_words_detected", "prompt_blocked", "content_filter", "safety":
		return value
	default:
		return "upstream_error"
	}
}

// RelayUpstreamChannelType retains trusted routing identity even when diagnostic
// capture is off; provider-specific policy must never infer identity from text.
func RelayUpstreamChannelType(ctx context.Context) int {
	s := relayDiagnosticsFromContext(ctx)
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.channelType
}

// PublicRelayErrorCode admits only fixed gateway/protocol categories. Arbitrary
// provider strings are evidence, never ordinary logs, public snapshots or APIs.
func PublicRelayErrorCode(code types.ErrorCode) types.ErrorCode {
	switch code {
	case types.ErrorCodeInvalidRequest, types.ErrorCodeSensitiveWordsDetected, types.ErrorCodeViolationFeeGrokCSAM,
		types.ErrorCodeCountTokenFailed, types.ErrorCodeModelPriceError, types.ErrorCodeInvalidApiType, types.ErrorCodeJsonMarshalFailed, types.ErrorCodeDoRequestFailed, types.ErrorCodeGetChannelFailed, types.ErrorCodeGenRelayInfoFailed,
		types.ErrorCodeChannelNoAvailableKey, types.ErrorCodeChannelParamOverrideInvalid, types.ErrorCodeChannelHeaderOverrideInvalid, types.ErrorCodeChannelModelMappedError, types.ErrorCodeChannelAwsClientError, types.ErrorCodeChannelInvalidKey, types.ErrorCodeChannelResponseTimeExceeded,
		types.ErrorCodeReadRequestBodyFailed, types.ErrorCodeConvertRequestFailed, types.ErrorCodeAccessDenied, types.ErrorCodeBadRequestBody, types.ErrorCodeReadResponseBodyFailed, types.ErrorCodeBadResponseStatusCode, types.ErrorCodeBadResponse, types.ErrorCodeBadResponseBody, types.ErrorCodeEmptyResponse, types.ErrorCodeAwsInvokeError, types.ErrorCodeModelNotFound, types.ErrorCodePromptBlocked, types.ErrorCodeQueryDataError, types.ErrorCodeUpdateDataError, types.ErrorCodeInsufficientUserQuota, types.ErrorCodePreConsumeTokenQuotaFailed:
		return code
	case "http_status", "local_error", "timeout", "transport_error", "context_cancelled", "read_error", "handshake_error", "client_error_status":
		return code
	default:
		return types.ErrorCode(relayPublicErrorCode(string(code)))
	}
}

// PublicRelayError never mutates the internal error used for retry, disabling,
// funding or health decisions. All opaque options survive the relaykit copy.
func PublicRelayError(err *types.NewAPIError) *types.NewAPIError {
	if err == nil {
		return nil
	}
	code := PublicRelayErrorCode(err.GetErrorCode())
	kind := string(PublicRelayErrorCode(types.ErrorCode(err.ToOpenAIError().Type)))
	if code == types.ErrorCodeViolationFeeGrokCSAM {
		kind = string(code)
	}
	return err.WithPublicFields("Upstream request failed", code, kind)
}
