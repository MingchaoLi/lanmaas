package service

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const relayAnomalyCaptureKey = model.RelayAnomalyLogObserverKey
const relayAnomalyAccessTimingKey = "relay_anomaly_access_timing"
const relayEvidenceLimit = 32 << 10

type relayEvidenceBuffer struct {
	mu     sync.Mutex
	bytes  []byte
	seen   int64
	eof    bool
	sealed atomic.Bool
}

func (b *relayEvidenceBuffer) collect(data []byte) {
	if b.sealed.Load() {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seen += int64(len(data))
	b.bytes = append(b.bytes, data[:min(len(data), relayEvidenceLimit-len(b.bytes))]...)
	if b.seen > relayEvidenceLimit {
		b.sealed.Store(true)
	}
}

func (b *relayEvidenceBuffer) collectString(data string) {
	if b.sealed.Load() {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seen += int64(len(data))
	b.bytes = append(b.bytes, data[:min(len(data), relayEvidenceLimit-len(b.bytes))]...)
	if b.seen > relayEvidenceLimit {
		b.sealed.Store(true)
	}
}

func (b *relayEvidenceBuffer) snapshot() (data []byte, seen int64, eof bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// No future read appends within this slice's recorded length.
	return b.bytes, b.seen, b.eof
}

type relayEvidenceWriter struct {
	gin.ResponseWriter
	buffer *relayEvidenceBuffer
}

func (w *relayEvidenceWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *relayEvidenceWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseWriter.Write(data)
	if n > 0 {
		w.buffer.collect(data[:n])
	}
	return n, err
}

func (w *relayEvidenceWriter) WriteString(data string) (int, error) {
	n, err := w.ResponseWriter.WriteString(data)
	if n > 0 {
		w.buffer.collectString(data[:n])
	}
	return n, err
}

type relayEvidenceReader struct {
	io.ReadCloser
	buffer *relayEvidenceBuffer
}

func (r *relayEvidenceReader) Read(data []byte) (int, error) {
	n, err := r.ReadCloser.Read(data)
	if n > 0 {
		r.buffer.collect(data[:n])
	}
	if err == io.EOF {
		r.buffer.mu.Lock()
		r.buffer.eof = true
		r.buffer.mu.Unlock()
	}
	return n, err
}

type relayAnomalyState struct {
	writer           *relayEvidenceWriter
	attempt          int
	previousWrote    bool
	upstreamRequest  *http.Request
	outboundBody     io.ReadCloser
	upstreamResponse *http.Response
	responseBuffer   *relayEvidenceBuffer
	anomalyFrame     atomic.Pointer[relayAnomalyFrame]
	row              *model.RelayAnomaly
	log              *model.Log
	pending          []*model.RelayAnomaly
	waitForAccessLog bool
}

type relayAnomalyFrame struct {
	data      string
	truncated bool
}

// CaptureRelayAnomalyFrame preserves the specific offending frame even when
// the response exceeds the bounded body preview.
func CaptureRelayAnomalyFrame(c *gin.Context, data string) {
	state := relayAnomalyCapture(c)
	if state == nil || data == "" || state.anomalyFrame.Load() != nil {
		return
	}
	state.anomalyFrame.CompareAndSwap(nil, &relayAnomalyFrame{
		data: strings.Clone(data[:min(len(data), relayEvidenceLimit)]), truncated: len(data) > relayEvidenceLimit,
	})
}

func relayAnomalyCapture(c *gin.Context) *relayAnomalyState {
	if c == nil {
		return nil
	}
	value, _ := c.Get(relayAnomalyCaptureKey)
	state, _ := value.(*relayAnomalyState)
	return state
}

// EnableRelayAnomalyAccessTiming registers that this router runs the Gin
// access logger. Controllers invoked without it still persist their evidence.
func EnableRelayAnomalyAccessTiming(c *gin.Context) {
	c.Set(relayAnomalyAccessTimingKey, true)
}

// FinishRelayAnomalyAccessLog uses the very same endpoints and monotonic
// elapsed time as the Gin access log. No DB operations run here.
func FinishRelayAnomalyAccessLog(param gin.LogFormatterParams) {
	state, _ := param.Keys[relayAnomalyCaptureKey].(*relayAnomalyState)
	if state == nil || len(state.pending) == 0 {
		return
	}
	start := param.TimeStamp.Add(-param.Latency).UnixMilli()
	end := param.TimeStamp.UnixMilli()
	elapsed := param.Latency.Milliseconds()
	status := param.StatusCode
	for _, row := range state.pending {
		if row.Metrics == nil {
			row.Metrics = &model.RelayAnomalyMetrics{}
		}
		row.Metrics.HTTPStartedAtMS = &start
		row.Metrics.HTTPFinishedAtMS = &end
		row.Metrics.HTTPDurationMS = &elapsed
		row.Metrics.HTTPStatusCode = &status
	}
	state.enqueuePending()
}

// FlushRelayAnomaliesWithoutAccessTiming preserves staged evidence if the
// access formatter is bypassed (for example when a panic unwinds to recovery).
func FlushRelayAnomaliesWithoutAccessTiming(c *gin.Context) {
	if state := relayAnomalyCapture(c); state != nil {
		state.enqueuePending()
	}
}

// ObserveRelayAnomalyLog retains only the existing log of the current attempt.
func (state *relayAnomalyState) ObserveRelayAnomalyLog(log *model.Log) {
	state.log = log
}

// BeginRelayAnomalyCapture is deferred before the relay's response formatter,
// so the final actual status and error response are available to the recorder.
func BeginRelayAnomalyCapture(c *gin.Context) func() {
	if model.LOG_DB == nil || common.UsingLogDatabase(common.DatabaseTypeClickHouse) ||
		!common.GetEnvOrDefaultBool("RELAY_ANOMALY_CAPTURE_ENABLED", true) {
		return func() {}
	}
	writer := &relayEvidenceWriter{ResponseWriter: c.Writer, buffer: &relayEvidenceBuffer{}}
	state := &relayAnomalyState{writer: writer, waitForAccessLog: c.GetBool(relayAnomalyAccessTimingKey)}
	c.Set(relayAnomalyCaptureKey, state)
	c.Writer = writer
	return func() {
		defer func() { c.Writer = writer.ResponseWriter }()
		defer state.closeOutboundBody()
		if state.row != nil {
			if writer.Written() {
				state.row.ClientStatusCode = writer.Status()
			}
			state.stage(c, writer.Written() && !state.previousWrote)
		}
		state.log = nil
		if !state.waitForAccessLog {
			state.enqueuePending()
		}
	}
}

// AdvanceRelayAnomalyAttempt finishes an earlier failed attempt before its
// provider identity and transport evidence are replaced by the next attempt.
func AdvanceRelayAnomalyAttempt(c *gin.Context) {
	state := relayAnomalyCapture(c)
	if state == nil {
		return
	}
	state.attempt++
	if state.row != nil {
		state.stage(c, false)
	}
	state.log = nil
	state.closeOutboundBody()
	state.previousWrote = state.writer.Written()
	state.row = nil
	state.upstreamRequest = nil
	state.upstreamResponse = nil
	state.responseBuffer = nil
	state.anomalyFrame.Store(nil)
}

func CaptureRelayUpstreamRequest(c *gin.Context, request *http.Request) {
	state := relayAnomalyCapture(c)
	if state == nil || request == nil {
		return
	}
	state.closeOutboundBody()
	state.upstreamRequest = request
	if request.GetBody != nil && request.Body != http.NoBody && !relayEvidenceBinary(request.Header) {
		// Conversion owns and can close its body storage before the
		// controller classifies the relay result. Retain a separate cursor;
		// normal requests never read or copy from it.
		state.outboundBody, _ = request.GetBody()
	}
}

func (state *relayAnomalyState) closeOutboundBody() {
	if state.outboundBody != nil {
		_ = state.outboundBody.Close()
		state.outboundBody = nil
	}
}

func CaptureRelayUpstreamResponse(c *gin.Context, response *http.Response) {
	state := relayAnomalyCapture(c)
	if state == nil || response == nil || state.upstreamResponse == response {
		return
	}
	state.upstreamResponse = response
	state.responseBuffer = nil
	if response.Body != nil && response.Body != http.NoBody && !relayEvidenceBinary(response.Header) {
		state.responseBuffer = &relayEvidenceBuffer{}
		response.Body = &relayEvidenceReader{ReadCloser: response.Body, buffer: state.responseBuffer}
	}
}

func recordRelayFailedAnomaly(c *gin.Context, channelID int, err *types.NewAPIError, info *relaycommon.RelayInfo, hasUpstreamTrace bool) {
	state := relayAnomalyCapture(c)
	if state == nil || (state.upstreamRequest == nil && state.upstreamResponse == nil &&
		!hasUpstreamTrace && (info == nil || info.UpstreamUsageIssue == nil)) {
		return
	}
	kind := "upstream_error"
	if info != nil && info.StreamStatus.OutcomeSnapshot().EndReason != relaycommon.StreamEndReasonNone &&
		(state.upstreamResponse == nil || state.upstreamResponse.StatusCode < 400) {
		kind = "stream"
	}
	state.record(c, channelID, info, kind, relayErrorLogCode(err), err.StatusCode)
}

// RecordRelaySuccessfulAnomaly covers protocol/usage and stream errors that
// happen after the HTTP stream has already started with a success status.
func RecordRelaySuccessfulAnomaly(c *gin.Context, info *relaycommon.RelayInfo) {
	state := relayAnomalyCapture(c)
	if state == nil || info == nil {
		return
	}
	outcome := info.StreamStatus.OutcomeSnapshot()
	switch {
	case info.UpstreamUsageIssue != nil:
	case outcome.HasErrors:
	case outcome.Response == relaycommon.ResponseOutcomeFailed, outcome.Response == relaycommon.ResponseOutcomeIncomplete,
		outcome.Response == relaycommon.ResponseOutcomeCancelled:
	case outcome.EndReason == relaycommon.StreamEndReasonEOF && outcome.ExpectsTerminal && outcome.Response == relaycommon.ResponseOutcomeUnknown:
	case outcome.EndReason == relaycommon.StreamEndReasonTimeout, outcome.EndReason == relaycommon.StreamEndReasonClientGone,
		outcome.EndReason == relaycommon.StreamEndReasonScannerErr, outcome.EndReason == relaycommon.StreamEndReasonPanic,
		outcome.EndReason == relaycommon.StreamEndReasonPingFail:
	default:
		return
	}
	channelID := c.GetInt("channel_id")
	if info.ChannelMeta != nil {
		channelID = info.ChannelId
	}
	state.record(c, channelID, info, "stream", "", outcome.ErrorStatus)
}

func (state *relayAnomalyState) record(c *gin.Context, channelID int, info *relaycommon.RelayInfo, kind, code string, status int) {
	requestID := c.GetString(common.RequestIdKey)
	if requestID == "" {
		return
	}
	row := &model.RelayAnomaly{
		CreatedAt: common.GetTimestamp(), RequestID: requestID, Attempt: max(1, state.attempt),
		UpstreamRequestID: c.GetString(common.UpstreamRequestIdKey), UpstreamRequestIDSource: UpstreamRequestIDSource(c),
		ChannelID: channelID, ModelName: c.GetString("original_model"), Username: c.GetString("username"),
		Group: c.GetString("group"), TokenName: c.GetString("token_name"),
		Kind: kind, ErrorCode: code, StatusCode: status,
	}
	if state.upstreamResponse != nil {
		row.UpstreamStatusCode = state.upstreamResponse.StatusCode
		if row.StatusCode == 0 {
			row.StatusCode = row.UpstreamStatusCode
		}
	}
	stored, _ := c.Get(upstreamRequestIDAlternatesKey)
	if alternates, ok := stored.([]upstreamRequestIDReference); ok {
		for _, alternate := range alternates {
			row.UpstreamRequestIDs = append(row.UpstreamRequestIDs, model.RelayAnomalyRequestID(alternate))
		}
	}
	if info != nil {
		row.IsStream = info.IsStream
		row.StreamEndReason = string(info.StreamStatus.OutcomeSnapshot().EndReason)
		if row.ModelName == "" {
			row.ModelName = info.OriginModelName
		}
		if info.UsingGroup != "" {
			row.Group = info.UsingGroup
		}
		if issue := info.UpstreamUsageIssue; issue != nil {
			row.Kind = "usage"
			row.UsageProtocol, row.UsageIssueCode = issue.Protocol, issue.Code
			row.UsageFields = append([]string{}, issue.Fields...)
		}
	}
	state.row = row
}

type relayAnomalyWrite struct {
	row  *model.RelayAnomaly
	done chan struct{}
}

var relayAnomalyWrites = make(chan relayAnomalyWrite, 64)
var startRelayAnomalyWriter = sync.OnceFunc(func() {
	go func() {
		for work := range relayAnomalyWrites {
			if work.done != nil {
				close(work.done)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
			err := model.SaveRelayAnomaly(ctx, work.row)
			cancel()
			if err != nil {
				logger.LogWarn(context.Background(), "could not store relay anomaly for request %s attempt %d", work.row.RequestID, work.row.Attempt)
			}
		}
	}()
})

// FlushRelayAnomalyWrites waits for writes already queued when calls have drained.
func FlushRelayAnomalyWrites(ctx context.Context) error {
	startRelayAnomalyWriter()
	done := make(chan struct{})
	select {
	case relayAnomalyWrites <- relayAnomalyWrite{done: done}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (state *relayAnomalyState) stage(c *gin.Context, includeClientResponse bool) {
	// A retry replaces its predecessor's evidence. Snapshot it now, but
	// hold the bounded rows until the HTTP handler has finished.
	if len(state.pending) >= cap(relayAnomalyWrites) || len(relayAnomalyWrites) == cap(relayAnomalyWrites) {
		logger.LogWarn(c, "relay anomaly queue full for request %s", state.row.RequestID)
		return
	}
	row := state.row
	payload := newRelayAnomalyPayload(c, state, includeClientResponse)
	row.Payload, _ = common.Marshal(payload)
	if log := state.log; log != nil && log.RequestId == row.RequestID && log.ChannelId == row.ChannelID {
		row.Metrics = relayAnomalyMetricsFromLog(log)
	}
	state.pending = append(state.pending, row)
}

func relayAnomalyMetricsFromLog(log *model.Log) *model.RelayAnomalyMetrics {
	useTime := log.UseTime
	metrics := &model.RelayAnomalyMetrics{UseTimeSeconds: &useTime}
	if frt := gjson.Get(log.Other, "frt"); frt.Type == gjson.Number && frt.Int() >= 0 {
		value := frt.Int()
		metrics.FirstResponseMS = &value
	}
	if log.Type != model.LogTypeConsume {
		return metrics
	}
	prompt, completion, quota := log.PromptTokens, log.CompletionTokens, log.Quota
	metrics.PromptTokens = &prompt
	metrics.CompletionTokens = &completion
	metrics.Quota = &quota
	if cache := gjson.Get(log.Other, "cache_tokens"); cache.Type == gjson.Number {
		value := cache.Int()
		metrics.CacheReadTokens = &value
	}
	if cache := gjson.Get(log.Other, "cache_write_tokens"); cache.Type == gjson.Number {
		value := cache.Int()
		metrics.CacheWriteTokens = &value
	}
	estimated := gjson.Get(log.Other, "usage_estimated")
	if estimated.Type == gjson.True || estimated.Type == gjson.False {
		value := estimated.Bool()
		metrics.UsageEstimated = &value
	} else if gjson.Get(log.Other, "admin_info.local_count_tokens").Type == gjson.True {
		value := true
		metrics.UsageEstimated = &value
	}
	return metrics
}

func (state *relayAnomalyState) enqueuePending() {
	if len(state.pending) == 0 {
		return
	}
	startRelayAnomalyWriter()
	for _, row := range state.pending {
		select {
		case relayAnomalyWrites <- relayAnomalyWrite{row: row}:
		default:
			logger.LogWarn(context.Background(), "relay anomaly queue full for request %s", row.RequestID)
		}
	}
	state.pending = nil
}

func relayEvidenceBinary(headers http.Header) bool {
	contentType := strings.ToLower(headers.Get("Content-Type"))
	return strings.HasPrefix(contentType, "multipart/") || strings.HasPrefix(contentType, "image/") ||
		strings.HasPrefix(contentType, "audio/") || strings.HasPrefix(contentType, "video/") ||
		strings.HasPrefix(contentType, "application/octet-stream")
}
