package service

import (
	"math"
	"strconv"
	"strings"

	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// ObserveUpstreamChatUsageRequest records whether the converted request asked
// the upstream for usage. Inspect bytes only when a parameter override may
// have changed the already typed options.
func ObserveUpstreamChatUsageRequest(info *relaycommon.RelayInfo, request any, body []byte) {
	chat, ok := request.(*dto.GeneralOpenAIRequest)
	if !info.IsStream || !ok {
		return
	}
	if len(info.ParamOverride) != 0 {
		info.UpstreamChatUsageRequested = gjson.GetBytes(body, "stream_options.include_usage").Type == gjson.True
		return
	}
	info.UpstreamChatUsageRequested = chat.StreamOptions != nil && chat.StreamOptions.IncludeUsage
}

var openAIChatUsageFields = [...]string{
	"prompt_tokens", "completion_tokens", "total_tokens", "prompt_tokens_details.cached_tokens", "prompt_cache_hit_tokens", "prompt_cache_miss_tokens",
	"prompt_tokens_details.cache_write_tokens", "prompt_tokens_details.cached_creation_tokens",
}

var claudeMessagesUsageFields = [...]string{
	"input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens",
	"cache_creation.ephemeral_5m_input_tokens", "cache_creation.ephemeral_1h_input_tokens",
}

// UpstreamUsageObservation tracks numeric usage facts across upstream
// snapshots. It never retains the payload or changes the usage used for the
// response or settlement.
type UpstreamUsageObservation struct {
	fields           []string
	protocol         string
	semantic         string
	present          uint16
	invalid          uint16
	counts           [len(openAIChatUsageFields)]int
	completeSnapshot bool
	seenUsage        bool
	invalidObject    bool
	upstreamError    bool
	terminalUsage    bool
	terminalOutput   bool
}

func NewOpenAIChatUsageObservation() UpstreamUsageObservation {
	return UpstreamUsageObservation{fields: openAIChatUsageFields[:], protocol: "openai_chat", semantic: "openai"}
}

func NewClaudeMessagesUsageObservation() UpstreamUsageObservation {
	return UpstreamUsageObservation{fields: claudeMessagesUsageFields[:], protocol: "claude_messages", semantic: "anthropic"}
}

const inputAndOutputUsageFields uint16 = 0b11

// ObserveOpenAIStreamFrame inspects the envelope in a single pass, including
// frames sent before the terminal usage snapshot.
func (o *UpstreamUsageObservation) ObserveOpenAIStreamFrame(c *gin.Context, data string) {
	// Most frames carry only content. Escaped keys still need a JSON pass.
	if !strings.Contains(data, `"usage"`) && !strings.Contains(data, `"error"`) &&
		!strings.Contains(data, `"request_id"`) && !strings.Contains(data, `\u`) {
		return
	}
	gjson.Parse(data).ForEach(func(key, value gjson.Result) bool {
		switch key.Str {
		case "request_id":
			if c != nil && !c.GetBool(upstreamBodyRequestIDSeenKey) {
				captureExplicitUpstreamRequestID(c, value)
			}
		case "usage":
			o.Observe(value)
		case "error":
			if value.IsObject() || (value.Type == gjson.String && value.Str != "") {
				o.ObserveStreamError()
			}
		case "type":
			if value.Str == "error" {
				o.ObserveStreamError()
			}
		}
		return true
	})
	if o.invalidObject || o.invalid != 0 || o.upstreamError {
		CaptureRelayAnomalyFrame(c, data)
	}
}

func (o *UpstreamUsageObservation) ObserveStreamError() {
	o.upstreamError = true
}

func (o *UpstreamUsageObservation) ObserveClaudeMessageDelta(usage gjson.Result) {
	// The last message_delta is the cumulative terminal usage frame.
	o.terminalUsage = usage.Type != gjson.Null
	o.terminalOutput = o.Observe(usage)&(1<<1) != 0
}

func (o *UpstreamUsageObservation) Observe(usage gjson.Result) uint16 {
	if usage.Type == gjson.Null {
		return 0
	}
	o.seenUsage = true
	if !usage.IsObject() {
		o.invalidObject = true
		return 0
	}
	var present uint16
	for i, field := range o.fields {
		value := usage.Get(field)
		if value.Type == gjson.Null {
			continue
		}
		count, err := strconv.ParseInt(value.Raw, 10, strconv.IntSize)
		if value.Type != gjson.Number || err != nil || count < 0 {
			o.invalid |= 1 << i
			continue
		}
		o.counts[i] = int(count)
		present |= 1 << i
	}
	o.present |= present
	o.completeSnapshot = o.completeSnapshot || present&inputAndOutputUsageFields == inputAndOutputUsageFields
	if o.semantic == "openai" {
		// Compare fields from one snapshot. Streaming gateways can report
		// independent updates whose interim counts must not be compared.
		if present&inputAndOutputUsageFields == inputAndOutputUsageFields {
			if o.counts[0] > math.MaxInt-o.counts[1] {
				o.invalid |= inputAndOutputUsageFields
			} else if present&(1<<2) != 0 && o.counts[2] != o.counts[0]+o.counts[1] {
				o.invalid |= 1 << 2
			}
		}
		if present&1 != 0 {
			for i := 3; i < 6; i++ {
				if present&(1<<i) != 0 && o.counts[i] > o.counts[0] {
					o.invalid |= 1 << i
				}
			}
		}
	}
	return present
}

// Record reports missing required fields only when the response is complete
// and the endpoint promised usage, or already emitted a usage object.
func (o UpstreamUsageObservation) Record(info *relaycommon.RelayInfo, complete, expectsUsage bool) {
	o.record(info, complete, expectsUsage, false, true)
}

func (o UpstreamUsageObservation) RecordOpenAIStream(info *relaycommon.RelayInfo, complete, expectsUsage, selectedUsage bool) {
	o.record(info, complete, expectsUsage, false, selectedUsage)
}

func (o UpstreamUsageObservation) RecordClaudeStream(info *relaycommon.RelayInfo, complete bool) {
	o.record(info, complete, true, true, true)
}

func (o UpstreamUsageObservation) record(info *relaycommon.RelayInfo, complete, expectsUsage, expectsTerminalUsage, selectedUsage bool) {
	if info == nil {
		return
	}
	if o.semantic == "anthropic" {
		// Claude input, cache reads, cache writes and output are disjoint.
		// Cache writes can also have a TTL breakdown covering the same tokens.
		const cacheWriteBreakdown uint16 = (1 << 4) | (1 << 5)
		if o.counts[4] > math.MaxInt-o.counts[5] {
			o.invalid |= cacheWriteBreakdown
		} else {
			var total int
			for _, count := range [...]int{o.counts[0], o.counts[1], o.counts[2], max(o.counts[3], o.counts[4]+o.counts[5])} {
				if count > math.MaxInt-total {
					o.invalid |= o.present
					break
				}
				total += count
			}
		}
	}
	var code string
	var fields []string
	switch {
	case o.invalidObject:
		code, fields = "invalid_usage_fields", []string{"usage"}
	case o.invalid != 0:
		code, fields = "invalid_usage_fields", o.fieldNames(o.invalid)
	case o.upstreamError:
		code, fields = "upstream_error_event", []string{"error"}
	case complete && expectsUsage && !o.seenUsage:
		code, fields = "usage_missing", []string{"usage"}
	case complete && expectsTerminalUsage && !o.terminalUsage:
		code, fields = "usage_missing", []string{"message_delta.usage"}
	case complete && expectsTerminalUsage && !o.terminalOutput:
		code, fields = "required_usage_fields_missing", []string{"message_delta.usage.output_tokens"}
	case complete && (expectsUsage || o.seenUsage) && o.present&inputAndOutputUsageFields != inputAndOutputUsageFields:
		code, fields = "required_usage_fields_missing", o.fieldNames(inputAndOutputUsageFields&^o.present)
	case complete && o.completeSnapshot && !selectedUsage:
		// The provider returned usable usage outside our settlement selection.
		// Attribute the fallback to Lanmaas without changing settlement here.
		info.LocalUsageDiagnostic = "usage_not_selected"
	case o.present&inputAndOutputUsageFields == inputAndOutputUsageFields:
		info.ReportedUsageSemantic = o.semantic
	}
	if code != "" {
		info.UpstreamUsageIssue = &relaycommon.UpstreamUsageIssue{Protocol: o.protocol, Code: code, Fields: fields}
	}
}

func (o UpstreamUsageObservation) fieldNames(mask uint16) []string {
	var fields []string
	for i, field := range o.fields {
		if mask&(1<<i) != 0 {
			fields = append(fields, field)
		}
	}
	return fields
}
