package service

import (
	"bytes"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/gin-gonic/gin"
)

type relayAnomalyMessage struct {
	Method            string              `json:"method,omitempty"`
	Path              string              `json:"path,omitempty"`
	StatusCode        int                 `json:"status_code,omitempty"`
	Headers           map[string][]string `json:"headers"`
	Body              *string             `json:"body"`
	BodyComplete      bool                `json:"body_complete"`
	BodyTruncated     bool                `json:"body_truncated"`
	BodyRedacted      bool                `json:"body_redacted,omitempty"`
	BodyOmittedReason string              `json:"body_omitted_reason,omitempty"`
}

type relayAnomalyPayload struct {
	ClientRequest        *relayAnomalyMessage `json:"client_request"`
	UpstreamRequest      *relayAnomalyMessage `json:"upstream_request"`
	UpstreamResponse     *relayAnomalyMessage `json:"upstream_response"`
	UpstreamAnomalyFrame *relayAnomalyMessage `json:"upstream_anomaly_frame,omitempty"`
	ClientResponse       *relayAnomalyMessage `json:"client_response"`
	ClientResponseReason string               `json:"client_response_unavailable_reason,omitempty"`
}

func newRelayAnomalyPayload(c *gin.Context, state *relayAnomalyState, includeClientResponse bool) relayAnomalyPayload {
	var credentials []string
	for _, request := range [...]*http.Request{c.Request, state.upstreamRequest} {
		if request == nil {
			continue
		}
		credentials = relayEvidenceCredentials(credentials, request.Header)
		if request.URL != nil {
			for key, values := range request.URL.Query() {
				if relayCredentialName(key) {
					credentials = addRelayEvidenceCredentials(credentials, values)
				}
			}
			if request.URL.User != nil {
				if password, ok := request.URL.User.Password(); ok {
					credentials = addRelayEvidenceCredentials(credentials, []string{password})
				}
			}
		}
	}
	if state.upstreamResponse != nil {
		credentials = relayEvidenceCredentials(credentials, state.upstreamResponse.Header)
	}
	credentials = relayEvidenceCredentials(credentials, state.writer.Header())
	slices.SortFunc(credentials, func(a, b string) int { return len(b) - len(a) })
	if slices.Contains(credentials, state.row.UpstreamRequestID) {
		state.row.UpstreamRequestID = ""
		state.row.UpstreamRequestIDSource = ""
	}
	state.row.UpstreamRequestIDs = slices.DeleteFunc(state.row.UpstreamRequestIDs, func(reference model.RelayAnomalyRequestID) bool {
		return slices.Contains(credentials, reference.ID)
	})

	var payload relayAnomalyPayload
	if request := c.Request; request != nil {
		var reader func() (io.ReadCloser, error)
		if stored, _ := c.Get(common.KeyBodyStorage); stored != nil {
			if body, ok := stored.(common.BodyStorage); ok {
				reader = body.NewReader
			}
		}
		payload.ClientRequest = relayEvidenceRequest(request, reader, credentials)
	}
	if request := state.upstreamRequest; request != nil {
		open := request.GetBody
		if state.outboundBody != nil {
			open = func() (io.ReadCloser, error) { return io.NopCloser(state.outboundBody), nil }
		}
		payload.UpstreamRequest = relayEvidenceRequest(request, open, credentials)
	}
	if response := state.upstreamResponse; response != nil {
		message := &relayAnomalyMessage{Headers: relayEvidenceHeaders(response.Header, credentials), StatusCode: response.StatusCode}
		payload.UpstreamResponse = message
		switch {
		case relayEvidenceBinary(response.Header):
			message.BodyOmittedReason = "binary_or_multipart"
		case response.Body == nil || response.Body == http.NoBody:
			message.setBody(nil, true, false, response.Header, credentials)
		case state.responseBuffer != nil:
			data, seen, eof := state.responseBuffer.snapshot()
			complete := eof || (response.ContentLength > 0 && seen >= response.ContentLength)
			if !complete && seen == 0 {
				message.BodyOmittedReason = "no_body_bytes_received"
			} else {
				message.setBody(data, complete, seen > int64(len(data)), response.Header, credentials)
			}
		default:
			message.BodyOmittedReason = "response_body_unavailable"
		}
	}
	if frame := state.anomalyFrame.Load(); frame != nil {
		message := &relayAnomalyMessage{}
		message.setBody([]byte(frame.data), true, frame.truncated, nil, credentials)
		payload.UpstreamAnomalyFrame = message
	}
	if includeClientResponse {
		headers := state.writer.Header()
		message := &relayAnomalyMessage{Headers: relayEvidenceHeaders(headers, credentials), StatusCode: state.writer.Status()}
		payload.ClientResponse = message
		if relayEvidenceBinary(headers) {
			message.BodyOmittedReason = "binary_or_multipart"
		} else {
			data, seen, _ := state.writer.buffer.snapshot()
			message.setBody(data, state.row.StreamEndReason != "client_gone", seen > int64(len(data)), headers, credentials)
		}
	} else if state.writer.Written() {
		payload.ClientResponseReason = "response_cannot_be_attributed_to_attempt"
	} else {
		payload.ClientResponseReason = "no_response_written"
	}
	return payload
}

func relayEvidenceRequest(request *http.Request, open func() (io.ReadCloser, error), credentials []string) *relayAnomalyMessage {
	message := &relayAnomalyMessage{Method: request.Method, Headers: relayEvidenceHeaders(request.Header, credentials)}
	if request.URL != nil {
		message.Path = scrubRelayEvidenceText(request.URL.EscapedPath(), credentials)
	}
	switch {
	case relayEvidenceBinary(request.Header):
		message.BodyOmittedReason = "binary_or_multipart"
	case request.Body == nil || request.Body == http.NoBody:
		message.setBody(nil, true, false, request.Header, credentials)
	case open == nil:
		message.BodyOmittedReason = "request_body_not_replayable"
	default:
		reader, err := open()
		if err != nil {
			message.BodyOmittedReason = "request_body_unavailable"
			break
		}
		defer reader.Close()
		data, err := io.ReadAll(io.LimitReader(reader, relayEvidenceLimit+1))
		truncated := len(data) > relayEvidenceLimit
		message.setBody(data[:min(len(data), relayEvidenceLimit)], err == nil, truncated, request.Header, credentials)
	}
	return message
}

func relayEvidenceHeaders(headers http.Header, credentials []string) map[string][]string {
	const maxHeaderCount, maxHeaderValues, maxHeaderLength = 48, 4, 256
	result := make(map[string][]string, min(len(headers), maxHeaderCount))
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names[:min(len(names), maxHeaderCount)] {
		safeName := scrubRelayEvidenceText(name, credentials)
		safeName = strings.ToValidUTF8(safeName[:min(len(safeName), maxHeaderLength)], "�")
		switch http.CanonicalHeaderKey(name) {
		case "Accept", "Accept-Encoding", "Anthropic-Version", "Apim-Request-Id", "Cache-Control", "Content-Encoding",
			"Content-Length", "Content-Type", "Date", "Request-Id", "Retry-After", "Transfer-Encoding", "User-Agent",
			"X-Amzn-Requestid", "X-Request-Id", common.RequestIdKey:
			values := headers[name]
			for _, value := range values[:min(len(values), maxHeaderValues)] {
				value = scrubRelayEvidenceText(value, credentials)
				result[safeName] = append(result[safeName], strings.ToValidUTF8(value[:min(len(value), maxHeaderLength)], "�"))
			}
		default:
			result[safeName] = []string{relayEvidenceRedacted}
		}
	}
	return result
}

const relayEvidenceRedacted = "[REDACTED]"

var relayCredentialKeyNormalizer = strings.NewReplacer("-", "", "_", "", " ", "")
var relayCredentialText = regexp.MustCompile(`(?i)(\b(?:bearer|basic)[ \t]+)[^\s",;]+|(\b(?:api[-_ ]?key|access[-_ ]?token|refresh[-_ ]?token|session[-_ ]?token|password|client[-_ ]?secret|private[-_ ]?key|authorization|cookie)\s*[=:]\s*)[^\s,";&]+`)
var relayCredentialHeaderLine = regexp.MustCompile(`(?im)(^\s*(?:authorization|proxy-authorization|cookie|set-cookie)\s*:) [^\r\n]+`)
var relayJSONKey = regexp.MustCompile(`("(?:[^"\\]|\\.)*")\s*:`)

func relayCredentialName(name string) bool {
	name = relayCredentialKeyNormalizer.Replace(strings.ToLower(name))
	switch name {
	case "auth", "authorization", "proxyauthorization", "cookie", "setcookie", "key", "token", "password", "passcode",
		"jwt", "secret", "credential", "credentials", "signature", "sign", "session", "sessionid", "sessionkey",
		"xamzsecuritytoken", "idtoken", "refreshtoken", "sessiontoken", "accesstoken", "clientsecret", "privatekey",
		"secretkey", "accesskey", "authtoken":
		return true
	}
	return strings.Contains(name, "apikey") || strings.HasSuffix(name, "authorization") ||
		strings.HasSuffix(name, "password") || strings.HasSuffix(name, "secret") ||
		strings.HasSuffix(name, "accesstoken") || strings.HasSuffix(name, "authtoken")
}

func relayEvidenceCredentials(credentials []string, headers http.Header) []string {
	for name, values := range headers {
		if !relayCredentialName(name) {
			continue
		}
		for _, value := range values {
			valuesToScrub := []string{value}
			if scheme, after, found := strings.Cut(value, " "); found && (strings.EqualFold(scheme, "Bearer") || strings.EqualFold(scheme, "Basic")) {
				valuesToScrub = append(valuesToScrub, after)
			}
			if strings.EqualFold(name, "Cookie") || strings.EqualFold(name, "Set-Cookie") {
				for pair := range strings.SplitSeq(value, ";") {
					if _, after, found := strings.Cut(pair, "="); found {
						valuesToScrub = append(valuesToScrub, after)
					}
				}
			}
			credentials = addRelayEvidenceCredentials(credentials, valuesToScrub)
		}
	}
	return credentials
}

func addRelayEvidenceCredentials(credentials []string, values []string) []string {
	for _, credential := range values {
		credential = strings.Trim(strings.TrimSpace(credential), `"`)
		if len(credential) >= 4 && len(credential) <= 4096 && len(credentials) < 32 && !slices.Contains(credentials, credential) {
			credentials = append(credentials, credential)
		}
	}
	return credentials
}

func scrubRelayEvidenceText(value string, credentials []string) string {
	for _, credential := range credentials {
		value = strings.ReplaceAll(value, credential, relayEvidenceRedacted)
	}
	value = relayCredentialText.ReplaceAllString(value, "${1}${2}"+relayEvidenceRedacted)
	value = relayCredentialHeaderLine.ReplaceAllString(value, "${1} "+relayEvidenceRedacted)
	return common.MaskSensitiveInfo(value)
}

func (message *relayAnomalyMessage) setBody(data []byte, complete, truncated bool, headers http.Header, credentials []string) {
	message.BodyComplete = complete && !truncated
	message.BodyTruncated = truncated
	// A byte-bound prefix can end halfway through UTF-8. Drop only the
	// incomplete tail in that case, and omit non-text otherwise.
	if truncated && !utf8.Valid(data) {
		for n := 1; n < utf8.UTFMax && n < len(data); n++ {
			if utf8.Valid(data[:len(data)-n]) {
				data = data[:len(data)-n]
				break
			}
		}
	}
	if !utf8.Valid(data) || bytes.ContainsRune(data, 0) {
		message.BodyOmittedReason = "non_text_body"
		return
	}
	body := string(data)
	if truncated || !complete {
		// A bounded prefix can contain only part of a credential at its cut.
		// Redact any trailing exact prefix of an observed credential.
		for _, secret := range credentials {
			for size := min(len(secret)-1, len(body)); size >= 4; size-- {
				if strings.HasSuffix(body, secret[:size]) {
					body = body[:len(body)-size] + relayEvidenceRedacted
					break
				}
			}
		}
	}
	var sanitized string
	if strings.HasPrefix(strings.ToLower(headers.Get("Content-Type")), "text/event-stream") {
		var result strings.Builder
		for line := range strings.SplitAfterSeq(body, "\n") {
			if !strings.HasSuffix(line, "\n") && (truncated || !complete) {
				result.WriteString("[PARTIAL SSE LINE OMITTED]")
				break
			}
			if data, ok := strings.CutPrefix(line, "data:"); ok {
				original := strings.TrimSpace(data)
				value, _ := sanitizeRelayEvidenceJSON(original, credentials, 0)
				if value == original {
					result.WriteString(line)
				} else {
					result.WriteString("data: ")
					result.WriteString(value)
					if strings.HasSuffix(line, "\n") {
						result.WriteByte('\n')
					}
				}
			} else {
				result.WriteString(scrubRelayEvidenceText(line, credentials))
			}
		}
		sanitized = result.String()
	} else {
		sanitized, _ = sanitizeRelayEvidenceJSON(body, credentials, 0)
	}
	message.BodyRedacted = sanitized != string(data)
	if len(sanitized) > relayEvidenceLimit {
		end := relayEvidenceLimit
		for end > 0 && !utf8.RuneStart(sanitized[end]) {
			end--
		}
		sanitized = sanitized[:end]
		message.BodyComplete = false
		message.BodyTruncated = true
	}
	message.Body = &sanitized
}

// Unchanged JSON is retained verbatim. Field-aware filtering only regenerates
// the object that contained a redaction, including nested tool arguments.
func sanitizeRelayEvidenceJSON(body string, credentials []string, depth int) (string, bool) {
	if depth > 64 {
		return `"[REDACTED]"`, true
	}
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return body, false
	}
	switch trimmed[0] {
	case '{':
		var object map[string]common.RawMessage
		if err := common.UnmarshalJsonStr(trimmed, &object); err == nil {
			// A previous occurrence of a duplicate key may contain secrets
			// even if the last value that the JSON decoder kept was safe.
			changed := relayHasCredentialJSONKey(body) || scrubRelayEvidenceText(body, credentials) != body
			for name, data := range object {
				value := string(data)
				if relayCredentialName(name) {
					value = `"[REDACTED]"`
				} else {
					value, _ = sanitizeRelayEvidenceJSON(value, credentials, depth+1)
				}
				safeName := scrubRelayEvidenceText(name, credentials)
				if safeName != name {
					delete(object, name)
					object[safeName] = common.RawMessage(value)
					changed = true
				} else if value != string(data) {
					changed = true
					object[name] = common.RawMessage(value)
				}
			}
			if changed {
				updated, _ := common.Marshal(object)
				return string(updated), true
			}
			return body, true
		}
	case '[':
		var array []common.RawMessage
		if err := common.UnmarshalJsonStr(trimmed, &array); err == nil {
			changed := false
			for i := range array {
				value, _ := sanitizeRelayEvidenceJSON(string(array[i]), credentials, depth+1)
				if value != string(array[i]) {
					changed = true
					array[i] = common.RawMessage(value)
				}
			}
			if changed {
				updated, _ := common.Marshal(array)
				return string(updated), true
			}
			return body, true
		}
	case '"':
		var value string
		if err := common.UnmarshalJsonStr(trimmed, &value); err == nil {
			var sanitized string
			embedded := strings.TrimSpace(value)
			if strings.HasPrefix(embedded, "{") || strings.HasPrefix(embedded, "[") {
				sanitized, _ = sanitizeRelayEvidenceJSON(value, credentials, depth+1)
			} else {
				sanitized = scrubRelayEvidenceText(value, credentials)
			}
			if sanitized != value {
				updated, _ := common.Marshal(sanitized)
				return string(updated), true
			}
			return body, true
		}
	}
	if (trimmed[0] == '{' || trimmed[0] == '[') && relayHasCredentialJSONKey(trimmed) {
		return "[MALFORMED JSON WITH CREDENTIAL FIELDS OMITTED]", false
	}
	return scrubRelayEvidenceText(body, credentials), false
}

func relayHasCredentialJSONKey(data string) bool {
	for _, match := range relayJSONKey.FindAllStringSubmatch(data, -1) {
		var key string
		if common.UnmarshalJsonStr(match[1], &key) == nil && relayCredentialName(key) {
			return true
		}
	}
	return false
}
