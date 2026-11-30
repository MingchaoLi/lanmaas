package service

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

func CloseResponseBodyGracefully(httpResponse *http.Response) {
	if httpResponse == nil || httpResponse.Body == nil {
		return
	}
	err := httpResponse.Body.Close()
	if err != nil {
		common.SysError(common.LogText("failed to close response body: %s", err.Error()))
	}
}

const (
	upstreamRequestIDSourceKey     = "upstream_request_id_source"
	upstreamRequestIDAlternatesKey = "upstream_request_id_alternates"
	upstreamBodyRequestIDSeenKey   = "upstream_body_request_id_seen"
	upstreamRequestIDBodySource    = "response.request_id"
)

type upstreamRequestIDReference struct {
	ID     string `json:"id"`
	Source string `json:"source"`
}

// ResetUpstreamRequestID clears the previous attempt's ID, including when the
// next attempt fails before receiving response headers.
func ResetUpstreamRequestID(c *gin.Context) {
	if c != nil && c.GetString(common.UpstreamRequestIdKey) != "" {
		c.Set(common.UpstreamRequestIdKey, "")
		c.Set(upstreamRequestIDSourceKey, "")
		c.Set(upstreamRequestIDAlternatesKey, nil)
		c.Set(upstreamBodyRequestIDSeenKey, false)
	}
}

func UpstreamRequestIDSource(c *gin.Context) string {
	if c == nil {
		return ""
	}
	return c.GetString(upstreamRequestIDSourceKey)
}

func upstreamRequestIDPriority(source string) int {
	switch source {
	case "aws.bedrock.request_id":
		return 4
	case "Apim-Request-Id", "X-Amzn-Requestid":
		return 3
	case upstreamRequestIDBodySource:
		return 2
	case "Request-Id", "X-Request-Id":
		return 1
	default:
		return 0
	}
}

func rememberUpstreamRequestID(c *gin.Context, id, source string) bool {
	id = strings.TrimSpace(id)
	// IDs are stored in the log's varchar(128) column. Skip invalid values
	// so an upstream header cannot prevent that log from being persisted.
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := range len(id) {
		if id[i] < '!' || id[i] > '~' || id[i] == ',' {
			return false
		}
	}
	previousID := c.GetString(common.UpstreamRequestIdKey)
	previousSource := UpstreamRequestIDSource(c)
	prefer := upstreamRequestIDPriority(source) > upstreamRequestIDPriority(previousSource)
	if previousID == id {
		if prefer {
			c.Set(upstreamRequestIDSourceKey, source)
		}
		return true
	}
	if previousID == "" {
		c.Set(common.UpstreamRequestIdKey, strings.Clone(id))
		c.Set(upstreamRequestIDSourceKey, source)
		return true
	}

	stored, _ := c.Get(upstreamRequestIDAlternatesKey)
	alternates, _ := stored.([]upstreamRequestIDReference)
	if prefer {
		alternates = slices.DeleteFunc(alternates, func(entry upstreamRequestIDReference) bool { return entry.ID == id })
		c.Set(common.UpstreamRequestIdKey, strings.Clone(id))
		c.Set(upstreamRequestIDSourceKey, source)
		id, source = previousID, previousSource
	}
	for i := range alternates {
		if alternates[i].ID == id {
			if upstreamRequestIDPriority(source) > upstreamRequestIDPriority(alternates[i].Source) {
				alternates[i].Source = source
			}
			return true
		}
	}
	c.Set(upstreamRequestIDAlternatesKey, append(alternates, upstreamRequestIDReference{ID: strings.Clone(id), Source: source}))
	return true
}

// CaptureUpstreamSDKRequestID records an ID reported by a provider's SDK.
func CaptureUpstreamSDKRequestID(c *gin.Context, id, source string) {
	if c != nil {
		rememberUpstreamRequestID(c, id, source)
	}
}

// CaptureUpstreamRequestID records response headers before body decoding. Each
// recognized name contributes its first valid ID, including the gateway hop.
func CaptureUpstreamRequestID(c *gin.Context, headers http.Header) {
	if c == nil {
		return
	}
	for _, name := range [...]string{"Apim-Request-Id", "X-Amzn-Requestid", "Request-Id", "X-Request-Id", common.RequestIdKey} {
		for _, value := range headers.Values(name) {
			if rememberUpstreamRequestID(c, value, name) {
				break
			}
		}
	}
}

// CaptureUpstreamRequestIDFromBody uses only the explicit request_id field.
// Its JSON string may be complete even if the transport stopped mid-response.
func CaptureUpstreamRequestIDFromBody(c *gin.Context, body []byte) {
	if c == nil || c.GetBool(upstreamBodyRequestIDSeenKey) {
		return
	}
	captureExplicitUpstreamRequestID(c, gjson.GetBytes(body, "request_id"))
}

// CaptureUpstreamRequestIDFromStream checks frames until the first explicit
// request ID. Header IDs are kept as evidence if a body ID also arrives.
func CaptureUpstreamRequestIDFromStream(c *gin.Context, data string) {
	if c == nil || (!strings.Contains(data, `"request_id"`) && !strings.Contains(data, `\u`)) || c.GetBool(upstreamBodyRequestIDSeenKey) {
		return
	}
	captureExplicitUpstreamRequestID(c, gjson.Get(data, "request_id"))
}

func captureExplicitUpstreamRequestID(c *gin.Context, value gjson.Result) {
	if value.Type == gjson.String && gjson.Valid(value.Raw) && rememberUpstreamRequestID(c, value.Str, upstreamRequestIDBodySource) {
		c.Set(upstreamBodyRequestIDSeenKey, true)
	}
}

// ShouldCopyUpstreamHeader checks whether a given upstream response header
// should be copied to the client response. It returns false for Content-Length
// (managed separately) and X-Oneapi-Request-Id (to preserve the local instance
// ID). When the upstream header is X-Oneapi-Request-Id, the value is captured
// into the Gin context for later logging.
func ShouldCopyUpstreamHeader(c *gin.Context, k string, v []string) bool {
	if strings.EqualFold(k, "Content-Length") {
		return false
	}
	if strings.EqualFold(k, common.RequestIdKey) {
		if c != nil {
			for _, value := range v {
				if rememberUpstreamRequestID(c, value, common.RequestIdKey) {
					break
				}
			}
		}
		return false
	}
	return true
}

func IOCopyBytesGracefully(c *gin.Context, src *http.Response, data []byte) {
	if c.Writer == nil {
		return
	}

	body := io.NopCloser(bytes.NewBuffer(data))

	// We shouldn't set the header before we parse the response body, because the parse part may fail.
	// And then we will have to send an error response, but in this case, the header has already been set.
	// So the httpClient will be confused by the response.
	// For example, Postman will report error, and we cannot check the response at all.
	if src != nil {
		CaptureUpstreamRequestID(c, src.Header)
		for k, v := range src.Header {
			if !ShouldCopyUpstreamHeader(c, k, v) {
				continue
			}
			c.Writer.Header().Set(k, v[0])
		}
	}

	// set Content-Length header manually BEFORE calling WriteHeader
	c.Writer.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))

	// Write header with status code (this sends the headers)
	if src != nil {
		c.Writer.WriteHeader(src.StatusCode)
	} else {
		c.Writer.WriteHeader(http.StatusOK)
	}

	_, err := io.Copy(c.Writer, body)
	if err != nil {
		logger.LogError(c, common.LogText("failed to copy response body: %s", err.Error()))
	}
	c.Writer.Flush()
}
