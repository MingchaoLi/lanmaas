package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	taskdto "github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

func MidjourneyErrorWrapper(code int, desc string) *taskdto.MidjourneyResponse {
	return &taskdto.MidjourneyResponse{
		Code:        code,
		Description: desc,
	}
}

func MidjourneyErrorWithStatusCodeWrapper(code int, desc string, statusCode int) *taskdto.MidjourneyResponseWithStatusCode {
	return &taskdto.MidjourneyResponseWithStatusCode{
		StatusCode: statusCode,
		Response:   *MidjourneyErrorWrapper(code, desc),
	}
}

//// OpenAIErrorWrapper wraps an error into an OpenAIErrorWithStatusCode
//func OpenAIErrorWrapper(err error, code string, statusCode int) *dto.OpenAIErrorWithStatusCode {
//	text := err.Error()
//	lowerText := strings.ToLower(text)
//	if !strings.HasPrefix(lowerText, "get file base64 from url") && !strings.HasPrefix(lowerText, "mime type is not supported") {
//		if strings.Contains(lowerText, "post") || strings.Contains(lowerText, "dial") || strings.Contains(lowerText, "http") {
//			common.SysLog(fmt.Sprintf("error: %s", text))
//			text = "请求上游地址失败"
//		}
//	}
//	openAIError := dto.OpenAIError{
//		Message: text,
//		Type:    "new_api_error",
//		Code:    code,
//	}
//	return &dto.OpenAIErrorWithStatusCode{
//		Error:      openAIError,
//		StatusCode: statusCode,
//	}
//}
//
//func OpenAIErrorWrapperLocal(err error, code string, statusCode int) *dto.OpenAIErrorWithStatusCode {
//	openaiErr := OpenAIErrorWrapper(err, code, statusCode)
//	openaiErr.LocalError = true
//	return openaiErr
//}

func ClaudeErrorWrapper(err error, code string, statusCode int) *dto.ClaudeErrorWithStatusCode {
	text := err.Error()
	lowerText := strings.ToLower(text)
	if !strings.HasPrefix(lowerText, "get file base64 from url") {
		if strings.Contains(lowerText, "post") || strings.Contains(lowerText, "dial") || strings.Contains(lowerText, "http") {
			common.SysLog(common.LogText("error: %s", text))
			text = "request to the upstream address failed"
		}
	}
	claudeError := types.ClaudeError{
		Message: text,
		Type:    "new_api_error",
	}
	return &dto.ClaudeErrorWithStatusCode{
		Error:      claudeError,
		StatusCode: statusCode,
	}
}

func ClaudeErrorWrapperLocal(err error, code string, statusCode int) *dto.ClaudeErrorWithStatusCode {
	claudeErr := ClaudeErrorWrapper(err, code, statusCode)
	claudeErr.LocalError = true
	return claudeErr
}

func RelayErrorHandler(ctx context.Context, resp *http.Response, showBodyWhenFail bool) *types.NewAPIError {
	return relayErrorHandler(ctx, nil, resp, showBodyWhenFail)
}

func RelayHTTPErrorHandler(c *gin.Context, resp *http.Response, showBodyWhenFail bool) *types.NewAPIError {
	CaptureRelayUpstreamResponse(c, resp)
	CaptureUpstreamRequestID(c, resp.Header)
	return relayErrorHandler(c.Request.Context(), c, resp, showBodyWhenFail)
}

func relayErrorHandler(ctx context.Context, c *gin.Context, resp *http.Response, showBodyWhenFail bool) (newApiErr *types.NewAPIError) {
	trustedXaiViolation := false
	defer func() {
		if trustedXaiViolation && newApiErr != nil {
			newApiErr = WrapAsViolationFeeGrokCSAM(newApiErr)
		}
		if newApiErr != nil {
			RecordRelayDiagnosticFailureContext(ctx, "upstream_response", newApiErr)
		}
	}()
	newApiErr = types.InitOpenAIError(types.ErrorCodeBadResponseStatusCode, resp.StatusCode)
	if resp.Body == nil {
		return
	}
	defer CloseResponseBodyGracefully(resp)

	responseBody, err := io.ReadAll(resp.Body)
	CaptureUpstreamRequestIDFromBody(c, responseBody)
	if err != nil {
		return
	}
	if RelayUpstreamChannelType(ctx) == constant.ChannelTypeXai && resp.StatusCode >= 400 {
		message := gjson.GetBytes(responseBody, "error.message").String()
		if message == "" {
			message = gjson.GetBytes(responseBody, "message").String()
		}
		trustedXaiViolation = strings.Contains(message, CSAMViolationMarker) || strings.Contains(message, ContentViolatesUsageMarker)
	}
	var errResponse dto.GeneralErrorResponse
	if state := relayDiagnosticsFromContext(ctx); state != nil {
		state.mu.Lock()
		if state.current != nil {
			state.current.failureDetail = redactRelayEvidence(string(responseBody[:min(len(responseBody), 4096)]), state.current.secrets)
		}
		state.mu.Unlock()
	}

	err = common.Unmarshal(responseBody, &errResponse)
	if err != nil {
		if showBodyWhenFail {
			newApiErr.Err = fmt.Errorf("upstream request failed with status %d", resp.StatusCode)
		} else {
			logger.LogError(ctx, common.LogText("bad response status code %d", resp.StatusCode))
			newApiErr.Err = fmt.Errorf("bad response status code %d", resp.StatusCode)
		}
		return
	}

	if common.GetJsonType(errResponse.Error) == "object" {
		// General format error (OpenAI, Anthropic, Gemini, etc.)
		oaiError := errResponse.TryToOpenAIError()
		if oaiError != nil {
			oaiError.Message = "Upstream request failed"
			oaiError.Param = ""
			oaiError.Metadata = nil
			oaiError.Type = relayPublicErrorCode(oaiError.Type)
			if code, ok := oaiError.Code.(string); ok {
				oaiError.Code = relayPublicErrorCode(code)
			} else {
				oaiError.Code = "upstream_error"
			}
			newApiErr = types.WithOpenAIError(*oaiError, resp.StatusCode)
			if showBodyWhenFail {
				newApiErr.Err = fmt.Errorf("upstream request failed with status %d", resp.StatusCode)
			}
			return
		}
	}
	message := errResponse.ToMessage()
	if message == "" {
		// The body parsed as JSON but carried no usable error message; log the
		// classification only; raw data belongs exclusively to the evidence store.
		logger.LogError(ctx, common.LogText("bad response status code %d with empty error message", resp.StatusCode))
	}
	newApiErr = types.NewOpenAIError(errors.New("Upstream request failed"), types.ErrorCodeBadResponseStatusCode, resp.StatusCode)
	if showBodyWhenFail {
		newApiErr.Err = fmt.Errorf("upstream request failed with status %d", resp.StatusCode)
	}
	return
}

func ResetStatusCode(newApiErr *types.NewAPIError, statusCodeMappingStr string) {
	if newApiErr == nil {
		return
	}
	if statusCodeMappingStr == "" || statusCodeMappingStr == "{}" {
		return
	}
	statusCodeMapping := make(map[string]any)
	err := common.Unmarshal([]byte(statusCodeMappingStr), &statusCodeMapping)
	if err != nil {
		return
	}
	if newApiErr.StatusCode == http.StatusOK {
		return
	}
	codeStr := strconv.Itoa(newApiErr.StatusCode)
	if value, ok := statusCodeMapping[codeStr]; ok {
		intCode, ok := parseStatusCodeMappingValue(value)
		if !ok {
			return
		}
		newApiErr.StatusCode = intCode
	}
}

func parseStatusCodeMappingValue(value any) (int, bool) {
	switch v := value.(type) {
	case string:
		if v == "" {
			return 0, false
		}
		statusCode, err := strconv.Atoi(v)
		if err != nil {
			return 0, false
		}
		return statusCode, true
	case float64:
		if v != math.Trunc(v) {
			return 0, false
		}
		return int(v), true
	case int:
		return v, true
	case json.Number:
		statusCode, err := strconv.Atoi(v.String())
		if err != nil {
			return 0, false
		}
		return statusCode, true
	default:
		return 0, false
	}
}

func TaskErrorWrapperLocal(err error, code string, statusCode int) *taskdto.TaskError {
	openaiErr := TaskErrorWrapper(err, code, statusCode)
	openaiErr.LocalError = true
	openaiErr.Message = common.MaskSensitiveInfo(err.Error())
	return openaiErr
}

// TaskErrorWrapper keeps upstream details private for diagnostic capture. Public
// task failures expose a stable summary; locally authored validation messages
// are handled separately by TaskErrorWrapperLocal.
func TaskErrorWrapper(err error, code string, statusCode int, upstreamURLs ...string) *taskdto.TaskError {
	//避免暴露内部错误
	taskError := &taskdto.TaskError{
		Code:       code,
		Message:    "Upstream request failed",
		StatusCode: statusCode,
		Error:      err,
	}

	return taskError
}

// TaskErrorFromAPIError 将 PreConsumeBilling 返回的 NewAPIError 转换为 TaskError。
func TaskErrorFromAPIError(apiErr *types.NewAPIError) *taskdto.TaskError {
	if apiErr == nil {
		return nil
	}
	return &taskdto.TaskError{
		Code:       string(apiErr.GetErrorCode()),
		Message:    apiErr.Err.Error(),
		StatusCode: apiErr.StatusCode,
		Error:      apiErr.Err,
	}
}
