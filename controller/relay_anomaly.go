package controller

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
)

func relayAnomalyFilter(c *gin.Context) (model.RelayAnomalyFilter, error) {
	filter := model.RelayAnomalyFilter{
		RequestID: c.Query("request_id"), UpstreamRequestID: c.Query("upstream_request_id"),
		ModelName: c.Query("model_name"), Username: c.Query("username"),
		Group: c.Query("group"), TokenName: c.Query("token_name"), Kind: c.Query("kind"),
	}
	if raw := c.Query("channel"); raw != "" {
		channelID, err := strconv.Atoi(raw)
		if err != nil || channelID < 0 {
			return filter, common.NewMessage("Invalid channel ID")
		}
		filter.ChannelID = channelID
	}
	for name, target := range map[string]*int64{"start_timestamp": &filter.StartTimestamp, "end_timestamp": &filter.EndTimestamp} {
		if raw := c.Query(name); raw != "" {
			value, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || value < 0 {
				return filter, common.NewMessage("Invalid request parameters: {{error}}", map[string]any{"error": name})
			}
			*target = value
		}
	}
	if filter.StartTimestamp == 0 && filter.EndTimestamp == 0 && (filter.RequestID != "" || filter.UpstreamRequestID != "") {
		return filter, nil
	}
	const maxDays = 31
	now := common.GetTimestamp()
	if filter.EndTimestamp == 0 || filter.EndTimestamp > now {
		filter.EndTimestamp = now
	}
	if filter.StartTimestamp == 0 && filter.EndTimestamp > 0 {
		filter.StartTimestamp = max(1, filter.EndTimestamp-86400)
	}
	if filter.StartTimestamp <= 0 || filter.EndTimestamp < filter.StartTimestamp {
		return filter, common.NewMessage("End time must be after start time")
	}
	if filter.EndTimestamp-filter.StartTimestamp > maxDays*86400 {
		return filter, common.NewMessage("The time range cannot exceed {{days}} days", map[string]any{"days": maxDays})
	}
	return filter, nil
}

func GetRelayAnomalies(c *gin.Context) {
	filter, err := relayAnomalyFilter(c)
	if err != nil {
		common.ApiErrorStatus(c, http.StatusBadRequest, err)
		return
	}
	page := common.GetPageQuery(c)
	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	defer cancel()
	items, total, err := model.ListRelayAnomalies(ctx, filter, page.GetStartIdx(), page.GetPageSize())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	page.SetTotal(int(total))
	page.SetItems(items)
	common.ApiSuccess(c, page)
}

func GetRelayAnomalyPayload(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters: {{error}}", map[string]any{"error": "invalid anomaly ID"}))
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	entry, err := model.GetRelayAnomaly(ctx, id)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	recordManageAudit(c, "view_relay_anomaly", map[string]any{"anomaly_id": id, "relay_request_id": entry.RequestID})
	c.Header("Cache-Control", "no-store")
	common.ApiSuccess(c, entry)
}

func ExportRelayAnomalies(c *gin.Context) {
	filter, err := relayAnomalyFilter(c)
	if err != nil {
		common.ApiErrorStatus(c, http.StatusBadRequest, err)
		return
	}
	release, ok, err := service.AcquireLogExportLock(c.GetInt("id"))
	if err != nil {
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
	ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
	defer cancel()
	count := 0
	err = model.StreamRelayAnomalies(ctx, filter, func(row *model.RelayAnomaly) error {
		line, err := common.Marshal(row)
		if err != nil {
			return err
		}
		if _, err := c.Writer.Write(append(line, '\n')); err != nil {
			return err
		}
		count++
		return nil
	})
	if c.Request.Context().Err() != nil {
		return
	}
	if err != nil {
		common.SysError(common.LogText("failed to export relay anomalies: %v", err))
		common.ApiErrorT(c, "Failed to export logs")
		return
	}
	common.ApiSuccess(c, gin.H{"count": count})
}
