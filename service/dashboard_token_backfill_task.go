package service

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
)

const dashboardTokenBackfillTaskType = "dashboard_token_backfill"
const dashboardTokenBackfillInterval = 2 * time.Minute
const dashboardTokenBackfillTrafficSample = time.Second

var dashboardTokenBackfillTimezone = time.FixedZone("UTC+08:00", 8*60*60)

type DashboardTokenRebuildRequest struct {
	StartTimestamp int64 `json:"start_timestamp"`
	EndTimestamp   int64 `json:"end_timestamp"`
	SourceComplete bool  `json:"source_complete"`
}

type dashboardTokenRebuildPayload struct {
	DashboardTokenRebuildRequest
	LogHighWater int64 `json:"log_high_water"`
}

type dashboardTokenRebuildProgress struct {
	Completed          bool                          `json:"completed"`
	NextStartTimestamp int64                         `json:"next_start_timestamp"`
	RebuiltHours       int                           `json:"rebuilt_hours"`
	UnverifiedLogs     int64                         `json:"unverified_logs"`
	PauseReason        string                        `json:"pause_reason,omitempty"`
	SkippedHours       []dashboardRebuildSkippedHour `json:"skipped_hours,omitempty"`
}

type dashboardRebuildSkippedHour struct {
	Timestamp int64  `json:"timestamp"`
	Reason    string `json:"reason"`
}

type dashboardTokenBackfillHandler struct {
	invalidStartOnce sync.Once
	invalidLoadOnce  sync.Once
	unsupportedOnce  sync.Once
	completedStart   atomic.Int64
}

var _ ScheduledSystemTaskHandler = (*dashboardTokenBackfillHandler)(nil)

func init() {
	RegisterSystemTaskHandler(&dashboardTokenBackfillHandler{})
}

func (*dashboardTokenBackfillHandler) Type() string { return dashboardTokenBackfillTaskType }

func (*dashboardTokenBackfillHandler) Interval() time.Duration { return dashboardTokenBackfillInterval }

func (*dashboardTokenBackfillHandler) NewPayload() any { return nil }

func (h *dashboardTokenBackfillHandler) Enabled() bool {
	now := time.Now()
	start, before := h.window(now)
	return start > 0 && start < before && h.completedStart.Load() != start && h.loadPolicy().allows(now)
}

func (h *dashboardTokenBackfillHandler) window(now time.Time) (start, before int64) {
	value := strings.TrimSpace(os.Getenv("DASHBOARD_TOKEN_BACKFILL_START"))
	if value == "" {
		return 0, 0
	}
	firstDay, err := time.ParseInLocation(time.DateOnly, value, dashboardTokenBackfillTimezone)
	if err != nil || firstDay.Unix() <= 0 {
		h.invalidStartOnce.Do(func() {
			logger.LogWarn(context.Background(), common.LogText("DASHBOARD_TOKEN_BACKFILL_START must be a valid Beijing calendar date in YYYY-MM-DD format after 1970-01-01"))
		})
		return 0, 0
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		h.unsupportedOnce.Do(func() {
			logger.LogWarn(context.Background(), common.LogText("dashboard token backfill is unavailable with a ClickHouse log database"))
		})
		return 0, 0
	}

	return firstDay.Unix(), dashboardTokenCompleteBefore(now)
}

func dashboardTokenCompleteBefore(now time.Time) int64 {
	// Round twice the live export interval up to a whole hour, with an hour
	// minimum, so the job does not read buckets still waiting to be flushed.
	minutes := common.DataExportInterval
	lagHours := minutes / 30
	if minutes%30 > 0 {
		lagHours++
	}
	lagHours = max(1, lagHours)
	currentHour := now.UTC().Truncate(time.Hour).Unix()
	if int64(lagHours) >= currentHour/3600 {
		return 0
	}
	return currentHour - int64(lagHours)*3600
}

func (req DashboardTokenRebuildRequest) validateClosedRange(now time.Time) error {
	if !req.SourceComplete {
		return errors.New("the selected hours must have complete original consumption logs")
	}
	hour := int64(time.Hour / time.Second)
	if req.StartTimestamp <= 0 || req.StartTimestamp%hour != 0 || req.EndTimestamp%hour != 0 ||
		req.StartTimestamp >= req.EndTimestamp || req.EndTimestamp > dashboardTokenCompleteBefore(now) {
		return errors.New("the interval must contain only closed, settled hours with aligned start and end timestamps")
	}
	if req.EndTimestamp-req.StartTimestamp > operation_setting.GetLogSetting().MaxRangeSeconds() {
		return errors.New("the interval exceeds the configured usage log range")
	}
	return nil
}

func StartDashboardTokenRebuild(ctx context.Context, req DashboardTokenRebuildRequest) (*model.SystemTask, bool, error) {
	if err := req.validateClosedRange(time.Now()); err != nil {
		return nil, false, err
	}
	configuredStart := strings.TrimSpace(os.Getenv("DASHBOARD_TOKEN_BACKFILL_START"))
	if start, err := time.ParseInLocation(time.DateOnly, configuredStart, dashboardTokenBackfillTimezone); err != nil || start.Unix() <= 0 {
		return nil, false, errors.New("dashboard token backfill must be configured before rebuilding history")
	}
	payload, err := newDashboardRebuildPayload(ctx, req)
	if err != nil {
		return nil, false, err
	}
	return EnqueueSystemTask(dashboardTokenBackfillTaskType, payload)
}

func newDashboardRebuildPayload(ctx context.Context, req DashboardTokenRebuildRequest) (dashboardTokenRebuildPayload, error) {
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return dashboardTokenRebuildPayload{}, errors.New("dashboard rebuild requires a log database with stable numeric log IDs")
	}
	sampleCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	lastLogID, err := model.DashboardBackfillLatestLogID(sampleCtx)
	if err != nil {
		return dashboardTokenRebuildPayload{}, err
	}
	if lastLogID <= 0 {
		return dashboardTokenRebuildPayload{}, errors.New("no original logs are available for a dashboard rebuild")
	}
	return dashboardTokenRebuildPayload{DashboardTokenRebuildRequest: req, LogHighWater: lastLogID}, nil
}

type dashboardTokenBackfillLoadPolicy struct {
	startMinute, endMinute int
	maxLogsPerSecond       int
}

func (h *dashboardTokenBackfillHandler) loadPolicy() dashboardTokenBackfillLoadPolicy {
	value := strings.TrimSpace(os.Getenv("DASHBOARD_TOKEN_BACKFILL_WINDOW"))
	if value == "" {
		value = "00:00-07:00"
	}
	rate := strings.TrimSpace(os.Getenv("DASHBOARD_TOKEN_BACKFILL_MAX_LOGS_PER_SECOND"))
	if rate == "" {
		rate = "40"
	}
	first, last, ok := strings.Cut(value, "-")
	start, startErr := time.Parse("15:04", first)
	end, endErr := time.Parse("15:04", last)
	maxLogs, rateErr := strconv.Atoi(rate)
	if !ok || startErr != nil || endErr != nil || start.Equal(end) || rateErr != nil || maxLogs <= 0 {
		h.invalidLoadOnce.Do(func() {
			logger.LogWarn(context.Background(), common.LogText("dashboard token backfill requires a valid Beijing time window and positive log rate limit"))
		})
		return dashboardTokenBackfillLoadPolicy{}
	}
	return dashboardTokenBackfillLoadPolicy{
		startMinute:      start.Hour()*60 + start.Minute(),
		endMinute:        end.Hour()*60 + end.Minute(),
		maxLogsPerSecond: maxLogs,
	}
}

func (p dashboardTokenBackfillLoadPolicy) allows(now time.Time) bool {
	if p.maxLogsPerSecond <= 0 {
		return false
	}
	local := now.In(dashboardTokenBackfillTimezone)
	minute := local.Hour()*60 + local.Minute()
	if p.startMinute < p.endMinute {
		return minute >= p.startMinute && minute < p.endMinute
	}
	return minute >= p.startMinute || minute < p.endMinute
}

func dashboardTokenBackfillLoadGuard(ctx context.Context, policy dashboardTokenBackfillLoadPolicy) (func(context.Context) string, string) {
	main, mainErr := model.DB.DB()
	logs, logErr := model.LOG_DB.DB()
	if mainErr != nil || logErr != nil {
		return nil, "database_pressure_unavailable"
	}
	pools := []*sql.DB{main}
	if logs != main {
		pools = append(pools, logs)
	}
	waitCounts := make([]int64, len(pools))
	for i, pool := range pools {
		waitCounts[i] = pool.Stats().WaitCount
	}
	var lastID int64
	var sampled time.Time
	check := func(ctx context.Context) string {
		now := time.Now()
		if !policy.allows(now) {
			return "outside_quiet_window"
		}
		for i, pool := range pools {
			stats := pool.Stats()
			spare := max(1, stats.MaxOpenConnections/4)
			if stats.WaitCount > waitCounts[i] || (stats.MaxOpenConnections > 0 &&
				stats.InUse >= max(1, stats.MaxOpenConnections-spare)) {
				return "database_pool_busy"
			}
		}
		elapsed := now.Sub(sampled)
		if !sampled.IsZero() && elapsed < dashboardTokenBackfillTrafficSample {
			return ""
		}
		sampleCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()
		logID, err := model.DashboardBackfillLatestLogID(sampleCtx)
		if err != nil || (!sampled.IsZero() && logID < lastID) {
			return "log_rate_unavailable"
		}
		if !sampled.IsZero() && float64(logID-lastID) >= float64(policy.maxLogsPerSecond)*elapsed.Seconds() {
			return "log_rate_high"
		}
		lastID, sampled = logID, now
		return ""
	}
	if reason := check(ctx); reason != "" {
		return nil, reason
	}
	// A scheduler may have been idle or recently restarted. Establish a
	// current cluster-wide sample before starting any historical reads.
	timer := time.NewTimer(dashboardTokenBackfillTrafficSample)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, "traffic_sample_interrupted"
	case <-timer.C:
	}
	if reason := check(ctx); reason != "" {
		return nil, reason
	}
	return check, ""
}

func (h *dashboardTokenBackfillHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	if task.Payload != "" && task.Payload != "null" {
		h.runRebuild(ctx, task, runnerID)
		return
	}
	start, before := h.window(time.Now())
	if start <= 0 || start >= before {
		if err := model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, nil, ""); err != nil {
			logSystemTaskLockError(ctx, task, err)
		}
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	policy := h.loadPolicy()
	result := model.DashboardTokenBackfillResult{PauseReason: "outside_quiet_window"}
	var err error
	if policy.allows(time.Now()) {
		var check func(context.Context) string
		check, result.PauseReason = dashboardTokenBackfillLoadGuard(ctx, policy)
		if result.PauseReason == "" {
			result, err = model.RunDashboardTokenBackfill(ctx, start, before, check)
		}
	}
	if err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	if err := model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, result, ""); err != nil {
		logSystemTaskLockError(ctx, task, err)
		return
	}
	if result.Done {
		h.completedStart.Store(start)
	}
}

func (h *dashboardTokenBackfillHandler) runRebuild(ctx context.Context, task *model.SystemTask, runnerID string) {
	var payload dashboardTokenRebuildPayload
	if err := common.UnmarshalJsonStr(task.Payload, &payload); err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	hourSeconds := int64(time.Hour / time.Second)
	if !payload.SourceComplete || payload.StartTimestamp <= 0 || payload.StartTimestamp%hourSeconds != 0 ||
		payload.EndTimestamp%hourSeconds != 0 || payload.EndTimestamp <= payload.StartTimestamp ||
		payload.EndTimestamp > dashboardTokenCompleteBefore(time.Now()) || payload.LogHighWater <= 0 {
		failSystemTask(task, runnerID, errors.New("invalid closed dashboard rebuild interval"))
		return
	}
	progress := dashboardTokenRebuildProgress{NextStartTimestamp: payload.StartTimestamp}
	policy := h.loadPolicy()
	guard, reason := dashboardTokenBackfillLoadGuard(ctx, policy)
	progress.PauseReason = reason
	if guard != nil && reason == "" {
		var err error
		progress, err = rebuildDashboardHistory(ctx, task.TaskID, runnerID, payload, guard, func(progress dashboardTokenRebuildProgress) error {
			return model.UpdateSystemTaskState(task.TaskID, runnerID, progress)
		})
		if err != nil {
			failSystemTask(task, runnerID, err)
			return
		}
	}
	status := model.SystemTaskStatusSucceeded
	message := ""
	if !progress.Completed {
		status = model.SystemTaskStatusFailed
		message = "Dashboard rebuild did not complete because some hours lack complete source logs."
		if progress.PauseReason != "" {
			message = "Dashboard rebuild paused. Resume from the next recorded hour."
		}
	}
	if err := model.FinishSystemTask(task.TaskID, runnerID, status, progress, message); err != nil {
		logSystemTaskLockError(ctx, task, err)
	}
}

func rebuildDashboardHistory(ctx context.Context, taskID, runnerID string, payload dashboardTokenRebuildPayload, guard func(context.Context) string, report func(dashboardTokenRebuildProgress) error) (dashboardTokenRebuildProgress, error) {
	progress := dashboardTokenRebuildProgress{NextStartTimestamp: payload.StartTimestamp}
	for progress.NextStartTimestamp < payload.EndTimestamp {
		hour := progress.NextStartTimestamp
		hourCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
		result, err := model.RebuildDashboardUsageHour(hourCtx, hour, payload.LogHighWater, taskID, runnerID, guard)
		cancel()
		if err != nil {
			return progress, err
		}
		if result.PauseReason != "" {
			progress.PauseReason = result.PauseReason
			return progress, nil
		}
		if result.RebuiltBuckets > 0 {
			progress.RebuiltHours++
			progress.UnverifiedLogs += result.UnverifiedLogs
		}
		if result.SkippedReason != "" {
			progress.SkippedHours = append(progress.SkippedHours, dashboardRebuildSkippedHour{Timestamp: hour, Reason: result.SkippedReason})
		}
		progress.NextStartTimestamp += int64(time.Hour / time.Second)
		progress.Completed = progress.NextStartTimestamp == payload.EndTimestamp && len(progress.SkippedHours) == 0
		if err := report(progress); err != nil {
			return progress, err
		}
	}
	return progress, nil
}
