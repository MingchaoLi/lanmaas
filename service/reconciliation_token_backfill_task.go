package service

import (
	"context"
	"errors"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
)

const reconciliationTokenBackfillTaskType = "reconciliation_token_backfill"

type ReconciliationTokenBackfillRequest struct {
	StartDate      string `json:"start_date"`
	EndDate        string `json:"end_date"`
	SourceComplete bool   `json:"source_complete"`
}

type reconciliationTokenBackfillProgress struct {
	Completed     bool                            `json:"completed"`
	NextStartDate string                          `json:"next_start_date"`
	RebuiltDays   int                             `json:"rebuilt_days"`
	PauseReason   string                          `json:"pause_reason,omitempty"`
	SkippedDays   []reconciliationTokenSkippedDay `json:"skipped_days,omitempty"`
}

type reconciliationTokenSkippedDay struct {
	Date   string `json:"date"`
	Reason string `json:"reason"`
}

type reconciliationTokenBackfillHandler struct{}

func (reconciliationTokenBackfillHandler) Type() string { return reconciliationTokenBackfillTaskType }

func (request ReconciliationTokenBackfillRequest) closedRange(now time.Time) (time.Time, time.Time, error) {
	if !request.SourceComplete {
		return time.Time{}, time.Time{}, errors.New("the selected days must have complete original consumption logs")
	}
	filter, err := BuildReconciliationFilter(request.StartDate, request.EndDate, "day", 0, "")
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	start, end := time.Unix(filter.StartTimestamp, 0).In(time.Local), time.Unix(filter.EndTimestamp, 0).In(time.Local)
	if start.Unix() <= 0 || !start.Before(end) || end.After(common.ReconciliationNextDay(reconciliationReadyThrough(now))) {
		return time.Time{}, time.Time{}, errors.New("the interval must contain only closed reconciliation dates in YYYY-MM-DD format")
	}
	if end.Unix()-start.Unix() > operation_setting.GetLogSetting().MaxRangeSeconds() {
		return time.Time{}, time.Time{}, errors.New("the interval exceeds the configured usage log range")
	}
	return start, end, nil
}

func StartReconciliationTokenBackfill(request ReconciliationTokenBackfillRequest) (*model.SystemTask, bool, error) {
	if _, _, err := request.closedRange(time.Now()); err != nil {
		return nil, false, err
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return nil, false, errors.New("reconciliation token backfill requires a log database with stable numeric log IDs")
	}
	return EnqueueSystemTask(reconciliationTokenBackfillTaskType, request)
}

func (reconciliationTokenBackfillHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	var request ReconciliationTokenBackfillRequest
	if err := task.DecodePayload(&request); err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	start, end, err := request.closedRange(time.Now())
	if err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	progress := reconciliationTokenBackfillProgress{NextStartDate: start.Format(time.DateOnly)}
	guard, reason := dashboardTokenBackfillLoadGuard(ctx, (&dashboardTokenBackfillHandler{}).loadPolicy())
	progress.PauseReason = reason
	if guard != nil {
		progress, err = rebuildReconciliationHistory(ctx, start, end, 0, progress, guard, func(progress reconciliationTokenBackfillProgress) error {
			return model.UpdateSystemTaskState(task.TaskID, runnerID, progress)
		})
		if err != nil {
			failSystemTask(task, runnerID, err)
			return
		}
	}
	status, message := model.SystemTaskStatusSucceeded, ""
	if !progress.Completed {
		status, message = model.SystemTaskStatusFailed, "Reconciliation backfill did not complete for some dates."
		if progress.PauseReason != "" {
			message = "Reconciliation backfill paused. Resume from the next recorded date."
		}
	}
	if err := model.FinishSystemTask(task.TaskID, runnerID, status, progress, message); err != nil {
		logSystemTaskLockError(ctx, task, err)
	}
}

func rebuildReconciliationHistory(ctx context.Context, start, end time.Time, logHighWater int64, progress reconciliationTokenBackfillProgress, guard func(context.Context) string, report func(reconciliationTokenBackfillProgress) error) (reconciliationTokenBackfillProgress, error) {
	cursor, err := time.Parse(time.DateOnly, progress.NextStartDate)
	if err != nil {
		return progress, err
	}
	day := common.ReconciliationDateStart(cursor.Year(), cursor.Month(), cursor.Day(), start.Location())
	if day.Before(start) || day.After(end) {
		return progress, errors.New("reconciliation checkpoint is outside the requested date range")
	}
	for day.Before(end) {
		dayCtx, cancel := context.WithTimeout(ctx, reconciliationArchiveDayTimeout)
		result, err := model.RebuildReconciliationTokenDayThrough(dayCtx, day.Unix(), logHighWater, guard)
		cancel()
		if err != nil {
			return progress, err
		}
		if result.PauseReason != "" {
			progress.PauseReason = result.PauseReason
			return progress, nil
		}
		if result.SkippedReason != "" {
			progress.SkippedDays = append(progress.SkippedDays, reconciliationTokenSkippedDay{Date: day.Format(time.DateOnly), Reason: result.SkippedReason})
		} else {
			progress.RebuiltDays++
		}
		day = common.ReconciliationNextDay(day)
		progress.NextStartDate = day.Format(time.DateOnly)
		progress.Completed = day.Equal(end) && len(progress.SkippedDays) == 0
		if err := report(progress); err != nil {
			return progress, err
		}
	}
	return progress, nil
}
