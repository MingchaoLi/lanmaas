package service

import (
	"context"
	"errors"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
)

const historyRebuildTaskType = "history_rebuild"
const historyRebuildRetryDelay = time.Minute

type historyRebuildPayload struct {
	ReconciliationTokenBackfillRequest
	Dashboard DashboardTokenRebuildRequest `json:"dashboard"`
}

type historyRebuildProgress struct {
	Completed      bool                                `json:"completed"`
	Phase          string                              `json:"phase"`
	PauseReason    string                              `json:"pause_reason,omitempty"`
	LogHighWater   int64                               `json:"log_high_water,omitempty"`
	Dashboard      dashboardTokenRebuildProgress       `json:"dashboard"`
	Reconciliation reconciliationTokenBackfillProgress `json:"reconciliation"`
}

// The combined task is handled explicitly by RunHistoryWorker, outside the
// gateway task registry, so no gateway can claim it.
type historyRebuildHandler struct {
	dashboard *dashboardTokenBackfillHandler
}

func (historyRebuildHandler) Type() string { return historyRebuildTaskType }

func StartHistoryRebuild(ctx context.Context, request ReconciliationTokenBackfillRequest) (*model.SystemTask, bool, error) {
	now := time.Now()
	start, end, err := request.closedRange(now)
	if err != nil {
		return nil, false, err
	}
	dashboard := DashboardTokenRebuildRequest{
		StartTimestamp: start.Unix(),
		EndTimestamp:   end.Unix(),
		SourceComplete: request.SourceComplete,
	}
	if err := dashboard.validateClosedRange(now); err != nil {
		return nil, false, err
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return nil, false, errors.New("history rebuild requires a log database with stable numeric log IDs")
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	return EnqueueSystemTask(historyRebuildTaskType, historyRebuildPayload{ReconciliationTokenBackfillRequest: request, Dashboard: dashboard})
}

func (h historyRebuildHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	h.runWithLoadGuard(ctx, task, runnerID, func(ctx context.Context) (func(context.Context) string, string) {
		return dashboardTokenBackfillLoadGuard(ctx, h.dashboard.loadPolicy())
	})
}

func (h historyRebuildHandler) runWithLoadGuard(ctx context.Context, task *model.SystemTask, runnerID string, loadGuard func(context.Context) (func(context.Context) string, string)) {
	var payload historyRebuildPayload
	if err := task.DecodePayload(&payload); err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	now := time.Now()
	start, end, err := payload.closedRange(now)
	if err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	if start.Unix() != payload.Dashboard.StartTimestamp || end.Unix() != payload.Dashboard.EndTimestamp {
		failSystemTask(task, runnerID, errors.New("history worker date boundaries do not match the request"))
		return
	}
	if err := payload.Dashboard.validateClosedRange(now); err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	progress := historyRebuildProgress{
		Phase:          "dashboard",
		Dashboard:      dashboardTokenRebuildProgress{NextStartTimestamp: start.Unix()},
		Reconciliation: reconciliationTokenBackfillProgress{NextStartDate: start.Format(time.DateOnly)},
	}
	if err := task.DecodeState(&progress); err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	hour := progress.Dashboard.NextStartTimestamp
	if hour < start.Unix() || hour > end.Unix() || hour%int64(time.Hour/time.Second) != 0 ||
		(progress.Phase != "dashboard" && progress.Phase != "reconciliation") ||
		(progress.Phase == "reconciliation" && hour != end.Unix()) ||
		(progress.LogHighWater <= 0 && hour != start.Unix()) {
		failSystemTask(task, runnerID, errors.New("invalid history rebuild checkpoint"))
		return
	}
	progress.PauseReason = ""
	progress.Dashboard.PauseReason = ""
	progress.Reconciliation.PauseReason = ""
	guard, reason := loadGuard(ctx)
	progress.PauseReason = reason
	if guard != nil && progress.PauseReason == "" {
		source := dashboardTokenRebuildPayload{DashboardTokenRebuildRequest: payload.Dashboard, LogHighWater: progress.LogHighWater}
		if source.LogHighWater == 0 {
			source, err = newDashboardRebuildPayload(ctx, payload.Dashboard)
			if err != nil {
				failSystemTask(task, runnerID, err)
				return
			}
			progress.LogHighWater = source.LogHighWater
		}
		if progress.Phase == "dashboard" {
			progress.Dashboard, err = rebuildDashboardHistory(ctx, task.TaskID, runnerID, source, progress.Dashboard, guard, func(stage dashboardTokenRebuildProgress) error {
				progress.Dashboard = stage
				return model.UpdateSystemTaskState(task.TaskID, runnerID, progress)
			})
			if err != nil {
				failSystemTask(task, runnerID, err)
				return
			}
			progress.PauseReason = progress.Dashboard.PauseReason
			if progress.PauseReason == "" {
				progress.Phase = "reconciliation"
				if err := model.UpdateSystemTaskState(task.TaskID, runnerID, progress); err != nil {
					failSystemTask(task, runnerID, err)
					return
				}
			}
		}
		if progress.Phase == "reconciliation" {
			progress.Reconciliation, err = rebuildReconciliationHistory(ctx, start, end, source.LogHighWater, progress.Reconciliation, guard, func(stage reconciliationTokenBackfillProgress) error {
				progress.Reconciliation = stage
				return model.UpdateSystemTaskState(task.TaskID, runnerID, progress)
			})
			if err != nil {
				failSystemTask(task, runnerID, err)
				return
			}
			progress.PauseReason = progress.Reconciliation.PauseReason
		}
	}
	if progress.PauseReason != "" {
		if err := model.RequeueSystemTask(task.TaskID, runnerID, progress); err != nil {
			logSystemTaskLockError(ctx, task, err)
		}
		return
	}
	progress.Completed = progress.Dashboard.Completed && progress.Reconciliation.Completed
	status, message := model.SystemTaskStatusSucceeded, ""
	if !progress.Completed {
		status, message = model.SystemTaskStatusFailed, "Some historical hours or dates could not be rebuilt."
	} else {
		progress.Phase = "completed"
	}
	if err := model.FinishSystemTask(task.TaskID, runnerID, status, progress, message); err != nil {
		logSystemTaskLockError(ctx, task, err)
	}
}
