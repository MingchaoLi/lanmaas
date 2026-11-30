package service

import (
	"context"
	"errors"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
)

const historyRebuildTaskType = "history_rebuild"

var ErrDedicatedHistoryWorkerRequired = common.NewMessage("Enable a dedicated history worker before starting a rebuild")

type historyRebuildPayload struct {
	ReconciliationTokenBackfillRequest
	Dashboard DashboardTokenRebuildRequest `json:"dashboard"`
}

type historyRebuildProgress struct {
	Completed      bool                                `json:"completed"`
	Phase          string                              `json:"phase"`
	PauseReason    string                              `json:"pause_reason,omitempty"`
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
	if !common.GetEnvOrDefaultBool("HISTORY_RECALC_DEDICATED", false) {
		return nil, false, ErrDedicatedHistoryWorkerRequired
	}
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
	guard, reason := dashboardTokenBackfillLoadGuard(ctx, h.dashboard.loadPolicy())
	progress.Dashboard.PauseReason = reason
	if guard != nil {
		source, err := newDashboardRebuildPayload(ctx, payload.Dashboard)
		if err != nil {
			failSystemTask(task, runnerID, err)
			return
		}
		progress.Dashboard, err = rebuildDashboardHistory(ctx, task.TaskID, runnerID, source, guard, func(stage dashboardTokenRebuildProgress) error {
			progress.Dashboard = stage
			return model.UpdateSystemTaskState(task.TaskID, runnerID, progress)
		})
		if err != nil {
			failSystemTask(task, runnerID, err)
			return
		}
		if progress.Dashboard.PauseReason == "" {
			progress.Phase = "reconciliation"
			if err := model.UpdateSystemTaskState(task.TaskID, runnerID, progress); err != nil {
				failSystemTask(task, runnerID, err)
				return
			}
			progress.Reconciliation, err = rebuildReconciliationHistory(ctx, start, end, source.LogHighWater, guard, func(stage reconciliationTokenBackfillProgress) error {
				progress.Reconciliation = stage
				return model.UpdateSystemTaskState(task.TaskID, runnerID, progress)
			})
			if err != nil {
				failSystemTask(task, runnerID, err)
				return
			}
		}
	}
	progress.PauseReason = progress.Dashboard.PauseReason
	if progress.Phase == "reconciliation" {
		progress.PauseReason = progress.Reconciliation.PauseReason
	}
	progress.Completed = progress.Dashboard.Completed && progress.Reconciliation.Completed
	status, message := model.SystemTaskStatusSucceeded, ""
	if !progress.Completed {
		status, message = model.SystemTaskStatusFailed, "Some historical hours or dates could not be rebuilt."
		if progress.PauseReason != "" {
			message = "History rebuild paused. See the recorded progress for both reports."
		}
	} else {
		progress.Phase = "completed"
	}
	if err := model.FinishSystemTask(task.TaskID, runnerID, status, progress, message); err != nil {
		logSystemTaskLockError(ctx, task, err)
	}
}
