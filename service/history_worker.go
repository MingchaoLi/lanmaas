package service

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
)

func gatewaySystemTaskHandlers() []SystemTaskHandler {
	handlers := registeredSystemTaskHandlers()
	if !common.GetEnvOrDefaultBool("HISTORY_RECALC_DEDICATED", false) {
		return handlers
	}
	return slices.DeleteFunc(handlers, func(handler SystemTaskHandler) bool {
		switch handler.Type() {
		case dashboardTokenBackfillTaskType, reconciliationTokenBackfillTaskType:
			return true
		default:
			return false
		}
	})
}

// RunHistoryWorker serves no HTTP traffic and processes rebuild tasks serially.
// The regular master still owns migration and lease cleanup.
func RunHistoryWorker(ctx context.Context) {
	const pollInterval = 5 * time.Second
	dashboard := &dashboardTokenBackfillHandler{}
	handlers := []SystemTaskHandler{historyRebuildHandler{dashboard: dashboard}, dashboard, reconciliationTokenBackfillHandler{}}
	taskTypes := make([]string, 0, len(handlers))
	for _, handler := range handlers {
		taskTypes = append(taskTypes, handler.Type())
	}
	runnerID := fmt.Sprintf("%s-%s", common.NodeName, common.GetRandomString(8))
	logger.LogInfo(ctx, common.LogText("history worker started: runner=%s", runnerID))
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	var lastArchive time.Time
	for ctx.Err() == nil {
		pending, err := model.FindEarliestPendingSystemTasks(taskTypes)
		if err != nil {
			logger.LogWarn(ctx, common.LogText("history worker query failed: %v", err))
		} else {
			claimed := false
			for _, handler := range handlers {
				task := pending[handler.Type()]
				if task == nil || ctx.Err() != nil {
					continue
				}
				if handler.Type() == historyRebuildTaskType && !dashboard.loadPolicy().allows(time.Now()) {
					continue
				}
				task, claimed, err = model.ClaimSystemTask(task.ID, handler.Type(), runnerID, systemTaskLockUntil())
				if err != nil {
					logger.LogWarn(ctx, common.LogText("history worker claim failed: %v", err))
					break
				}
				if claimed {
					runWithLeaseHeartbeat(ctx, task, runnerID, func(runCtx context.Context) {
						handler.Run(runCtx, task, runnerID)
					})
					break
				}
			}
			if !claimed && err == nil && ctx.Err() == nil {
				runSystemTaskSchedulerFor(handlers)
				if time.Since(lastArchive) >= reconciliationArchiveActiveDelay {
					lastArchive = time.Now()
					runReconciliationTokenArchive(ctx, dashboard.loadPolicy())
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}
