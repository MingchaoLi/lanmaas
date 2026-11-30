package service

import (
	"context"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withSystemTaskRegistry swaps the package registry for the given handlers for
// the duration of a test and restores the original registry afterward.
func withSystemTaskRegistry(t *testing.T, handlers ...SystemTaskHandler) {
	t.Helper()
	systemTaskHandlersMu.Lock()
	saved := systemTaskHandlers
	systemTaskHandlers = map[string]SystemTaskHandler{}
	for _, h := range handlers {
		systemTaskHandlers[h.Type()] = h
	}
	systemTaskHandlersMu.Unlock()
	t.Cleanup(func() {
		systemTaskHandlersMu.Lock()
		systemTaskHandlers = saved
		systemTaskHandlersMu.Unlock()
	})
}

type stubScheduledHandler struct {
	taskType string
	enabled  bool
	interval time.Duration
	onRun    func(ctx context.Context, task *model.SystemTask, runnerID string)
}

func TestDashboardTokenBackfillQuietWindow(t *testing.T) {
	t.Setenv("DASHBOARD_TOKEN_BACKFILL_WINDOW", "22:30-06:15")
	t.Setenv("DASHBOARD_TOKEN_BACKFILL_MAX_LOGS_PER_SECOND", "40")
	handler := &dashboardTokenBackfillHandler{}
	policy := handler.loadPolicy()
	for _, test := range []struct {
		beijing string
		allowed bool
	}{
		{"2026-11-26T22:29:59+08:00", false},
		{"2026-11-26T22:30:00+08:00", true},
		{"2026-11-27T00:10:00+08:00", true},
		{"2026-11-27T06:14:59+08:00", true},
		{"2026-11-27T06:15:00+08:00", false},
	} {
		now, err := time.Parse(time.RFC3339, test.beijing)
		require.NoError(t, err)
		assert.Equal(t, test.allowed, policy.allows(now.UTC()), test.beijing)
	}
	t.Setenv("DASHBOARD_TOKEN_BACKFILL_WINDOW", "09:00-09:00")
	assert.False(t, handler.loadPolicy().allows(time.Now()))
}

func TestDashboardTokenBackfillReportsPausedRebuildAsIncomplete(t *testing.T) {
	truncate(t)
	t.Setenv("DASHBOARD_TOKEN_BACKFILL_WINDOW", "09:00-09:00")
	start := time.Now().Add(-72 * time.Hour).Truncate(time.Hour).Unix()
	payload := dashboardTokenRebuildPayload{
		DashboardTokenRebuildRequest: DashboardTokenRebuildRequest{
			StartTimestamp: start,
			EndTimestamp:   start + 3600,
			SourceComplete: true,
		},
		LogHighWater: 1,
	}
	task, err := model.CreateSystemTask(dashboardTokenBackfillTaskType, payload, nil)
	require.NoError(t, err)
	const runnerID = "pause-runner"
	claimedTask, claimed, err := model.ClaimSystemTask(task.ID, task.Type, runnerID, common.GetTimestamp()+60)
	require.NoError(t, err)
	require.True(t, claimed)
	(&dashboardTokenBackfillHandler{}).Run(context.Background(), claimedTask, runnerID)

	stored, err := model.GetSystemTaskByTaskID(task.TaskID)
	require.NoError(t, err)
	assert.Equal(t, model.SystemTaskStatusFailed, stored.Status)
	var progress dashboardTokenRebuildProgress
	require.NoError(t, common.UnmarshalJsonStr(stored.Result, &progress))
	assert.False(t, progress.Completed)
	assert.Equal(t, start, progress.NextStartTimestamp)
	assert.Equal(t, "outside_quiet_window", progress.PauseReason)
}

func TestDedicatedHistoryWorkerClaimsOnlyRebuildTasks(t *testing.T) {
	truncate(t)
	t.Setenv("HISTORY_RECALC_DEDICATED", "true")
	t.Setenv("DASHBOARD_TOKEN_BACKFILL_WINDOW", "09:00-09:00")
	unrelated := &stubScheduledHandler{taskType: "unrelated"}
	withSystemTaskRegistry(t, unrelated, &dashboardTokenBackfillHandler{}, reconciliationTokenBackfillHandler{})
	assert.Equal(t, []SystemTaskHandler{unrelated}, gatewaySystemTaskHandlers())

	pending, err := model.CreateSystemTask(unrelated.Type(), nil, nil)
	require.NoError(t, err)
	day := reconciliationReadyThrough(time.Now()).Format(time.DateOnly)
	rebuild, _, err := StartReconciliationTokenBackfill(ReconciliationTokenBackfillRequest{StartDate: day, EndDate: day, SourceComplete: true})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunHistoryWorker(ctx)
	}()
	t.Cleanup(func() { stop(); <-done })
	require.Eventually(t, func() bool {
		stored, err := model.GetSystemTaskByTaskID(rebuild.TaskID)
		return err == nil && stored != nil && stored.Status == model.SystemTaskStatusFailed
	}, 2*time.Second, 20*time.Millisecond)
	stored, err := model.GetSystemTaskByTaskID(rebuild.TaskID)
	require.NoError(t, err)
	assert.Contains(t, stored.Result, `"pause_reason":"outside_quiet_window"`)
	assert.Contains(t, stored.Result, `"next_start_date":"`+day+`"`)
	reload, err := model.GetSystemTaskByTaskID(pending.TaskID)
	require.NoError(t, err)
	assert.Equal(t, model.SystemTaskStatusPending, reload.Status)
}

type stubSystemTaskRunResult struct {
	taskID   string
	taskType string
	err      error
}

func (h *stubScheduledHandler) Type() string { return h.taskType }

func (h *stubScheduledHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	if h.onRun != nil {
		h.onRun(ctx, task, runnerID)
	}
}

func (h *stubScheduledHandler) Enabled() bool           { return h.enabled }
func (h *stubScheduledHandler) Interval() time.Duration { return h.interval }
func (h *stubScheduledHandler) NewPayload() any         { return nil }

func countSystemTasks(t *testing.T, taskType string) int64 {
	t.Helper()
	var count int64
	require.NoError(t, model.DB.Model(&model.SystemTask{}).Where("type = ?", taskType).Count(&count).Error)
	return count
}

func TestSystemTaskSchedulerCreatesWhenDueAndDedups(t *testing.T) {
	truncate(t)

	handler := &stubScheduledHandler{taskType: "test_scheduled", enabled: true, interval: time.Minute}
	withSystemTaskRegistry(t, handler)

	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType))

	// An active (pending) row already exists, so a second pass must not create
	// another row.
	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType))

	// Finish the run; with a fresh updated_at the next run is not due yet.
	latest, err := model.GetLatestSystemTask(handler.taskType)
	require.NoError(t, err)
	require.NotNil(t, latest)
	_, claimed, err := model.ClaimSystemTask(latest.ID, handler.taskType, "runner-a", common.GetTimestamp()+60)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, model.FinishSystemTask(latest.TaskID, "runner-a", model.SystemTaskStatusSucceeded, nil, ""))

	runSystemTaskScheduler()
	require.Equal(t, int64(1), countSystemTasks(t, handler.taskType))

	// Backdate the finished row beyond the interval -> the job becomes due again.
	require.NoError(t, model.DB.Model(&model.SystemTask{}).
		Where("task_id = ?", latest.TaskID).
		Update("updated_at", common.GetTimestamp()-120).Error)

	runSystemTaskScheduler()
	require.Equal(t, int64(2), countSystemTasks(t, handler.taskType))
}

func TestSystemTaskSchedulerSkipsDisabled(t *testing.T) {
	truncate(t)

	handler := &stubScheduledHandler{taskType: "test_disabled", enabled: false, interval: time.Minute}
	withSystemTaskRegistry(t, handler)

	runSystemTaskScheduler()
	assert.Equal(t, int64(0), countSystemTasks(t, handler.taskType))
}

func TestSystemTaskClaimPassDispatchesByType(t *testing.T) {
	truncate(t)

	ran := make(chan stubSystemTaskRunResult, 1)
	handler := &stubScheduledHandler{
		taskType: "test_dispatch",
		enabled:  true,
		interval: time.Minute,
		onRun: func(_ context.Context, task *model.SystemTask, runnerID string) {
			ran <- stubSystemTaskRunResult{
				taskType: task.Type,
				err:      model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, nil, ""),
			}
		},
	}
	withSystemTaskRegistry(t, handler)

	_, err := model.CreateSystemTask(handler.taskType, nil, nil)
	require.NoError(t, err)

	runSystemTaskClaimPass("runner-dispatch")

	select {
	case got := <-ran:
		require.NoError(t, got.err)
		assert.Equal(t, handler.taskType, got.taskType)
	case <-time.After(2 * time.Second):
		t.Fatal("claimed task was not dispatched to its handler")
	}

	require.Eventually(t, func() bool {
		latest, err := model.GetLatestSystemTask(handler.taskType)
		return err == nil && latest != nil && latest.Status == model.SystemTaskStatusSucceeded
	}, 2*time.Second, 20*time.Millisecond)
}

func TestSystemTaskClaimPassDispatchesEarliestPendingByType(t *testing.T) {
	truncate(t)

	ran := make(chan stubSystemTaskRunResult, 2)
	handlerA := &stubScheduledHandler{
		taskType: "test_dispatch_a",
		enabled:  true,
		interval: time.Minute,
		onRun: func(_ context.Context, task *model.SystemTask, runnerID string) {
			ran <- stubSystemTaskRunResult{
				taskID: task.TaskID,
				err:    model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, nil, ""),
			}
		},
	}
	handlerB := &stubScheduledHandler{
		taskType: "test_dispatch_b",
		enabled:  true,
		interval: time.Minute,
		onRun: func(_ context.Context, task *model.SystemTask, runnerID string) {
			ran <- stubSystemTaskRunResult{
				taskID: task.TaskID,
				err:    model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, nil, ""),
			}
		},
	}
	withSystemTaskRegistry(t, handlerA, handlerB)

	firstA, err := model.CreateSystemTask(handlerA.taskType, nil, nil)
	require.NoError(t, err)
	secondTaskID, err := model.GenerateSystemTaskID()
	require.NoError(t, err)
	secondA := &model.SystemTask{
		TaskID: secondTaskID,
		Type:   handlerA.taskType,
		Status: model.SystemTaskStatusPending,
	}
	require.NoError(t, model.DB.Create(secondA).Error)
	firstB, err := model.CreateSystemTask(handlerB.taskType, nil, nil)
	require.NoError(t, err)

	runSystemTaskClaimPass("runner-dispatch")

	got := map[string]bool{}
	for range 2 {
		select {
		case result := <-ran:
			require.NoError(t, result.err)
			got[result.taskID] = true
		case <-time.After(2 * time.Second):
			t.Fatal("claimed tasks were not dispatched to their handlers")
		}
	}

	assert.True(t, got[firstA.TaskID])
	assert.True(t, got[firstB.TaskID])
	assert.False(t, got[secondA.TaskID])

	require.Eventually(t, func() bool {
		reloaded, err := model.GetSystemTaskByTaskID(secondA.TaskID)
		return err == nil && reloaded != nil && reloaded.Status == model.SystemTaskStatusPending
	}, 2*time.Second, 20*time.Millisecond)
}

func TestEnqueueSystemTaskReportsCreatedAndExistingActive(t *testing.T) {
	truncate(t)

	first, created, err := EnqueueSystemTask("test_enqueue", map[string]bool{"manual": true})
	require.NoError(t, err)
	require.True(t, created)
	require.NotNil(t, first)

	existing, created, err := EnqueueSystemTask("test_enqueue", nil)
	require.NoError(t, err)
	require.False(t, created)
	require.NotNil(t, existing)
	assert.Equal(t, first.TaskID, existing.TaskID)

	_, claimed, err := model.ClaimSystemTask(first.ID, first.Type, "runner-a", common.GetTimestamp()+60)
	require.NoError(t, err)
	require.True(t, claimed)
	require.NoError(t, model.FinishSystemTask(first.TaskID, "runner-a", model.SystemTaskStatusSucceeded, nil, ""))

	second, created, err := EnqueueSystemTask("test_enqueue", nil)
	require.NoError(t, err)
	require.True(t, created)
	require.NotNil(t, second)
	assert.NotEqual(t, first.TaskID, second.TaskID)
}
