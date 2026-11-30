package controller

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestDashboardTokenBackfillRequestRequiresClosedCompleteHours(t *testing.T) {
	db, _ := newAuditTestDatabase(t, "sqlite", "")
	useLogExportDatabases(t, db, db, common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	t.Setenv("DASHBOARD_TOKEN_BACKFILL_START", "2026-08-01")
	require.NoError(t, db.AutoMigrate(&model.Log{}, &model.SystemTask{}))
	end := time.Now().Truncate(time.Hour).Add(-48 * time.Hour).Unix()
	start := end - 3600
	log := model.Log{CreatedAt: start + 10, Type: model.LogTypeConsume, RequestId: "rebuild-api-fixture"}
	require.NoError(t, db.Create(&log).Error)
	request := func(start, end int64, complete bool) (int, map[string]any) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		body := fmt.Sprintf(`{"start_timestamp":%d,"end_timestamp":%d,"source_complete":%t}`, start, end, complete)
		c.Request = httptest.NewRequest(http.MethodPost, "/api/system-task/dashboard-token-backfill", strings.NewReader(body))
		CreateDashboardTokenBackfillSystemTask(c)
		var envelope map[string]any
		require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &envelope))
		return recorder.Code, envelope
	}
	_, rejected := request(start, end, false)
	assert.Equal(t, false, rejected["success"])
	_, rejected = request(start+1, end, true)
	assert.Equal(t, false, rejected["success"])
	_, rejected = request(start, time.Now().Truncate(time.Hour).Unix(), true)
	assert.Equal(t, false, rejected["success"])
	code, accepted := request(start, end, true)
	assert.Equal(t, http.StatusOK, code)
	require.Equal(t, true, accepted["success"])
	var task model.SystemTask
	require.NoError(t, db.First(&task).Error)
	var payload struct {
		StartTimestamp int64 `json:"start_timestamp"`
		EndTimestamp   int64 `json:"end_timestamp"`
		LogHighWater   int64 `json:"log_high_water"`
	}
	require.NoError(t, common.UnmarshalJsonStr(task.Payload, &payload))
	assert.Equal(t, start, payload.StartTimestamp)
	assert.Equal(t, end, payload.EndTimestamp)
	assert.EqualValues(t, log.Id, payload.LogHighWater)
	code, busy := request(start, end, true)
	assert.Equal(t, http.StatusConflict, code)
	assert.Equal(t, false, busy["success"])
}

func TestSystemTaskListFiltersAndPaginationResponse(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	previousDB := model.DB
	model.DB = db
	t.Cleanup(func() {
		model.DB = previousDB
		require.NoError(t, sqlDB.Close())
	})
	require.NoError(t, db.AutoMigrate(&model.SystemTask{}))
	require.NoError(t, db.Create(&[]model.SystemTask{
		{TaskID: "older", Type: model.SystemTaskTypeModelUpdate, Status: model.SystemTaskStatusFailed},
		{TaskID: "newer", Type: model.SystemTaskTypeModelUpdate, Status: model.SystemTaskStatusFailed},
		{TaskID: "other-status", Type: model.SystemTaskTypeModelUpdate, Status: model.SystemTaskStatusSucceeded},
		{TaskID: "other-type", Type: model.SystemTaskTypeChannelTest, Status: model.SystemTaskStatusFailed},
	}).Error)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodGet, "/api/system-task/list?scope=history&type=model_update&status=failed&offset=1&limit=1", nil)
	ListSystemTasks(c)
	require.Equal(t, http.StatusOK, recorder.Code)
	var response struct {
		Success bool                       `json:"success"`
		Total   int64                      `json:"total"`
		Data    []model.SystemTaskResponse `json:"data"`
	}
	require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
	assert.True(t, response.Success)
	assert.EqualValues(t, 2, response.Total)
	require.Len(t, response.Data, 1)
	assert.Equal(t, "older", response.Data[0].TaskID)
}

func TestSystemTaskInvalidFiltersAreRejected(t *testing.T) {
	for _, tc := range []struct {
		query   string
		handler gin.HandlerFunc
	}{
		{"?scope=invalid", ListSystemTasks},
		{"?status=unknown", ListSystemTasks},
		{"?offset=-1", ListSystemTasks},
		{"?limit=invalid", ListSystemTasks},
		{"?status=unknown", DeleteSystemTaskHistory},
		{"?scope=invalid", DeleteSystemTaskHistory},
	} {
		t.Run(tc.query, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodGet, "/"+tc.query, nil)
			tc.handler(c)
			assert.Equal(t, http.StatusBadRequest, recorder.Code)
			assert.JSONEq(t, `{"success":false,"message":"invalid system task filters"}`, recorder.Body.String())
		})
	}
}
