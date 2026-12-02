package model

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestReportingTokenStatistics(t *testing.T) {
	for _, tc := range []struct {
		name               string
		prompt, completion int
		public             map[string]any
		admin              map[string]any
		want               TokenStatistics
	}{
		{"conversion alone", 10, 2, map[string]any{
			"request_conversion": []string{"Claude Messages"}, "cache_tokens": 100,
		}, nil, TokenStatistics{Input: 10, Output: 2, Total: 12}},
		{"OpenAI cache already included", 100, 2, map[string]any{
			"usage_semantic": "openai", "cache_tokens": 90,
		}, nil, TokenStatistics{Input: 100, Output: 2, Total: 102, Version: 1}},
		{"Anthropic read and overlapping writes", 10, 2, map[string]any{
			"usage_semantic": "anthropic", "cache_tokens": 90, "cache_write_tokens": 30,
			"cache_creation_tokens_5m": 10, "cache_creation_tokens_1h": 20,
		}, nil, TokenStatistics{Input: 130, Output: 2, Total: 132, Version: 1}},
		{"estimated canonical usage", 10, 2, map[string]any{
			"cache_tokens": 100, "usage_estimated": true,
		}, map[string]any{"usage_billing_path": "billing-usage-anthropic-estimated"},
			TokenStatistics{Input: 110, Output: 2, Total: 112, Version: 1, Estimated: true}},
		{"estimated but unknown", 10, 2, map[string]any{
			"usage_estimated": true,
		}, nil, TokenStatistics{Input: 10, Output: 2, Total: 12, Estimated: true}},
		{"explicit zero even with cache", 10, 2, map[string]any{
			"input_tokens_total": 0, "cache_tokens": 100, "usage_semantic": "anthropic",
		}, nil, TokenStatistics{Output: 2, Total: 2, Version: 1}},
		{"malformed known field", 10, 2, map[string]any{
			"input_tokens_total": 150, "usage_estimated": "true",
		}, nil, TokenStatistics{Input: 10, Output: 2, Total: 12}},
		{"overflow keeps recorded counters", 10, 2, map[string]any{
			"usage_semantic": "anthropic", "cache_tokens": int64(math.MaxInt64),
		}, nil, TokenStatistics{Input: 10, Output: 2, Total: 12}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := NewLogOther()
			for key, value := range tc.public {
				other.SetPublic(key, value)
			}
			for key, value := range tc.admin {
				other.SetAdmin(key, value)
			}
			log := Log{PromptTokens: tc.prompt, CompletionTokens: tc.completion, Other: other.JSONString()}
			assert.Equal(t, tc.want, log.TokenUsageStatistics())
			live := calculateTokenStatistics(tc.prompt, tc.completion, dashboardMetadataFromLogOther(other))
			assert.Equal(t, tc.want, live, "live dashboard and persisted-log reports must agree")
		})
	}
}

func TestDashboardTokenBackfillDatabaseMatrix(t *testing.T) {
	for _, engine := range []common.DatabaseType{common.DatabaseTypeSQLite, common.DatabaseTypeMySQL, common.DatabaseTypePostgreSQL} {
		t.Run(string(engine), func(t *testing.T) {
			open := func(label string) *gorm.DB {
				var driver gorm.Dialector
				switch engine {
				case common.DatabaseTypeSQLite:
					driver = sqlite.Open(filepath.Join(t.TempDir(), label+".db"))
				case common.DatabaseTypeMySQL:
					dsn := os.Getenv("TEST_DASHBOARD_BACKFILL_MYSQL_" + label + "_DSN")
					if dsn == "" {
						t.Skip("isolated MySQL fixture not configured")
					}
					driver = mysql.Open(dsn)
				case common.DatabaseTypePostgreSQL:
					dsn := os.Getenv("TEST_DASHBOARD_BACKFILL_POSTGRES_" + label + "_DSN")
					if dsn == "" {
						t.Skip("isolated PostgreSQL fixture not configured")
					}
					driver = postgres.Open(dsn)
				}
				db, err := gorm.Open(driver, &gorm.Config{})
				require.NoError(t, err)
				sqlDB, err := db.DB()
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
				return db
			}
			main, logs := open("MAIN"), open("LOG")
			for _, table := range []any{&QuotaData{}, &DashboardTokenCorrection{}, &DashboardTokenBackfillState{}, &DashboardRebuiltQuotaData{}, &DashboardRebuiltQuotaHour{}} {
				require.False(t, main.Migrator().HasTable(table), "use empty, isolated test databases")
			}
			require.False(t, logs.Migrator().HasTable(&Log{}))
			originalDB, originalLog := DB, LOG_DB
			originalMain, originalLogType := common.MainDatabaseType(), common.LogDatabaseType()
			DB, LOG_DB = main, logs
			common.SetDatabaseTypes(engine, engine)
			t.Cleanup(func() {
				DB, LOG_DB = originalDB, originalLog
				common.SetDatabaseTypes(originalMain, originalLogType)
			})
			t.Setenv("DASHBOARD_TOKEN_BACKFILL_START", "")
			if engine == common.DatabaseTypeSQLite {
				var version string
				require.NoError(t, main.Raw("select sqlite_version()").Scan(&version).Error)
				t.Log(version)
			} else {
				var version string
				require.NoError(t, main.Raw("select version()").Scan(&version).Error)
				t.Log(version)
			}
			require.NoError(t, main.AutoMigrate(&QuotaData{}, &Token{}, &Channel{}))
			require.NoError(t, logs.AutoMigrate(&Log{}))
			const hour = int64(time.Hour / time.Second)
			const older = int64(1788192000)
			const recent = older + hour
			const end = recent + hour
			buckets := []QuotaData{
				{UserID: 1, Username: "oct", ModelName: "known", CreatedAt: recent, Count: 2, Quota: 35, TokenUsed: 19},
				{UserID: 1, Username: "oct", ModelName: "filtered", CreatedAt: recent, UseGroup: "vip", ChannelID: 15, NodeName: "a", Count: 1, Quota: 15, TokenUsed: 12},
				{UserID: 1, Username: "oct", ModelName: "filtered", CreatedAt: recent, UseGroup: "vip", ChannelID: 15, NodeName: "b", Count: 1, Quota: 15, TokenUsed: 12},
				{UserID: 1, Username: "oct", ModelName: "purged", CreatedAt: recent, Count: 2, Quota: 40, TokenUsed: 12},
				{UserID: 1, Username: "oct", ModelName: "paged", CreatedAt: older, Count: 1001, Quota: 1001, TokenUsed: 2002},
				{UserID: 1, Username: "oct", ModelName: "open-hour", CreatedAt: end, Count: 1, Quota: 15, TokenUsed: 12},
			}
			require.NoError(t, main.Create(&buckets).Error)
			const known = `{"usage_semantic":"anthropic","cache_tokens":90,"cache_creation_tokens":10,"cache_creation_tokens_5m":4,"cache_creation_tokens_1h":6}`
			const ambiguous = `{"request_conversion":["Claude Messages"],"cache_tokens":100}`
			rows := []Log{
				{Type: 2, UserId: 1, Username: "oct", ModelName: "known", CreatedAt: recent + 30, Group: "v", ChannelId: 15, PromptTokens: 10, CompletionTokens: 2, Quota: 15, Other: known},
				{Type: 2, UserId: 1, Username: "oct", ModelName: "known", CreatedAt: recent + 31, PromptTokens: 3, CompletionTokens: 4, Quota: 20, Other: ambiguous},
				{Type: 5, UserId: 1, Username: "oct", ModelName: "known", CreatedAt: recent + 32, PromptTokens: 1000, Quota: 1000, Other: known},
				{Type: 2, UserId: 1, Username: "oct", ModelName: "filtered", CreatedAt: recent + 36, Group: "vip", ChannelId: 15, PromptTokens: 10, CompletionTokens: 2, Quota: 15, Other: known},
				{Type: 2, UserId: 1, Username: "oct", ModelName: "filtered", CreatedAt: recent + 37, Group: "vip", ChannelId: 15, PromptTokens: 10, CompletionTokens: 2, Quota: 15, Other: known},
				{Type: 2, UserId: 1, Username: "oct", ModelName: "purged", CreatedAt: recent + 38, PromptTokens: 5, CompletionTokens: 1, Quota: 20, Other: known},
				{Type: 2, UserId: 1, Username: "oct", ModelName: "open-hour", CreatedAt: end, PromptTokens: 10, CompletionTokens: 2, Quota: 15, Other: known},
			}
			for range 1001 {
				rows = append(rows, Log{Type: 2, UserId: 1, Username: "oct", ModelName: "paged", CreatedAt: older, PromptTokens: 1, CompletionTokens: 1, Quota: 1,
					Other: `{"usage_semantic":"anthropic","cache_tokens":1}`})
			}
			require.NoError(t, logs.CreateInBatches(&rows, 100).Error)
			for range 2 {
				require.NoError(t, main.AutoMigrate(&QuotaData{}, &DashboardTokenCorrection{}, &DashboardTokenBackfillState{}, &DashboardRebuiltQuotaData{}, &DashboardRebuiltQuotaHour{}, &SystemTask{}, &SystemTaskLock{}))
				require.True(t, main.Migrator().HasIndex(&QuotaData{}, "idx_qdt_created_at"))
			}
			assertDashboardTokenTotals := func(known, paged int) {
				t.Helper()
				dashboard, err := GetQuotaDataByUserId(1, older, end)
				require.NoError(t, err)
				totals := make(map[string]int)
				for _, bucket := range dashboard {
					totals[bucket.ModelName] = bucket.TokenUsed
				}
				assert.Equal(t, map[string]int{"known": known, "filtered": 24, "purged": 12, "paged": paged, "open-hour": 12}, totals)
			}
			assertDashboardTokenTotals(19, 2002)
			result, err := RunDashboardTokenBackfill(t.Context(), older, end, nil)
			require.NoError(t, err)
			assert.Equal(t, DashboardTokenBackfillResult{Hour: recent, UpdatedBuckets: 1, UnmatchedBuckets: 3, UnverifiedLogs: 1}, result)
			assertDashboardTokenTotals(119, 2002)
			checks := 0
			result, err = RunDashboardTokenBackfill(t.Context(), older, end+hour, func(context.Context) string {
				checks++
				if checks >= 3 {
					return "log_rate_high"
				}
				return ""
			})
			require.NoError(t, err)
			assert.Equal(t, DashboardTokenBackfillResult{Hour: older, PauseReason: "log_rate_high"}, result)
			assertDashboardTokenTotals(119, 2002)
			var pausedState DashboardTokenBackfillState
			require.NoError(t, main.First(&pausedState, "start_hour = ?", older).Error)
			assert.EqualValues(t, recent, pausedState.NextBefore)
			latestLogID, err := DashboardBackfillLatestLogID(t.Context())
			require.NoError(t, err)
			assert.EqualValues(t, len(rows), latestLogID)
			result, err = RunDashboardTokenBackfill(t.Context(), older, end+hour, nil)
			require.NoError(t, err)
			assert.Equal(t, DashboardTokenBackfillResult{Hour: older, UpdatedBuckets: 1}, result)
			result, err = RunDashboardTokenBackfill(t.Context(), older, end+hour, nil)
			require.NoError(t, err)
			assert.True(t, result.Done)
			assertDashboardTokenTotals(119, 3003)
			var original []QuotaData
			require.NoError(t, main.Order("id").Find(&original).Error)
			assert.Equal(t, buckets, original)
			var rawCount int64
			require.NoError(t, logs.Model(&Log{}).Count(&rawCount).Error)
			assert.EqualValues(t, len(rows), rawCount)
			// A late legacy write invalidates only its own old correction.
			require.NoError(t, main.Model(&QuotaData{}).Where("id = ?", buckets[0].Id).
				Updates(map[string]any{"count": 3, "quota": 40, "token_used": 21}).Error)
			assertDashboardTokenTotals(21, 3003)
			t.Run("manual repair keeps originals and rejects changed or partial sources", testDashboardHourlyRebuild)
		})
	}
}

func testDashboardHourlyRebuild(t *testing.T) {
	const hour = int64(time.Hour / time.Second)
	closed := time.Now().Truncate(time.Hour).Add(-48 * time.Hour).Unix()
	incomplete := closed - hour
	original := []QuotaData{
		{UserID: 12, Username: "mixed", ModelName: "model-a", CreatedAt: closed, UseGroup: "vip", ChannelID: 15, NodeName: "old", Count: 1, Quota: 15, TokenUsed: 12},
		{UserID: 12, Username: "mixed", ModelName: "model-a", CreatedAt: closed, UseGroup: "vip", ChannelID: 15, NodeName: "new", Count: 1, Quota: 15, TokenUsed: 12, VerifiedCount: 1, VerifiedRawTokens: 12, VerifiedTotalTokens: 112},
		{UserID: 12, Username: "mixed", ModelName: "model-a", CreatedAt: incomplete, UseGroup: "vip", ChannelID: 15, NodeName: "old", Count: 2, Quota: 30, TokenUsed: 24},
	}
	require.NoError(t, DB.Create(&original).Error)
	usage := Log{Type: LogTypeConsume, UserId: 12, Username: "mixed", ModelName: "model-a", Group: "vip", ChannelId: 15,
		PromptTokens: 10, CompletionTokens: 2, Quota: 15, Other: `{"usage_semantic":"anthropic","cache_tokens":100}`}
	logs := []Log{usage, usage, usage, usage}
	logs[0].CreatedAt, logs[1].CreatedAt, logs[2].CreatedAt, logs[3].CreatedAt = closed+1, closed+2, closed+3, incomplete+1
	logs[2].ModelName = "model-b"
	logs[2].Other = "{}"
	require.NoError(t, LOG_DB.Create(&logs).Error)
	cutoff, err := DashboardBackfillLatestLogID(t.Context())
	require.NoError(t, err)
	task, err := CreateSystemTask("dashboard_token_backfill", nil, nil)
	require.NoError(t, err)
	_, claimed, err := ClaimSystemTask(task.ID, task.Type, "rebuild-test", common.GetTimestamp()+600)
	require.NoError(t, err)
	require.True(t, claimed)
	assertDashboard := func(start int64, want map[string]int64) {
		t.Helper()
		tokens := map[string]int64{}
		rows, err := GetAllQuotaDates(start, start, "")
		require.NoError(t, err)
		for _, row := range rows {
			tokens[row.ModelName] = int64(row.TokenUsed)
		}
		assert.Equal(t, want, tokens)
	}
	partial, err := RebuildDashboardUsageHour(t.Context(), incomplete, cutoff, task.TaskID, "rebuild-test", nil)
	require.NoError(t, err)
	assert.Equal(t, "source_does_not_cover_existing_usage", partial.SkippedReason)
	assertDashboard(incomplete, map[string]int64{"model-a": 24})
	paused, err := RebuildDashboardUsageHour(t.Context(), closed, cutoff, task.TaskID, "rebuild-test", func(context.Context) string { return "log_rate_high" })
	require.NoError(t, err)
	assert.Equal(t, "log_rate_high", paused.PauseReason)
	assertDashboard(closed, map[string]int64{"model-a": 124})
	_, err = RebuildDashboardUsageHour(t.Context(), closed, cutoff, task.TaskID, "wrong-runner", nil)
	require.ErrorIs(t, err, ErrSystemTaskLockLost)
	for range 2 {
		rebuilt, err := RebuildDashboardUsageHour(t.Context(), closed, cutoff, task.TaskID, "rebuild-test", nil)
		require.NoError(t, err)
		assert.Equal(t, 2, rebuilt.RebuiltBuckets)
		assertDashboard(closed, map[string]int64{"model-a": 224, "model-b": 12})
	}
	mixed, err := GetQuotaDataByUserId(12, incomplete, closed)
	require.NoError(t, err)
	require.Len(t, mixed, 3)
	for _, row := range mixed {
		switch {
		case row.CreatedAt == incomplete:
			assert.Equal(t, 24, row.TokenUsed)
			assert.Equal(t, 2, row.LegacyCount)
		case row.ModelName == "model-a":
			assert.Equal(t, 224, row.TokenUsed)
			assert.Zero(t, row.LegacyCount)
		default:
			assert.Equal(t, 12, row.TokenUsed)
			assert.Equal(t, 1, row.LegacyCount)
		}
	}
	var stored []QuotaData
	require.NoError(t, DB.Where("user_id = ?", 12).Order("id").Find(&stored).Error)
	assert.Equal(t, original, stored)
	flow, err := GetFlowQuotaData(closed, closed, "mixed", 12, common.RoleRootUser)
	require.NoError(t, err)
	require.Len(t, flow, 2)
	for _, row := range flow {
		assert.Empty(t, row.NodeName)
		if row.ModelName == "model-a" {
			assert.Equal(t, 1, row.TokenUsageVersion)
			assert.Zero(t, row.LegacyCount)
		} else {
			assert.Zero(t, row.TokenUsageVersion)
			assert.Equal(t, 1, row.LegacyCount)
		}
	}
	usage.CreatedAt = closed + 4
	require.NoError(t, LOG_DB.Create(&usage).Error)
	changed, err := RebuildDashboardUsageHour(t.Context(), closed, cutoff, task.TaskID, "rebuild-test", nil)
	require.NoError(t, err)
	assert.Equal(t, "logs_changed_after_cutoff", changed.SkippedReason)
	// A late old-writer flush is visible even after publishing replacements.
	require.NoError(t, DB.Model(&QuotaData{}).Where("id = ?", original[0].Id).
		Updates(map[string]any{"count": 2, "quota": 30, "token_used": 24}).Error)
	assertDashboard(closed, map[string]int64{"model-a": 136})
	cutoff, err = DashboardBackfillLatestLogID(t.Context())
	require.NoError(t, err)
	_, err = RebuildDashboardUsageHour(t.Context(), closed, cutoff, task.TaskID, "rebuild-test", nil)
	require.NoError(t, err)
	assertDashboard(closed, map[string]int64{"model-a": 336, "model-b": 12})
	require.NoError(t, FinishSystemTask(task.TaskID, "rebuild-test", SystemTaskStatusSucceeded, nil, ""))
}
