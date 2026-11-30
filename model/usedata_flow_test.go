package model

import (
	"bufio"
	"context"
	"fmt"
	"github.com/stretchr/testify/assert"
	"gorm.io/gorm"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/require"
)

func seedFlowQuotaData(t *testing.T, quotaData QuotaData) {
	t.Helper()
	require.NoError(t, DB.Create(&quotaData).Error)
}

func seedFlowLookupData(t *testing.T) {
	t.Helper()
	require.NoError(t, DB.Create(&Channel{Id: 1, Name: "east"}).Error)
	require.NoError(t, DB.Create(&Channel{Id: 2, Name: "west"}).Error)
	require.NoError(t, DB.Create(&Token{Id: 11, UserId: 1, Key: "sk-primary", Name: "primary"}).Error)
	require.NoError(t, DB.Create(&Token{Id: 22, UserId: 2, Key: "sk-backup", Name: "backup"}).Error)
	require.NoError(t, DB.Delete(&Token{Id: 11}).Error)
}

func TestGetFlowQuotaDataUsesQuotaDataRoleSpecificDimensions(t *testing.T) {
	truncateTables(t)
	seedFlowLookupData(t)

	seedFlowQuotaData(t, QuotaData{
		UserID:    1,
		Username:  "alice",
		NodeName:  "node-a",
		TokenID:   11,
		UseGroup:  "vip",
		ModelName: "gpt-a",
		ChannelID: 1,
		CreatedAt: 1000,
		Count:     2,
		Quota:     100,
		TokenUsed: 40,
	})
	seedFlowQuotaData(t, QuotaData{
		UserID:    1,
		Username:  "alice",
		NodeName:  "node-a",
		TokenID:   11,
		UseGroup:  "vip",
		ModelName: "gpt-a",
		ChannelID: 1,
		CreatedAt: 1100,
		Count:     1,
		Quota:     50,
		TokenUsed: 20,
	})
	seedFlowQuotaData(t, QuotaData{
		UserID:    1,
		Username:  "alice",
		NodeName:  "node-a",
		TokenID:   11,
		UseGroup:  "vip",
		ModelName: "gpt-a",
		ChannelID: 2,
		CreatedAt: 1200,
		Count:     1,
		Quota:     25,
		TokenUsed: 10,
	})
	seedFlowQuotaData(t, QuotaData{
		UserID:    2,
		Username:  "bob",
		NodeName:  "node-b",
		TokenID:   22,
		UseGroup:  "default",
		ModelName: "gpt-b",
		ChannelID: 1,
		CreatedAt: 1300,
		Count:     3,
		Quota:     70,
		TokenUsed: 30,
	})
	seedFlowQuotaData(t, QuotaData{
		UserID:    1,
		Username:  "alice",
		ModelName: "legacy",
		CreatedAt: 1400,
		Count:     99,
		Quota:     999,
		TokenUsed: 999,
	})

	rootRows, err := GetFlowQuotaData(900, 2000, "", 0, common.RoleRootUser)
	require.NoError(t, err)
	require.Len(t, rootRows, 3)
	// Token 11 was soft-deleted, so its name is intentionally left empty for the
	// frontend to render a localized "deleted (id)" label instead.
	require.Equal(t, FlowQuotaData{
		LegacyCount: 3,
		UserID:      1,
		Username:    "alice",
		NodeName:    "node-a",
		TokenID:     11,
		TokenName:   "",
		UseGroup:    "vip",
		ChannelID:   1,
		ChannelName: "east",
		ModelName:   "gpt-a",
		TokenUsed:   60,
		Count:       3,
		Quota:       150,
	}, *rootRows[0])
	// A token that still exists resolves to its current name.
	require.Equal(t, 22, rootRows[1].TokenID)
	require.Equal(t, "backup", rootRows[1].TokenName)

	adminRows, err := GetFlowQuotaData(900, 2000, "alice", 0, common.RoleAdminUser)
	require.NoError(t, err)
	require.Len(t, adminRows, 2)
	require.Equal(t, 0, adminRows[0].TokenID)
	require.Empty(t, adminRows[0].TokenName)
	require.Empty(t, adminRows[0].NodeName)
	require.Equal(t, "alice", adminRows[0].Username)
	require.Equal(t, "vip", adminRows[0].UseGroup)
	require.Equal(t, "east", adminRows[0].ChannelName)
	require.Equal(t, 150, adminRows[0].Quota)

	selfRows, err := GetFlowQuotaData(900, 2000, "", 1, common.RoleCommonUser)
	require.NoError(t, err)
	require.Len(t, selfRows, 1)
	require.Empty(t, selfRows[0].Username)
	require.Equal(t, 0, selfRows[0].ChannelID)
	require.Empty(t, selfRows[0].ChannelName)
	require.Empty(t, selfRows[0].TokenName)
	require.Equal(t, "vip", selfRows[0].UseGroup)
	require.Equal(t, 175, selfRows[0].Quota)
}

func TestLogQuotaDataSplitsRowsByUseGroupTokenChannelAndNode(t *testing.T) {
	truncateTables(t)
	CacheQuotaDataLock.Lock()
	CacheQuotaData = make(map[string]*QuotaData)
	CacheQuotaDataLock.Unlock()

	LogQuotaData(QuotaDataLogParams{
		UserID:    1,
		Username:  "alice",
		ModelName: "gpt-a",
		CreatedAt: 3661,
		UseGroup:  "vip",
		TokenID:   11,
		ChannelID: 1,
		NodeName:  "node-a",
		Quota:     100,
		TokenUsed: 40,
	})
	LogQuotaData(QuotaDataLogParams{
		UserID:    1,
		Username:  "alice",
		ModelName: "gpt-a",
		CreatedAt: 3700,
		UseGroup:  "vip",
		TokenID:   11,
		ChannelID: 1,
		NodeName:  "node-a",
		Quota:     50,
		TokenUsed: 20,
	})
	LogQuotaData(QuotaDataLogParams{
		UserID:    1,
		Username:  "alice",
		ModelName: "gpt-a",
		CreatedAt: 3700,
		UseGroup:  "default",
		TokenID:   11,
		ChannelID: 1,
		NodeName:  "node-a",
		Quota:     25,
		TokenUsed: 10,
	})

	SaveQuotaDataCache()

	var rows []QuotaData
	require.NoError(t, DB.Order("quota DESC").Find(&rows).Error)
	require.Len(t, rows, 2)
	require.Equal(t, int64(3600), rows[0].CreatedAt)
	require.Equal(t, "vip", rows[0].UseGroup)
	require.Equal(t, 11, rows[0].TokenID)
	require.Equal(t, 1, rows[0].ChannelID)
	require.Equal(t, "node-a", rows[0].NodeName)
	require.Equal(t, 2, rows[0].Count)
	require.Equal(t, 150, rows[0].Quota)
	require.Equal(t, 60, rows[0].TokenUsed)
	require.Equal(t, "default", rows[1].UseGroup)
	require.Equal(t, 25, rows[1].Quota)
}

func TestTokenUsageStatistics(t *testing.T) {
	for _, tc := range []struct {
		name               string
		prompt, completion int
		other              string
		total              int64
		version            int
		estimated          bool
	}{
		{"openai overlapping cache", 87992, 285, `{"usage_semantic":"openai","cache_tokens":86208,"image_cache_tokens":80000,"cache_creation_tokens":100}`, 88277, 1, false},
		{"anthropic", 155, 142, `{"usage_semantic":"anthropic","cache_tokens":213632}`, 213929, 1, false},
		{"write aggregate and split", 10, 2, `{"usage_semantic":"anthropic","cache_tokens":30,"cache_creation_tokens":100,"cache_creation_tokens_5m":40,"cache_creation_tokens_1h":60,"cache_write_tokens":100}`, 142, 1, false},
		{"partial write split", 10, 2, `{"usage_semantic":"anthropic","cache_tokens":30,"cache_creation_tokens":100,"cache_creation_tokens_5m":40}`, 142, 1, false},
		{"split only", 10, 2, `{"usage_semantic":"anthropic","cache_tokens":0,"cache_creation_tokens_5m":40,"cache_creation_tokens_1h":60}`, 112, 1, false},
		{"explicit zero", 10, 2, `{"input_tokens_total":0,"usage_semantic":"anthropic","cache_tokens":100}`, 2, 1, false},
		{"explicit total", 10, 2, `{"input_tokens_total":150,"usage_semantic":"anthropic","cache_tokens":100}`, 152, 1, false},
		{"unknown", 10, 2, `{"request_path":"/v1/chat/completions","cache_tokens":100}`, 12, 0, false},
		{"legacy claude flag", 10, 2, `{"claude":true,"cache_tokens":100}`, 12, 0, false},
		{"conversion final openai remains ambiguous", 10, 2, `{"request_conversion":["Claude Messages","OpenAI Compatible"],"cache_tokens":9}`, 12, 0, false},
		{"conversion final anthropic remains ambiguous", 10, 2, `{"request_conversion":["OpenAI Compatible","Claude Messages"],"cache_tokens":100}`, 12, 0, false},
		{"legacy Claude-compatible OpenAI remains unverified", 62, 95, `{"request_conversion":["OpenAI Compatible"],"cache_tokens":3544,"cache_creation_tokens_5m":586}`, 157, 0, false},
		{"proven Claude-compatible OpenAI", 62, 95, `{"usage_semantic":"anthropic","request_conversion":["OpenAI Compatible"],"cache_tokens":3544,"cache_creation_tokens_5m":586}`, 4287, 1, false},
		{"canonical billing path proves Claude", 62, 95, `{"admin_info":{"usage_billing_path":"billing-usage-anthropic"},"request_conversion":["OpenAI Compatible"],"cache_tokens":3544,"cache_creation_tokens_5m":586}`, 4287, 1, false},
		{"canonical billing path proves OpenAI", 100, 2, `{"admin_info":{"usage_billing_path":"billing-usage-openai"},"cache_tokens":90}`, 102, 1, false},
		{"canonical billing path proves Gemini", 100, 2, `{"admin_info":{"usage_billing_path":"billing-usage-gemini"},"cache_tokens":90}`, 102, 1, false},
		{"explicit estimated semantic", 10, 2, `{"usage_semantic":"anthropic","cache_tokens":0,"usage_estimated":true}`, 12, 1, true},
		{"semantic beats conversion", 10, 2, `{"usage_semantic":"anthropic","request_conversion":["OpenAI Compatible"],"cache_tokens":100}`, 112, 1, false},
		{"billing path estimated", 10, 0, `{"admin_info":{"usage_billing_path":"billing-usage-anthropic-estimated"},"cache_tokens":0}`, 10, 1, true},
		{"admin local marker", 10, 0, `{"input_tokens_total":10,"admin_info":{"local_count_tokens":true}}`, 10, 1, true},
		{"local unknown", 10, 0, `{"admin_info":{"usage_billing_path":"local"}}`, 10, 0, true},
		{"missing cache", 10, 2, `{"usage_semantic":"anthropic"}`, 12, 0, false},
		{"all zero", 0, 0, `{"usage_semantic":"anthropic","cache_tokens":0}`, 0, 1, false},
		{"negative cache", 10, 2, `{"usage_semantic":"anthropic","cache_tokens":-1}`, 12, 0, false},
		{"overflow cache", 10, 2, `{"usage_semantic":"anthropic","cache_tokens":9223372036854775807}`, 12, 0, false},
		{"explicit total overflows with output", 10, 2, `{"input_tokens_total":9223372036854775807}`, 12, 0, false},
		{"cache total overflows with output", 10, 2, `{"usage_semantic":"anthropic","cache_tokens":9223372036854775797}`, 12, 0, false},
		{"malformed", 10, 2, `{"usage_semantic":`, 12, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := Log{PromptTokens: tc.prompt, CompletionTokens: tc.completion, Quota: 5597, Other: tc.other}
			original := log
			statistics := log.TokenUsageStatistics()
			assert.Equal(t, tc.total, statistics.Total)
			assert.Equal(t, tc.version, statistics.Version)
			assert.Equal(t, tc.estimated, statistics.Estimated)
			assert.Equal(t, original, log, "reporting must not modify billing or stored usage")
			log.appendTokenStatistics()
			var exported struct {
				Statistics TokenStatistics `json:"token_statistics"`
			}
			if tc.name != "malformed" {
				require.NoError(t, common.Unmarshal([]byte(log.Other), &exported))
				assert.Equal(t, statistics, exported.Statistics)
			}
			assert.Equal(t, original.Quota, log.Quota)
		})
	}
	t.Run("November 18 mixed protocols", func(t *testing.T) {
		anthropic := Log{PromptTokens: 2238485744, CompletionTokens: 97846473, Other: `{"usage_semantic":"anthropic","cache_tokens":21154831232}`}
		estimated := Log{PromptTokens: 382858906, CompletionTokens: 1093286, Other: `{"usage_semantic":"anthropic","cache_tokens":0,"admin_info":{"usage_billing_path":"billing-usage-anthropic-estimated"}}`}
		local := Log{PromptTokens: 221019032, CompletionTokens: 511327, Other: `{"admin_info":{"usage_billing_path":"local"}}`}
		openai := Log{PromptTokens: 10921980382, CompletionTokens: 103275955, Other: `{"request_conversion":["OpenAI Compatible"],"cache_tokens":10247827712}`}
		total := anthropic.TokenUsageStatistics().Total + estimated.TokenUsageStatistics().Total + local.TokenUsageStatistics().Total + openai.TokenUsageStatistics().Total
		assert.Equal(t, int64(35121902337), total)
		assert.Equal(t, int64(13967071105), total-21154831232)
		assert.Equal(t, int64(45369730049), total+10247827712)
		assert.Zero(t, openai.TokenUsageStatistics().Version, "request conversion cannot prove historic cache inclusion")
		assert.Zero(t, local.TokenUsageStatistics().Version, "aggregate is not fully verified while local semantics remain unknown")
	})
}

func TestTokenStatisticsDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			dsn := "local"
			if dialect == "sqlite" {
				previous := common.SQLitePath
				common.SQLitePath = filepath.Join(t.TempDir(), "statistics.db")
				t.Cleanup(func() { common.SQLitePath = previous })
			} else if dialect == "mysql" {
				dsn = os.Getenv("TEST_MYSQL_DSN")
			} else {
				dsn = os.Getenv("TEST_POSTGRES_DSN")
			}
			if dsn == "" {
				t.Skip("isolated test database not configured")
			}
			t.Setenv("TOKEN_STATISTICS_TEST_DSN", dsn)
			db, _, err := chooseDB("TOKEN_STATISTICS_TEST_DSN", false)
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { _ = sqlDB.Close() })
			previousDB, previousCache := DB, CacheQuotaData
			DB, CacheQuotaData = db, make(map[string]*QuotaData)
			t.Cleanup(func() { DB, CacheQuotaData = previousDB, previousCache })
			require.NoError(t, db.Migrator().DropTable(&QuotaData{}))
			t.Cleanup(func() { _ = db.Migrator().DropTable(&QuotaData{}) })
			// Reconstruct the released schema by removing only the new column.
			require.NoError(t, db.AutoMigrate(&QuotaData{}, &QuotaDataWriterLock{}, &QuotaDataBatchReceipt{}))
			require.NoError(t, db.AutoMigrate(&QuotaData{}, &QuotaDataWriterLock{}, &QuotaDataBatchReceipt{}))
			require.NoError(t, db.Migrator().DropColumn(&QuotaData{}, "TokenUsageVersion"))
			old := QuotaData{UserID: 1, Username: "alice", ModelName: "glm-5.3-flash", CreatedAt: 3600, UseGroup: "vip", TokenUsed: 297, Count: 1, Quota: 5597}
			require.NoError(t, db.Omit("TokenUsageVersion").Create(&old).Error)
			recorder := &migrationSQLRecorder{}
			require.NoError(t, db.AutoMigrate(&QuotaData{}, &QuotaDataWriterLock{}, &QuotaDataBatchReceipt{}))
			require.NoError(t, db.Session(&gorm.Session{Logger: recorder}).AutoMigrate(&QuotaData{}))
			assert.Empty(t, recorder.schemaMutations(), "second upgrade must not alter schema")
			var preserved QuotaData
			require.NoError(t, db.First(&preserved, old.Id).Error)
			assert.Equal(t, old, preserved)
			assert.True(t, db.Migrator().HasIndex(&QuotaData{}, "idx_qdt_model_user_name"))
			params := QuotaDataLogParams{UserID: 1, Username: "alice", ModelName: old.ModelName, CreatedAt: 3601, UseGroup: "vip", TokenUsed: 213929, Quota: 100, TokenUsageVersion: 1}
			LogQuotaData(params)
			SaveQuotaDataCache()
			LogQuotaData(params)
			SaveQuotaDataCache()
			var stored []QuotaData
			require.NoError(t, db.Order("id").Find(&stored).Error)
			require.Len(t, stored, 1, "legacy writers must match exactly one row")
			assert.Equal(t, 428155, stored[0].TokenUsed)
			assert.Equal(t, old.Quota+200, stored[0].Quota)
			assert.Equal(t, 2, stored[0].VerifiedCount)
			rows, err := GetAllQuotaDates(3600, 7200, "")
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, 428155, rows[0].TokenUsed)
			assert.Equal(t, 1, rows[0].LegacyCount)
			assert.Zero(t, rows[0].TokenUsageVersion)
			assert.Equal(t, 5797, rows[0].Quota)
			// No legacy rows: the reporting API explicitly identifies v1.
			require.NoError(t, db.Delete(&preserved).Error)
			params.CreatedAt = 3602
			LogQuotaData(params)
			require.NoError(t, SaveQuotaDataCache())
			rows, err = GetAllQuotaDates(3600, 7200, "")
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, 1, rows[0].TokenUsageVersion)
			assert.Zero(t, rows[0].LegacyCount)
		})
	}
}

func TestTokenStatisticsStartupMigrationMatrix(t *testing.T) {
	for _, dialect := range []struct {
		name common.DatabaseType
		env  string
	}{
		{common.DatabaseTypeSQLite, ""},
		{common.DatabaseTypeMySQL, "TOKEN_MIGRATION_MYSQL_DSN"},
		{common.DatabaseTypePostgreSQL, "TOKEN_MIGRATION_POSTGRES_DSN"},
	} {
		t.Run(string(dialect.name), func(t *testing.T) {
			dsn := "local"
			if dialect.env != "" {
				dsn = os.Getenv(dialect.env)
				if dsn == "" {
					t.Skip("dedicated empty migration database not configured")
				}
			} else {
				previous := common.SQLitePath
				common.SQLitePath = filepath.Join(t.TempDir(), "startup.db")
				t.Cleanup(func() { common.SQLitePath = previous })
			}
			t.Setenv("TOKEN_STARTUP_TEST_DSN", dsn)
			db, _, err := chooseDB("TOKEN_STARTUP_TEST_DSN", false)
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { _ = sqlDB.Close() })
			require.False(t, db.Migrator().HasTable(&QuotaData{}), "use a dedicated empty test database")
			previousDB := DB
			previousMain, previousLog := common.MainDatabaseType(), common.LogDatabaseType()
			DB = db
			common.SetDatabaseTypes(dialect.name, dialect.name)
			initCol()
			t.Cleanup(func() { DB = previousDB; common.SetDatabaseTypes(previousMain, previousLog); initCol() })
			versionQuery := "select version()"
			if dialect.name == common.DatabaseTypeSQLite {
				versionQuery = "select sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("database version: %s", version)
			// Exercise the actual startup migration twice on a fresh database.
			require.NoError(t, migrateDB())
			require.NoError(t, migrateDB())
			// The local release tag v1.0.0-rc.35 has exactly the same QuotaData
			// schema as HEAD before this change. Remove only the new column.
			require.NoError(t, db.Migrator().DropColumn(&QuotaData{}, "TokenUsageVersion"))
			old := QuotaData{UserID: 1, Username: "history", ModelName: "glm-5.3-flash", CreatedAt: 3600, TokenUsed: 297, Count: 1, Quota: 5597}
			require.NoError(t, db.Omit("TokenUsageVersion").Create(&old).Error)
			require.NoError(t, migrateDB())
			require.NoError(t, migrateDB())
			var preserved QuotaData
			require.NoError(t, db.First(&preserved, old.Id).Error)
			assert.Equal(t, old, preserved)
			assert.True(t, db.Migrator().HasIndex(&QuotaData{}, "idx_qdt_model_user_name"))
			assert.True(t, db.Migrator().HasIndex(&QuotaData{}, "idx_qdt_created_at"))
		})
	}
}

func TestQuotaDataUpgradeRollbackDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			dsn := "local"
			previousPath := common.SQLitePath
			if dialect == "sqlite" {
				common.SQLitePath = filepath.Join(t.TempDir(), "upgrade.db")
			} else if dialect == "mysql" {
				dsn = os.Getenv("QUOTA_UPGRADE_MYSQL_DSN")
			} else {
				dsn = os.Getenv("QUOTA_UPGRADE_POSTGRES_DSN")
			}
			t.Cleanup(func() { common.SQLitePath = previousPath })
			if dsn == "" {
				t.Skip("isolated upgrade database not configured")
			}
			t.Setenv("QUOTA_TEST_DSN", dsn)
			db, typ, err := chooseDB("QUOTA_TEST_DSN", false)
			require.NoError(t, err)
			oldDB, oldCache := DB, CacheQuotaData
			oldMain, oldLog := common.MainDatabaseType(), common.LogDatabaseType()
			DB, CacheQuotaData = db, make(map[string]*QuotaData)
			common.SetDatabaseTypes(typ, typ)
			t.Cleanup(func() {
				CloseQuotaDataStorage()
				DB, CacheQuotaData = oldDB, oldCache
				common.SetDatabaseTypes(oldMain, oldLog)
				quotaDataCompatibilityMode.Store("")
				sqlDB, closeErr := db.DB()
				require.NoError(t, closeErr)
				require.NoError(t, sqlDB.Close())
			})
			for _, table := range []any{&QuotaData{}, &QuotaDataArchive{}, &QuotaDataProtocol{}, &QuotaDataSpool{}, &QuotaDataSpool{}, &BillingSettlementReceipt{}, &QuotaDataBatchReceipt{}, &QuotaDataWriterLock{}} {
				require.NoError(t, db.Migrator().DropTable(table))
			}
			require.NoError(t, db.AutoMigrate(&QuotaData{}, &QuotaDataArchive{}, &QuotaDataProtocol{}, &QuotaDataSpool{}, &QuotaDataSpool{}, &BillingSettlementReceipt{}, &QuotaDataBatchReceipt{}, &QuotaDataWriterLock{}))
			t.Setenv("QUOTA_DATA_SPOOL_DIR", t.TempDir())
			versionSQL := "SELECT version()"
			if dialect == "sqlite" {
				versionSQL = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionSQL).Scan(&version).Error)
			t.Log("database", dialect, version)

			// A replica before migration fails closed; a failed flush keeps its batch.
			require.NoError(t, db.Migrator().DropColumn(&QuotaData{}, "VerifiedTotalTokens"))
			require.Error(t, CheckQuotaDataReady())
			LogQuotaData(QuotaDataLogParams{UserID: 1, Username: "alice", ModelName: "m", CreatedAt: 3601, TokenUsed: 10, Quota: 100})
			require.Error(t, SaveQuotaDataCache())
			require.Len(t, CacheQuotaData, 1)
			require.NoError(t, db.AutoMigrate(&QuotaData{}))
			require.NoError(t, InitializeQuotaDataStorage("rc45"))
			require.NoError(t, CheckQuotaDataReady())
			require.NoError(t, SaveQuotaDataCache())
			require.Empty(t, CacheQuotaData)
			var first QuotaData
			require.NoError(t, db.First(&first).Error)
			assert.Equal(t, 1, first.Count)
			require.NoError(t, db.Delete(&QuotaData{}, first.Id).Error)

			// Reproduce the formerly dangerous v0/v1 same-key layout, archive/merge,
			// then execute the released rc45 WHERE exactly once.
			history := []QuotaData{
				{UserID: 2, Username: "mixed", ModelName: "m", CreatedAt: 7200, UseGroup: "vip", TokenID: 4, ChannelID: 15, NodeName: "node-a", Count: 1, Quota: 100, TokenUsed: 10},
				{TokenUsageVersion: 1, UserID: 2, Username: "mixed", ModelName: "m", CreatedAt: 7200, UseGroup: "vip", TokenID: 4, ChannelID: 15, NodeName: "node-a", Count: 1, Quota: 200, TokenUsed: 20},
			}
			require.NoError(t, db.Create(&history).Error)
			require.Error(t, CheckQuotaDataRollback(db, "rc45"))
			require.NoError(t, InitializeQuotaDataStorage("rc45"))
			require.NoError(t, InitializeQuotaDataStorage("rc45"))
			var archived int64
			require.NoError(t, db.Model(&QuotaDataArchive{}).Count(&archived).Error)
			assert.EqualValues(t, 2, archived)
			oldWhere := "user_id = ? and username = ? and model_name = ? and created_at = ? and use_group = ? and token_id = ? and channel_id = ? and node_name = ?"
			update := db.Model(&QuotaData{}).Where(oldWhere, 2, "mixed", "m", 7200, "vip", 4, 15, "node-a").Updates(map[string]any{"count": gorm.Expr("count + 1"), "quota": gorm.Expr("quota + 300"), "token_used": gorm.Expr("token_used + 30")})
			require.NoError(t, update.Error)
			assert.EqualValues(t, 1, update.RowsAffected)
			rows, err := GetAllQuotaDates(7200, 7200, "")
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, 3, rows[0].Count)
			assert.Equal(t, 600, rows[0].Quota)
			assert.Equal(t, 60, rows[0].TokenUsed)
			raw := 4
			LogQuotaData(QuotaDataLogParams{TokenUsageVersion: 1, RawTokenUsed: &raw, UserID: 2, Username: "mixed", ModelName: "m", CreatedAt: 7201, UseGroup: "vip", TokenID: 4, ChannelID: 15, NodeName: "node-a", TokenUsed: 400, Quota: 50})
			require.NoError(t, SaveQuotaDataCache())
			require.NoError(t, CheckQuotaDataRollback(db, "rc45"))
			require.Error(t, CheckQuotaDataRollback(db, "rc10"))
			rows, err = GetAllQuotaDates(7200, 7200, "")
			require.NoError(t, err)
			assert.Equal(t, 4, rows[0].Count)
			assert.Equal(t, 650, rows[0].Quota)
			assert.Equal(t, 460, rows[0].TokenUsed)
			assert.Equal(t, 3, rows[0].LegacyCount)

			// A durable batch survives failure and restart; a commit whose acknowledgement
			// was lost is not applied twice when the same on-disk batch is replayed.
			LogQuotaData(QuotaDataLogParams{UserID: 3, Username: "restart", ModelName: "m", CreatedAt: 10801, TokenUsed: 5, Quota: 7})
			var pending *QuotaData
			for _, data := range CacheQuotaData {
				pending = data
			}
			require.NotNil(t, pending)
			require.NoError(t, applyQuotaDataBatch(pending))
			config := quotaJournal.Swap(nil)
			require.NotNil(t, config)
			common.UnlockFile(config.Lock)
			require.NoError(t, config.Lock.Close())
			if config.Gate != nil {
				common.UnlockFile(config.Gate)
				require.NoError(t, config.Gate.Close())
			}
			CacheQuotaData = make(map[string]*QuotaData)
			require.NoError(t, initializeQuotaDataJournal())
			require.Len(t, CacheQuotaData, 1)
			require.NoError(t, SaveQuotaDataCache())
			require.Empty(t, CacheQuotaData)
			rows, err = GetAllQuotaDates(10800, 10800, "")
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, 1, rows[0].Count)
			assert.Equal(t, 7, rows[0].Quota)
			assert.Equal(t, 5, rows[0].TokenUsed)
		})
	}
}

func TestQuotaDataStagingFencesLegacyFirstInsert(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			oldDB, oldCache := DB, CacheQuotaData
			oldMode := quotaDataCompatibilityMode.Load()
			previousPath := common.SQLitePath
			common.SQLitePath = filepath.Join(t.TempDir(), "phase.db")
			dsn := "local"
			if dialect == "mysql" {
				dsn = os.Getenv("QUOTA_UPGRADE_MYSQL_DSN")
			} else if dialect == "postgres" {
				dsn = os.Getenv("QUOTA_UPGRADE_POSTGRES_DSN")
			}
			if dsn == "" {
				t.Skip("isolated phase database not configured")
			}
			t.Setenv("QUOTA_PHASE_DSN", dsn)
			db, typ, err := chooseDB("QUOTA_PHASE_DSN", false)
			require.NoError(t, err)
			DB, CacheQuotaData = db, make(map[string]*QuotaData)
			oldMain, oldLog := common.MainDatabaseType(), common.LogDatabaseType()
			common.SetDatabaseTypes(typ, typ)
			t.Cleanup(func() { common.SetDatabaseTypes(oldMain, oldLog) })
			t.Cleanup(func() {
				CloseQuotaDataStorage()
				DB, CacheQuotaData = oldDB, oldCache
				common.SQLitePath = previousPath
				if oldMode != nil {
					quotaDataCompatibilityMode.Store(oldMode)
				} else {
					quotaDataCompatibilityMode.Store("")
				}
			})
			for _, table := range []any{&QuotaData{}, &QuotaDataArchive{}, &QuotaDataProtocol{}, &QuotaDataSpool{}, &QuotaDataBatchReceipt{}, &QuotaDataWriterLock{}, &BillingSettlementReceipt{}} {
				require.NoError(t, db.Migrator().DropTable(table))
			}
			require.NoError(t, db.AutoMigrate(&QuotaData{}, &QuotaDataArchive{}, &QuotaDataProtocol{}, &QuotaDataSpool{}, &BillingSettlementReceipt{}, &QuotaDataBatchReceipt{}, &QuotaDataWriterLock{}))
			t.Setenv("QUOTA_DATA_SPOOL_DIR", t.TempDir())
			gate := filepath.Join(t.TempDir(), "cutover.lock")
			t.Setenv("QUOTA_DATA_CUTOVER_LOCK", gate)
			require.NoError(t, InitializeQuotaDataStorage("rc45", "staging"))
			// Old SELECT has already observed the empty hour. New arrivals must not
			// compete with its forthcoming CREATE, even though requests can complete.
			var before int64
			require.NoError(t, db.Model(&QuotaData{}).Count(&before).Error)
			assert.Zero(t, before)
			LogQuotaData(QuotaDataLogParams{UserID: 77, Username: "mixed", ModelName: "m", CreatedAt: 3601, Quota: 100, TokenUsed: 10})
			require.NoError(t, SaveQuotaDataCache())
			require.Len(t, CacheQuotaData, 1)
			require.NoError(t, db.Model(&QuotaData{}).Count(&before).Error)
			assert.Zero(t, before)
			legacy := QuotaData{UserID: 77, Username: "mixed", ModelName: "m", CreatedAt: 3600, Quota: 200, TokenUsed: 20, Count: 1}
			require.NoError(t, db.Create(&legacy).Error)
			oldWrite := db.Model(&QuotaData{}).Where("user_id = ? and username = ? and model_name = ? and created_at = ? and use_group = ? and token_id = ? and channel_id = ? and node_name = ?", 77, "mixed", "m", 3600, "", 0, 0, "").Updates(map[string]any{"count": gorm.Expr("count + 1"), "quota": gorm.Expr("quota + 300"), "token_used": gorm.Expr("token_used + 30")})
			require.NoError(t, oldWrite.Error)
			assert.EqualValues(t, 1, oldWrite.RowsAffected)
			require.ErrorContains(t, quotaDataTransition(db, "rc45", "activate"), "still active")
			CloseQuotaDataStorage()
			require.ErrorContains(t, quotaDataTransition(db, "rc45", "rollback"), "durable batches")
			require.NoError(t, quotaDataTransition(db, "rc45", "activate"))
			CacheQuotaData = make(map[string]*QuotaData)
			require.NoError(t, InitializeQuotaDataStorage("rc45"))
			require.NoError(t, SaveQuotaDataCache())
			rows, err := GetAllQuotaDates(3600, 3600, "")
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.Equal(t, 3, rows[0].Count)
			assert.Equal(t, 600, rows[0].Quota)
			assert.Equal(t, 60, rows[0].TokenUsed)
			CloseQuotaDataStorage()
			require.NoError(t, quotaDataTransition(db, "rc45", "rollback"))
			require.ErrorContains(t, InitializeQuotaDataStorage("rc45"), "fenced")
		})
	}
}

func TestQuotaDataFenceRecheckedAfterLock(t *testing.T) {
	for _, scenario := range []string{"starter", "transition"} {
		t.Run(scenario, func(t *testing.T) {
			oldDB, oldPath := DB, common.SQLitePath
			common.SQLitePath = filepath.Join(t.TempDir(), "race.db")
			t.Setenv("QUOTA_FENCE_DSN", "local")
			t.Setenv("QUOTA_DATA_SPOOL_DIR", t.TempDir())
			db, _, err := chooseDB("QUOTA_FENCE_DSN", false)
			require.NoError(t, err)
			DB = db
			t.Cleanup(func() { CloseQuotaDataStorage(); DB, common.SQLitePath = oldDB, oldPath })
			require.NoError(t, db.AutoMigrate(&QuotaData{}, &QuotaDataArchive{}, &QuotaDataProtocol{}, &QuotaDataSpool{}, &QuotaDataBatchReceipt{}, &QuotaDataWriterLock{}, &BillingSettlementReceipt{}))
			protocol := QuotaDataProtocol{Id: 1, Version: 2, Mode: "rc45", Phase: "active", StorageID: common.GetUUID(), GatePath: filepath.Join(t.TempDir(), "guard")}
			require.NoError(t, db.Create(&protocol).Error)
			var seen atomic.Int32
			require.NoError(t, db.Callback().Query().After("gorm:query").Register("controlled_cutover", func(tx *gorm.DB) {
				if tx.Statement.Table == "quota_data_protocols" && seen.Add(1) == 1 {
					require.NoError(t, quotaDataTransition(db, "rc45", "rollback"))
				}
			}))
			defer db.Callback().Query().Remove("controlled_cutover")
			if scenario == "starter" {
				require.ErrorContains(t, initializeQuotaDataJournal(), "generation changed")
			} else {
				require.ErrorContains(t, quotaDataTransition(db, "rc45", "activate"), "staged bridge")
			}
			require.NoError(t, db.First(&protocol, 1).Error)
			assert.Equal(t, "legacy", protocol.Phase)
		})
	}
}

func TestQuotaDataInheritedGuardSurvivesLauncherClose(t *testing.T) {
	if os.Getenv("QUOTA_GUARD_CHILD") == "1" {
		for _, fd := range []uintptr{3, 4} {
			file := os.NewFile(fd, "inherited-guard")
			_, err := file.Stat()
			require.NoError(t, err)
		}
		fmt.Println("GUARD_READY")
		_, err := io.Copy(io.Discard, os.Stdin)
		require.NoError(t, err)
		return
	}
	oldDB, oldPath := DB, common.SQLitePath
	common.SQLitePath = filepath.Join(t.TempDir(), "inherited.db")
	t.Setenv("SQL_DSN", "local")
	db, _, err := chooseDB("SQL_DSN", false)
	require.NoError(t, err)
	DB = db
	t.Cleanup(func() { DB, common.SQLitePath = oldDB, oldPath })
	require.NoError(t, db.AutoMigrate(&QuotaData{}, &QuotaDataProtocol{}, &QuotaDataSpool{}))
	protocol := QuotaDataProtocol{Id: 1, Version: 2, Mode: "rc45", Phase: "staging", StorageID: common.GetUUID(), GatePath: filepath.Join(t.TempDir(), "guard")}
	require.NoError(t, db.Create(&protocol).Error)
	guards, err := LockLegacyQuotaDataWriter("rc45")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestQuotaDataInheritedGuardSurvivesLauncherClose$")
	child.Env = append(os.Environ(), "QUOTA_GUARD_CHILD=1")
	child.ExtraFiles = guards
	input, err := child.StdinPipe()
	require.NoError(t, err)
	output, err := child.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, child.Start())
	defer func() { _ = input.Close(); _ = child.Process.Kill() }()
	reader := bufio.NewReader(output)
	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		if strings.Contains(line, "GUARD_READY") {
			break
		}
	}
	for _, guard := range guards {
		require.NoError(t, guard.Close())
	}
	require.ErrorContains(t, quotaDataTransition(db, "rc45", "activate"), "still active")
	_, err = LockLegacyQuotaDataWriter("rc45")
	require.ErrorContains(t, err, "only one")
	require.NoError(t, input.Close())
	require.NoError(t, child.Wait())
	require.NoError(t, quotaDataTransition(db, "rc45", "activate"))
}
