package controller

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// callLogHandler runs a log handler as the given user and returns the JSON
// lines of the response.
func callLogHandler(t *testing.T, handler gin.HandlerFunc, userId int, role int, query string) []map[string]any {
	t.Helper()
	lines, _ := callLogHandlerWithStatus(t, handler, userId, role, query)
	return lines
}

func callLogHandlerWithStatus(t *testing.T, handler gin.HandlerFunc, userId int, role int, query string) ([]map[string]any, int) {
	t.Helper()
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/api/log?"+query, nil)
	ctx.Set("id", userId)
	ctx.Set("role", role)
	handler(ctx)
	var lines []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(recorder.Body.String()), "\n") {
		var value map[string]any
		require.NoError(t, common.UnmarshalJsonStr(line, &value))
		lines = append(lines, value)
	}
	return lines, recorder.Code
}

func exportedRequestIds(lines []map[string]any) []any {
	ids := make([]any, 0, len(lines))
	for _, line := range lines[:len(lines)-1] {
		ids = append(ids, line["request_id"])
	}
	return ids
}

// seedExportLogs stores logs of two users: three in the last hour and one
// from 400 days ago.
func seedExportLogs(t *testing.T, mainDB *gorm.DB, logDB *gorm.DB, now int64) {
	t.Helper()
	require.NoError(t, mainDB.Create(&model.Channel{Id: 9, Name: "primary"}).Error)
	logs := []model.Log{
		{UserId: 1, Username: "alice", CreatedAt: now - 3600, Type: model.LogTypeConsume, ModelName: "gpt-a", ChannelId: 9, Quota: 10, PromptTokens: 10, CompletionTokens: 2, RequestId: "a-1", Other: `{"cache_tokens":100,"admin_info":{"use_channel":["9"],"usage_billing_path":"billing-usage-anthropic","relay_attempts":[{"upstream_status":504,"missing_id":"no_request_id_in_observed_headers_or_body"}]}}`},
		{UserId: 2, Username: "bob", CreatedAt: now - 1800, Type: model.LogTypeConsume, ModelName: "gpt-b", ChannelId: 9, Quota: 20, RequestId: "b-1"},
		{UserId: 1, Username: "alice", CreatedAt: now - 60, Type: model.LogTypeError, ModelName: "gpt-a", RequestId: "a-2"},
		{UserId: 1, Username: "alice", CreatedAt: now - 400*24*3600, Type: model.LogTypeConsume, ModelName: "gpt-a", RequestId: "a-old"},
	}
	for i := range logs {
		require.NoError(t, logDB.Create(&logs[i]).Error)
	}
}

func useLogExportDatabases(t *testing.T, mainDB *gorm.DB, logDB *gorm.DB, mainType common.DatabaseType, logType common.DatabaseType) {
	t.Helper()
	previousDB, previousLogDB := model.DB, model.LOG_DB
	previousMain, previousLog := common.MainDatabaseType(), common.LogDatabaseType()
	previousRedis, previousMemory := common.RedisEnabled, common.MemoryCacheEnabled
	model.DB, model.LOG_DB = mainDB, logDB
	common.SetDatabaseTypes(mainType, logType)
	common.RedisEnabled, common.MemoryCacheEnabled = false, false
	t.Cleanup(func() {
		model.DB, model.LOG_DB = previousDB, previousLogDB
		common.SetDatabaseTypes(previousMain, previousLog)
		common.RedisEnabled, common.MemoryCacheEnabled = previousRedis, previousMemory
	})
}

// Exercise the access logger, relay-attempt lifecycle, normal log writer, and
// existing time-window export with both legacy and enriched rows on real DBs.
func TestRelayAnomalyMetricsExportDatabaseMatrix(t *testing.T) {
	gin.SetMode(gin.TestMode)
	previousConsume, previousError := common.LogConsumeEnabled, constant.ErrorLogEnabled
	previousDataExport, previousWriter := common.DataExportEnabled, gin.DefaultWriter
	common.LogConsumeEnabled, constant.ErrorLogEnabled, common.DataExportEnabled = true, true, false
	t.Cleanup(func() {
		common.LogConsumeEnabled, constant.ErrorLogEnabled = previousConsume, previousError
		common.DataExportEnabled, gin.DefaultWriter = previousDataExport, previousWriter
	})
	t.Setenv("RELAY_ANOMALY_CAPTURE_ENABLED", "true")
	for _, tc := range []struct {
		kind, env string
		typ       common.DatabaseType
	}{
		{"sqlite", "", common.DatabaseTypeSQLite},
		{"mysql", "AUDIT_MYSQL_DSN", common.DatabaseTypeMySQL},
		{"postgres", "AUDIT_POSTGRES_DSN", common.DatabaseTypePostgreSQL},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if tc.env != "" && dsn == "" {
				t.Skip(tc.env + " is not configured")
			}
			db, _ := newAuditTestDatabase(t, tc.kind, dsn)
			useLogExportDatabases(t, db, db, tc.typ, tc.typ)
			var version string
			versionSQL := "SELECT version()"
			if tc.kind == "sqlite" {
				versionSQL = "SELECT sqlite_version()"
			}
			require.NoError(t, db.Raw(versionSQL).Scan(&version).Error)
			t.Logf("log database: %s %s", tc.kind, version)
			require.NoError(t, db.AutoMigrate(&model.User{}, &model.Log{}, &model.RelayAnomaly{}))
			require.True(t, db.Migrator().HasColumn(&model.RelayAnomaly{}, "metrics"))
			// The prior schema is identical apart from this new nullable column.
			require.NoError(t, db.Exec("ALTER TABLE relay_anomalies DROP COLUMN metrics").Error)
			now := time.Now().Unix()
			legacyRow := model.RelayAnomaly{CreatedAt: now, RequestID: "legacy", Attempt: 1, Kind: "stream"}
			require.NoError(t, db.Omit("Metrics").Create(&legacyRow).Error)
			for range 2 {
				require.NoError(t, db.AutoMigrate(&model.RelayAnomaly{}))
			}
			// Old writers still work after an additive migration.
			require.NoError(t, db.Omit("Metrics").Create(&model.RelayAnomaly{CreatedAt: now, RequestID: "old-writer", Attempt: 1, Kind: "stream"}).Error)
			require.NoError(t, db.Create(&model.User{Id: 7, Username: "metrics-owner", Group: "default"}).Error)

			var access bytes.Buffer
			gin.DefaultWriter = &access
			router := gin.New()
			middleware.SetUpLogger(router)
			router.POST("/v1/messages/:mode", func(c *gin.Context) {
				mode := c.Param("mode")
				c.Set(common.RequestIdKey, mode)
				c.Set("original_model", "test-model")
				defer service.BeginRelayAnomalyCapture(c)()
				service.AdvanceRelayAnomalyAttempt(c)

				if mode == "retry" {
					upstream := &http.Response{
						StatusCode: 502,
						Header:     http.Header{"X-Request-Id": {"provider-failed"}},
						Body:       http.NoBody,
					}
					service.CaptureUpstreamRequestID(c, upstream.Header)
					service.CaptureRelayUpstreamResponse(c, upstream)
					service.ProcessChannelError(c, types.ChannelError{ChannelId: 15},
						types.NewOpenAIError(errors.New("upstream failed"), types.ErrorCodeBadResponseStatusCode, http.StatusBadGateway), nil)
					service.AdvanceRelayAnomalyAttempt(c)
					service.ResetUpstreamRequestID(c)
				}

				c.Set("channel_id", 16)
				other := model.NewLogOther()
				other.SetPublic("frt", float64(19))
				other.SetPublic("cache_tokens", 0)
				other.SetPublic("usage_estimated", mode == "cancel")
				model.RecordConsumeLog(c, 7, model.RecordConsumeLogParams{
					ChannelId: 16, PromptTokens: 21, CompletionTokens: 0, Quota: 9,
					UseTimeSeconds: 2, ModelName: "test-model", Other: other, IsStream: mode != "normal",
				})
				info := &relaycommon.RelayInfo{IsStream: mode != "normal"}
				if mode != "normal" {
					info.StreamStatus = relaycommon.NewStreamStatus()
					info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonClientGone, context.Canceled)
				}
				service.RecordRelaySuccessfulAnomaly(c, info)
				c.String(http.StatusOK, "response")
			})
			for _, mode := range []string{"normal", "cancel", "retry"} {
				recorder := httptest.NewRecorder()
				router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/messages/"+mode, nil))
				require.Equal(t, http.StatusOK, recorder.Code)
				require.Equal(t, "response", recorder.Body.String())
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.NoError(t, service.FlushRelayAnomalyWrites(ctx))
			var consumes []model.Log
			require.NoError(t, db.Where("type = ?", model.LogTypeConsume).Order("id").Find(&consumes).Error)
			require.Len(t, consumes, 3)
			for _, row := range consumes {
				assert.Equal(t, 21, row.PromptTokens)
				assert.Zero(t, row.CompletionTokens)
				assert.Equal(t, 9, row.Quota)
				assert.Equal(t, 2, row.UseTime)
			}

			query := fmt.Sprintf("start_timestamp=%d&end_timestamp=%d", now-60, now+60)
			lines := callLogHandler(t, ExportRelayAnomalies, 7, common.RoleAdminUser, query)
			require.Len(t, lines, 6) // two old rows, cancel, two retry attempts, footer
			var count int
			for _, row := range lines[:len(lines)-1] {
				assert.NotContains(t, row, "payload")
				requestID := row["request_id"].(string)
				switch requestID {
				case "legacy", "old-writer":
					assert.NotContains(t, row, "metrics")
				case "cancel", "retry":
					count++
					metrics, ok := row["metrics"].(map[string]any)
					require.True(t, ok)
					var accessDuration time.Duration
					for line := range strings.SplitSeq(access.String(), "\n") {
						columns := strings.Split(line, "|")
						if len(columns) >= 5 && strings.TrimSpace(columns[2]) == requestID {
							duration, err := time.ParseDuration(strings.TrimSpace(columns[4]))
							accessDuration = duration
							require.NoError(t, err)
							break
						}
					}
					require.NotZero(t, accessDuration)
					assert.EqualValues(t, accessDuration.Milliseconds(), metrics["http_duration_ms"])
					assert.EqualValues(t, 200, metrics["http_status_code"])
					start, started := metrics["http_started_at_ms"].(float64)
					finish, finished := metrics["http_finished_at_ms"].(float64)
					require.True(t, started && finished)
					assert.GreaterOrEqual(t, finish, start)
					if requestID == "retry" && row["attempt"] == float64(1) {
						assert.Equal(t, "provider-failed", row["upstream_request_id"])
						assert.EqualValues(t, 502, row["upstream_status_code"])
						assert.NotContains(t, metrics, "prompt_tokens")
						assert.NotContains(t, metrics, "usage_estimated")
						continue
					}
					assert.Equal(t, "client_gone", row["stream_end_reason"])
					assert.EqualValues(t, 200, row["client_status_code"])
					assert.EqualValues(t, 2, metrics["use_time_seconds"])
					assert.EqualValues(t, 19, metrics["first_response_ms"])
					assert.EqualValues(t, 21, metrics["prompt_tokens"])
					assert.Equal(t, float64(0), metrics["completion_tokens"])
					assert.Equal(t, float64(0), metrics["cache_read_tokens"])
					assert.EqualValues(t, 9, metrics["quota"])
					assert.Equal(t, requestID == "cancel", metrics["usage_estimated"])
				default:
					t.Fatalf("unexpected anomaly for %s", requestID)
				}
			}
			assert.Equal(t, 3, count)

			// Even when a node starts writing before the new column exists,
			// the best-effort anomaly insert must not affect the HTTP result
			// or the already-produced ordinary consume record.
			require.NoError(t, db.Exec("ALTER TABLE relay_anomalies DROP COLUMN metrics").Error)
			recorder := httptest.NewRecorder()
			router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/messages/missing-schema", nil))
			require.Equal(t, http.StatusOK, recorder.Code)
			assert.Equal(t, "response", recorder.Body.String())
			require.NoError(t, service.FlushRelayAnomalyWrites(ctx))
			var ordinary model.Log
			require.NoError(t, db.Where("request_id = ? AND type = ?", "missing-schema", model.LogTypeConsume).Take(&ordinary).Error)
			assert.Equal(t, 9, ordinary.Quota)
			assert.Equal(t, 21, ordinary.PromptTokens)
			var failedInserts int64
			require.NoError(t, db.Model(&model.RelayAnomaly{}).Where("request_id = ?", "missing-schema").Count(&failedInserts).Error)
			assert.Zero(t, failedInserts)
		})
	}
}

func TestLogExportDatabaseMatrix(t *testing.T) {
	gin.SetMode(gin.TestMode)
	previousMaster := common.IsMasterNode
	common.IsMasterNode = true
	t.Cleanup(func() { common.IsMasterNode = previousMaster })
	for _, tc := range []struct {
		kind, env string
		typ       common.DatabaseType
	}{
		{"sqlite", "", common.DatabaseTypeSQLite},
		{"mysql", "AUDIT_MYSQL_DSN", common.DatabaseTypeMySQL},
		{"postgres", "AUDIT_POSTGRES_DSN", common.DatabaseTypePostgreSQL},
		{"clickhouse", "AUDIT_CLICKHOUSE_DSN", common.DatabaseTypeClickHouse},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if tc.env != "" && dsn == "" {
				t.Skip(tc.env + " is not configured")
			}
			db, isolatedDSN := newAuditTestDatabase(t, tc.kind, dsn)
			mainDB, mainType := db, tc.typ
			if tc.kind == "clickhouse" {
				mainDB, _ = newAuditTestDatabase(t, "sqlite", "")
				mainType = common.DatabaseTypeSQLite
			}
			useLogExportDatabases(t, mainDB, db, mainType, tc.typ)
			require.NoError(t, mainDB.AutoMigrate(&model.Channel{}))
			if tc.kind == "clickhouse" {
				t.Setenv("LOG_SQL_DSN", isolatedDSN)
				require.NoError(t, model.InitLogDB())
			} else {
				require.NoError(t, db.AutoMigrate(&model.Log{}, &model.AuditLog{}))
			}
			versionSQL := "SELECT version()"
			if tc.kind == "sqlite" {
				versionSQL = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, model.LOG_DB.Raw(versionSQL).Scan(&version).Error)
			t.Logf("log database: %s %s", tc.kind, version)
			now := time.Now().Unix()
			seedExportLogs(t, mainDB, model.LOG_DB, now)
			query := fmt.Sprintf("start_timestamp=%d&end_timestamp=%d", now-2*24*3600, now+3600)

			listed := callLogHandler(t, GetUserLogs, 1, common.RoleCommonUser, query)[0]
			require.Equal(t, true, listed["success"])
			assert.EqualValues(t, 2, listed["data"].(map[string]any)["total"])
			listed = callLogHandler(t, GetAllLogs, 3, common.RoleAdminUser, query+"&username=alice")[0]
			require.Equal(t, true, listed["success"])
			assert.EqualValues(t, 2, listed["data"].(map[string]any)["total"])

			own := callLogHandler(t, ExportUserLogs, 1, common.RoleCommonUser, query)
			require.Len(t, own, 3)
			assert.Equal(t, []any{"a-2", "a-1"}, exportedRequestIds(own))
			assert.Equal(t, map[string]any{"success": true, "message": "", "data": map[string]any{"count": float64(2)}}, own[2])
			assert.Equal(t, float64(1), own[0]["id"], "user exports carry list positions, not row ids")
			assert.Empty(t, own[1]["channel_name"])
			assert.NotContains(t, own[1]["other"], "admin_info")
			assert.EqualValues(t, 10, own[1]["prompt_tokens"])
			assert.EqualValues(t, 2, own[1]["completion_tokens"])
			assert.EqualValues(t, 10, own[1]["quota"])

			all := callLogHandler(t, ExportAllLogs, 3, common.RoleAdminUser, query+"&model_name=gpt-%25")
			require.Len(t, all, 4)
			assert.Equal(t, []any{"a-2", "b-1", "a-1"}, exportedRequestIds(all))
			assert.Equal(t, "primary", all[2]["channel_name"])
			assert.Contains(t, all[2]["other"], "admin_info")
			assert.Equal(t, true, all[3]["success"])
			assert.Contains(t, all[2]["other"], "relay_attempts")
			dir := t.TempDir()
			t.Setenv("RELAY_DIAGNOSTICS_DIR", dir)
			require.NoError(t, os.WriteFile(dir+"/relay-a-1.json", []byte(`{"request_id":"a-1","response_prefix":"root-only-evidence"}`), 0600))
			root := callLogHandler(t, ExportAllLogs, 3, common.RoleRootUser, query+"&include_diagnostics=true")
			require.Len(t, root, 4)
			assert.Equal(t, "root-only-evidence", root[2]["diagnostics"].(map[string]any)["response_prefix"])
			// Only explicit negative capture metadata can bypass shared storage.
			// Legacy and enabled rows must still export their retained evidence.
			for _, marker := range []string{"disabled", "legacy", "errors_only"} {
				other := "{}"
				if marker != "legacy" {
					other = `{"admin_info":{"relay_diagnostic_capture":"` + marker + `"}}`
				}
				id := "capture-gate-" + marker
				require.NoError(t, model.LOG_DB.Create(&model.Log{UserId: 1, CreatedAt: now, Type: model.LogTypeError, ModelName: "capture-gate", RequestId: id, Other: other}).Error)
				require.NoError(t, os.WriteFile(filepath.Join(dir, "relay-"+id+".json"), []byte(`{"retained":"`+marker+`"}`), 0600))
			}
			var beforeAudits, afterAudits int64
			require.NoError(t, model.LOG_DB.Model(&model.AuditLog{}).Where("action = ?", "relay_evidence.export").Count(&beforeAudits).Error)
			gated := callLogHandler(t, ExportAllLogs, 3, common.RoleRootUser, query+"&model_name=capture-gate&include_diagnostics=true")
			require.Len(t, gated, 4)
			for _, row := range gated[:3] {
				diagnostic := row["diagnostics"].(map[string]any)
				if row["request_id"] == "capture-gate-disabled" {
					assert.Equal(t, "not_captured_pending_expired_or_evicted", diagnostic["reason"])
					assert.NotContains(t, diagnostic, "retained")
				} else {
					assert.NotEmpty(t, diagnostic["retained"], "unmarked and enabled evidence still comes from disk")
				}
			}
			require.NoError(t, model.LOG_DB.Model(&model.AuditLog{}).Where("action = ?", "relay_evidence.export").Count(&afterAudits).Error)
			assert.Equal(t, beforeAudits+1, afterAudits, "negative metadata never bypasses root export auditing")
			admin := callLogHandler(t, ExportAllLogs, 3, common.RoleAdminUser, query+"&include_diagnostics=true")
			for _, row := range admin {
				assert.NotContains(t, row, "diagnostics")
			}

			t.Run("upstream usage anomalies are matched and exported in the administrator view", func(t *testing.T) {
				const issue = `{"admin_info":{"upstream_usage_issue":{"protocol":"openai","code":"required_fields_missing","fields":["prompt_tokens"]}}}`
				entries := []model.Log{
					{UserId: 1, CreatedAt: now - 10, Type: model.LogTypeConsume, ModelName: "gpt-a", ChannelId: 9, RequestId: "usage-consume", UpstreamRequestId: "provider-request-1", Other: issue},
					{UserId: 2, CreatedAt: now - 3700, Type: model.LogTypeError, ModelName: "gpt-b", RequestId: "usage-error", UpstreamRequestId: "provider-request-2", Other: issue},
					{UserId: 1, CreatedAt: now - 5, Type: model.LogTypeError, RequestId: "usage-wrong-scope", Other: `{"root_info":{"admin_info":{"upstream_usage_issue":{"protocol":"openai","code":"required_fields_missing"}}}}`},
					{UserId: 1, CreatedAt: now - 4, Type: model.LogTypeError, RequestId: "usage-bad-shape", Other: `{"admin_info":{"upstream_usage_issue":"message"}}`},
					{UserId: 1, CreatedAt: now - 3, Type: model.LogTypeError, RequestId: "usage-invalid-json", Other: `{"admin_info":{"upstream_usage_issue":{"protocol":"openai","code":"required_fields_missing"}}`},
					{UserId: 1, CreatedAt: now - 401*24*3600, Type: model.LogTypeError, RequestId: "usage-outside-range", Other: issue},
				}
				require.NoError(t, model.LOG_DB.Create(&entries).Error)
				anomalies := fmt.Sprintf("start_timestamp=%d&end_timestamp=%d&upstream_usage_issue_only=true", now-2*3600, now)
				listed := callLogHandler(t, GetAllLogs, 3, common.RoleAdminUser, anomalies+"&p=2&page_size=1")[0]
				require.Equal(t, true, listed["success"])
				page := listed["data"].(map[string]any)
				assert.EqualValues(t, 2, page["total"])
				items := page["items"].([]any)
				require.Len(t, items, 1)
				assert.Equal(t, "usage-error", items[0].(map[string]any)["request_id"])

				logSQL, err := model.LOG_DB.DB()
				require.NoError(t, err)
				previousMaxOpen := logSQL.Stats().MaxOpenConnections
				logSQL.SetMaxOpenConns(1)
				t.Cleanup(func() { logSQL.SetMaxOpenConns(previousMaxOpen) })
				exported := callLogHandler(t, ExportAllLogs, 3, common.RoleAdminUser, anomalies)
				require.Len(t, exported, 3)
				assert.Equal(t, []any{"usage-consume", "usage-error"}, exportedRequestIds(exported))
				assert.Equal(t, "provider-request-1", exported[0]["upstream_request_id"])
				assert.Contains(t, exported[0]["other"], "upstream_usage_issue")
				assert.EqualValues(t, 9, exported[0]["channel"])
				assert.EqualValues(t, 2, exported[2]["data"].(map[string]any)["count"])

				filtered := callLogHandler(t, ExportAllLogs, 3, common.RoleAdminUser, anomalies+"&upstream_request_id=provider-request-2")
				require.Len(t, filtered, 2)
				assert.Equal(t, []any{"usage-error"}, exportedRequestIds(filtered))

				const anomalyOption = "upstream_usage_issue_only=true"
				defaultRange := callLogHandler(t, ExportAllLogs, 3, common.RoleAdminUser, anomalyOption)
				require.Len(t, defaultRange, 2)
				assert.Equal(t, []any{"usage-consume"}, exportedRequestIds(defaultRange))
				for _, handler := range []gin.HandlerFunc{GetAllLogs, ExportAllLogs} {
					oversized, status := callLogHandlerWithStatus(t, handler, 3, common.RoleAdminUser, query+"&"+anomalyOption)
					require.Equal(t, http.StatusBadRequest, status)
					assert.Equal(t, map[string]any{"days": float64(1)}, oversized[0]["message_params"])
				}
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				_, _, err = model.GetAllLogs(ctx, model.LogFilter{UpstreamUsageIssueOnly: true, StartTimestamp: now - 3600, EndTimestamp: now}, 0, 20)
				require.ErrorIs(t, err, context.Canceled)

				for _, handler := range []gin.HandlerFunc{GetUserLogs, ExportUserLogs, GetAllLogs, ExportAllLogs} {
					response, status := callLogHandlerWithStatus(t, handler, 1, common.RoleCommonUser, anomalies)
					assert.Equal(t, http.StatusBadRequest, status)
					require.Len(t, response, 1)
					assert.Equal(t, false, response[0]["success"])
				}
				_, status := callLogHandlerWithStatus(t, ExportAllLogs, 3, common.RoleAdminUser, anomalies+"&summary_by=model")
				assert.Equal(t, http.StatusBadRequest, status)
			})

		})
	}
}

func TestLogExportRules(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, _ := newAuditTestDatabase(t, "sqlite", "")
	useLogExportDatabases(t, db, db, common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	require.NoError(t, db.AutoMigrate(&model.Channel{}, &model.Log{}, &model.QuotaData{}))
	now := time.Now().Unix()
	seedExportLogs(t, db, db, now)
	logSetting := operation_setting.GetLogSetting()
	previousSetting := *logSetting
	t.Cleanup(func() { *logSetting = previousSetting })
	recent := fmt.Sprintf("start_timestamp=%d&end_timestamp=%d", now-2*24*3600, now)
	tooLong := fmt.Sprintf("start_timestamp=%d&end_timestamp=%d", now-366*24*3600, now)

	t.Run("time range", func(t *testing.T) {
		for _, invalid := range []string{
			"start_timestamp=-9223372036854775808",
			"end_timestamp=-1",
			fmt.Sprintf("start_timestamp=%d&end_timestamp=%d", now, now-1),
		} {
			result := callLogHandler(t, ExportAllLogs, 3, common.RoleAdminUser, invalid)
			require.Len(t, result, 1)
			assert.Equal(t, false, result[0]["success"])
			assert.Equal(t, "End time must be after start time", result[0]["message_key"])
		}
		rejected := callLogHandler(t, ExportAllLogs, 3, common.RoleAdminUser, tooLong)
		require.Len(t, rejected, 1)
		assert.Equal(t, false, rejected[0]["success"])
		assert.Equal(t, "The time range cannot exceed {{days}} days", rejected[0]["message_key"])
		assert.Equal(t, map[string]any{"days": float64(365)}, rejected[0]["message_params"])

		assert.Equal(t, false, callLogHandler(t, GetUserLogs, 1, common.RoleCommonUser, tooLong)[0]["success"])
		assert.Equal(t, false, callLogHandler(t, GetLogsSelfStat, 1, common.RoleCommonUser, tooLong)[0]["success"])
		assert.Equal(t, true, callLogHandler(t, GetUserLogs, 3, common.RoleAdminUser, tooLong)[0]["success"], "administrators search their own logs without a limit")

		// The dashboard follows the same range instead of its old one-month limit.
		fortyDays := fmt.Sprintf("start_timestamp=%d&end_timestamp=%d", now-40*24*3600, now)
		for _, handler := range []gin.HandlerFunc{GetUserQuotaDates, GetUserFlowQuotaDates} {
			assert.Equal(t, "The time range cannot exceed {{days}} days", callLogHandler(t, handler, 1, common.RoleCommonUser, tooLong)[0]["message_key"])
			assert.Equal(t, true, callLogHandler(t, handler, 1, common.RoleCommonUser, fortyDays)[0]["success"])
		}

		// Without a start, a user's search reaches back the whole range.
		listed := callLogHandler(t, GetUserLogs, 1, common.RoleCommonUser, "")[0]
		assert.Equal(t, true, listed["success"])
		assert.EqualValues(t, 2, listed["data"].(map[string]any)["total"])

		logSetting.MaxRangeDays = 400
		assert.Equal(t, true, callLogHandler(t, GetUserLogs, 1, common.RoleCommonUser, tooLong)[0]["success"])
		logSetting.MaxRangeDays = previousSetting.MaxRangeDays
	})

	t.Run("user export switch", func(t *testing.T) {
		logSetting.UserExportEnabled = false
		t.Cleanup(func() { logSetting.UserExportEnabled = previousSetting.UserExportEnabled })
		disabled := callLogHandler(t, ExportUserLogs, 1, common.RoleCommonUser, recent)
		require.Len(t, disabled, 1)
		assert.Equal(t, "Log export is disabled", disabled[0]["message_key"])
		assert.Equal(t, true, callLogHandler(t, ExportUserLogs, 3, common.RoleAdminUser, recent)[0]["success"], "administrators export their own logs even when users cannot")
	})

	t.Run("one export per user", func(t *testing.T) {
		release, ok, err := service.AcquireLogExportLock(1)
		require.NoError(t, err)
		require.True(t, ok)
		busy := callLogHandler(t, ExportUserLogs, 1, common.RoleCommonUser, recent)
		require.Len(t, busy, 1)
		assert.Equal(t, "Another log export is running. Try again after it finishes.", busy[0]["message_key"])
		other := callLogHandler(t, ExportUserLogs, 2, common.RoleCommonUser, recent)
		assert.Equal(t, true, other[len(other)-1]["success"], "other users are not blocked")
		release()
		assert.Len(t, callLogHandler(t, ExportUserLogs, 1, common.RoleCommonUser, recent), 3)
	})
}

func TestAcquireLogExportLock(t *testing.T) {
	for _, useRedis := range []bool{false, true} {
		t.Run(fmt.Sprintf("redis=%v", useRedis), func(t *testing.T) {
			previousRedis, previousClient := common.RedisEnabled, common.RDB
			common.RedisEnabled = useRedis
			if useRedis {
				server := miniredis.RunT(t)
				common.RDB = redis.NewClient(&redis.Options{Addr: server.Addr()})
				require.NoError(t, common.RDB.Ping(context.Background()).Err())
			}
			t.Cleanup(func() { common.RedisEnabled, common.RDB = previousRedis, previousClient })

			release, ok, err := service.AcquireLogExportLock(1)
			require.NoError(t, err)
			require.True(t, ok)
			_, ok, err = service.AcquireLogExportLock(1)
			require.NoError(t, err)
			assert.False(t, ok, "a second export of the same user must wait")
			releaseOther, ok, err := service.AcquireLogExportLock(2)
			require.NoError(t, err)
			assert.True(t, ok)
			releaseOther()
			release()
			releaseAgain, ok, err := service.AcquireLogExportLock(1)
			require.NoError(t, err)
			assert.True(t, ok, "a finished export frees the user")
			releaseAgain()
		})
	}
}

func TestRelayDiagnosticEvidenceRequiresRoot(t *testing.T) {
	t.Setenv("RELAY_DIAGNOSTICS_DIR", t.TempDir())
	for _, role := range []int{0, common.RoleCommonUser, common.RoleAdminUser, common.RoleRootUser} {
		t.Run(fmt.Sprint(role), func(t *testing.T) {
			response := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(response)
			c.Request = httptest.NewRequest(http.MethodGet, "/api/log/diagnostics/not-captured", nil)
			c.Params = gin.Params{{Key: "request_id", Value: "not-captured"}}
			c.Set("role", role)
			GetRelayDiagnosticEvidence(c)
			assert.Equal(t, "no-store", response.Header().Get("Cache-Control"))
			if role < common.RoleRootUser {
				assert.Equal(t, http.StatusForbidden, response.Code)
				assert.Empty(t, response.Body.String())
			} else {
				assert.Equal(t, http.StatusNotFound, response.Code)
				assert.Contains(t, response.Body.String(), "not_captured_pending_expired_or_evicted")
			}
		})
	}
}

func TestRelayDiagnosticEvidenceAuthenticatedRoute(t *testing.T) {
	db := setupManageUserTestDB(t)
	t.Setenv("RELAY_DIAGNOSTICS_DIR", t.TempDir())
	require.NoError(t, os.WriteFile(os.Getenv("RELAY_DIAGNOSTICS_DIR")+"/relay-auth-test.json", []byte(`{"response_prefix":"root-only"}`), 0600))
	router := gin.New()
	router.GET("/api/log/diagnostics/:request_id", middleware.RootAuth(), GetRelayDiagnosticEvidence)
	var rootToken string
	for _, tc := range []struct {
		name         string
		role, status int
		revoke       bool
	}{
		{"anonymous", 0, 401, false}, {"user", common.RoleCommonUser, 403, false}, {"admin", common.RoleAdminUser, 403, false}, {"root", common.RoleRootUser, 200, false}, {"revoked", common.RoleRootUser, 401, true}, {"root-pat", common.RoleRootUser, 403, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/log/diagnostics/auth-test", nil)
			if tc.role != 0 {
				user := model.User{Username: "diag-" + tc.name, AffCode: "diag-" + tc.name, Password: "unused-hash", Role: tc.role, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1}
				require.NoError(t, db.Create(&user).Error)
				bundle, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "diagnostics-test")
				require.NoError(t, err)
				req.Header.Set("Authorization", "Bearer "+bundle.AccessToken)
				if tc.name == "root" {
					rootToken = bundle.AccessToken
				}
				if tc.name == "root-pat" {
					raw := model.AccessTokenPrefix + strings.Repeat("a", 43)
					token := &model.UserAccessToken{Name: "diagnostic test", TokenHash: model.AccessTokenFingerprint(raw), TokenHint: model.AccessTokenHint(raw)}
					require.NoError(t, token.SetScopes([]string{"log:read"}))
					require.NoError(t, model.CreateUserAccessToken(user.Id, token, service.AccessTokenMaxPerUser))
					req.Header.Set("Authorization", "Bearer "+raw)
				}
				if tc.revoke {
					_, err = model.RevokeUserSession(user.Id, bundle.Session.SID, "test")
					require.NoError(t, err)
				}
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			assert.Equal(t, tc.status, response.Code)
			if tc.status == 200 {
				assert.Contains(t, response.Body.String(), "root-only")
				var audit model.AuditLog
				require.NoError(t, db.Where("action = ? AND success = ?", "relay_evidence.read", true).First(&audit).Error)
				assert.Equal(t, common.RoleRootUser, audit.ActorRole)
				encoded, err := common.Marshal(audit)
				require.NoError(t, err)
				assert.NotContains(t, string(encoded), "root-only")
			} else {
				assert.NotContains(t, response.Body.String(), "root-only")
			}
		})
	}
	t.Run("audit unavailable fails closed", func(t *testing.T) {
		require.NotEmpty(t, rootToken)
		require.NoError(t, db.Migrator().DropTable(&model.AuditLog{}))
		req := httptest.NewRequest(http.MethodGet, "/api/log/diagnostics/auth-test", nil)
		req.Header.Set("Authorization", "Bearer "+rootToken)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		assert.Equal(t, http.StatusServiceUnavailable, response.Code)
		assert.NotContains(t, response.Body.String(), "root-only")
	})

}

func TestRelayEvidenceReplicaHTTPProcess(t *testing.T) {
	if role := os.Getenv("RELAY_EVIDENCE_HTTP_ROLE"); role != "" {
		gin.SetMode(gin.TestMode)
		database, err := gorm.Open(sqlite.Open(os.Getenv("RELAY_EVIDENCE_HTTP_DB")), &gorm.Config{})
		require.NoError(t, err)
		model.DB, model.LOG_DB = database, database
		common.RedisEnabled, common.MemoryCacheEnabled = false, false
		common.SessionSecret = "synthetic-replica-session-secret"
		common.NodeName = "replica-" + role
		service.InitRelayDiagnosticStore()
		stopped := make(chan struct{})
		router := gin.New()
		router.GET("/api/log/diagnostics/:request_id", middleware.RootAuth(), GetRelayDiagnosticEvidence)
		router.POST("/test/failure", func(c *gin.Context) {
			c.Set(common.RequestIdKey, "shared-replica-request")
			service.StartRelayDiagnostics(c)
			defer service.FinishRelayDiagnostics(c)
			_, readErr := io.ReadAll(c.Request.Body)
			require.NoError(t, readErr)
			service.RecordRelayDiagnosticFailure(c, "upstream_response", errors.New("synthetic replica upstream failure"))
			c.JSON(http.StatusBadGateway, gin.H{"error": "Upstream request failed"})
		})
		router.GET("/test/stop", func(c *gin.Context) { c.Status(http.StatusOK); close(stopped) })
		server := httptest.NewServer(router)
		fmt.Println("REPLICA_READY=" + server.URL)
		<-stopped
		server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, service.DrainRelayEvidence(ctx))
		sqlDB, err := database.DB()
		require.NoError(t, err)
		require.NoError(t, sqlDB.Close())
		return
	}

	directory := t.TempDir()
	shared := filepath.Join(directory, "evidence")
	require.NoError(t, os.MkdirAll(shared, 0700))
	databasePath := filepath.Join(directory, "shared.db")
	database, err := gorm.Open(sqlite.Open(databasePath), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, database.AutoMigrate(&model.User{}, &model.UserSession{}, &model.UserAccessToken{}, &model.AuditLog{}))
	oldDB, oldLogDB, oldSecret := model.DB, model.LOG_DB, common.SessionSecret
	oldRedis, oldMemory := common.RedisEnabled, common.MemoryCacheEnabled
	model.DB, model.LOG_DB = database, database
	common.SessionSecret = "synthetic-replica-session-secret"
	common.RedisEnabled, common.MemoryCacheEnabled = false, false
	t.Cleanup(func() {
		model.DB, model.LOG_DB = oldDB, oldLogDB
		common.SessionSecret = oldSecret
		common.RedisEnabled, common.MemoryCacheEnabled = oldRedis, oldMemory
		sqlDB, _ := database.DB()
		_ = sqlDB.Close()
	})
	user := model.User{Username: "replica-root", AffCode: "replica-root", Password: "unused-hash", Role: common.RoleRootUser, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1}
	require.NoError(t, database.Create(&user).Error)
	session, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "replica-test")
	require.NoError(t, err)

	writer, writerURL, writerOutput := startRelayEvidenceHTTPReplica(t, "writer", databasePath, shared)
	reader, readerURL, readerOutput := startRelayEvidenceHTTPReplica(t, "reader", databasePath, shared)
	response, err := http.Post(writerURL+"/test/failure", "application/json", strings.NewReader(`{"messages":[{"content":"synthetic replica input"}]}`))
	require.NoError(t, err)
	require.Equal(t, http.StatusBadGateway, response.StatusCode)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	stopRelayEvidenceHTTPReplica(t, writer, writerURL, writerOutput)
	for stage := range 2 {
		request, err := http.NewRequest(http.MethodGet, readerURL+"/api/log/diagnostics/shared-replica-request", nil)
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+session.AccessToken)
		response, err = http.DefaultClient.Do(request)
		require.NoError(t, err)
		data, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusOK, response.StatusCode, string(data))
		assert.Contains(t, string(data), "replica-writer")
		assert.Contains(t, string(data), "synthetic replica input")
		assert.Contains(t, string(data), "synthetic replica upstream failure")
		stopRelayEvidenceHTTPReplica(t, reader, readerURL, readerOutput)
		if stage == 0 {
			reader, readerURL, readerOutput = startRelayEvidenceHTTPReplica(t, "reader-restarted", databasePath, shared)
		}
	}
	var audits int64
	require.NoError(t, database.Model(&model.AuditLog{}).Where("action = ? AND success = ?", "relay_evidence.read", true).Count(&audits).Error)
	assert.EqualValues(t, 2, audits)
}

// These fixtures use readiness messages and HTTP shutdown acknowledgements;
// there are no sleeps or elapsed-time assumptions in the replica assertions.
func startRelayEvidenceHTTPReplica(t *testing.T, role, databasePath, shared string) (*exec.Cmd, string, *bytes.Buffer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRelayEvidenceReplicaHTTPProcess$")
	command.Env = append(os.Environ(), "RELAY_EVIDENCE_HTTP_ROLE="+role, "RELAY_EVIDENCE_HTTP_DB="+databasePath, "RELAY_DIAGNOSTICS_DIR="+shared, "RELAY_DIAGNOSTICS_CAPTURE=errors")
	output := &bytes.Buffer{}
	command.Stderr = output
	stdout, err := command.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	line, err := bufio.NewReader(stdout).ReadString('\n')
	require.NoError(t, err, output.String())
	require.True(t, strings.HasPrefix(line, "REPLICA_READY="), line)
	go func() { _, _ = io.Copy(io.Discard, stdout) }()
	return command, strings.TrimSpace(strings.TrimPrefix(line, "REPLICA_READY=")), output
}

func stopRelayEvidenceHTTPReplica(t *testing.T, command *exec.Cmd, url string, output *bytes.Buffer) {
	t.Helper()
	response, err := http.Get(url + "/test/stop")
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.NoError(t, command.Wait(), output.String())
}
