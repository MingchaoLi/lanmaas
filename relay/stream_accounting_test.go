package relay

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	claudechannel "github.com/QuantumNous/new-api/relay/channel/claude"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/model_setting"
	hosttypes "github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const streamAccountingPrefix = "data: {\"type\":\"message_start\",\"message\":{\"id\":\"synthetic-message\",\"model\":\"synthetic-model\",\"usage\":{\"input_tokens\":100}}}\n\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n"
const streamAccountingTerminal = "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":20}}\n\ndata: {\"type\":\"message_stop\"}\n\n"

const streamAccountingError = `{"request_id":"synthetic-request","code":"vendor_error","message":"synthetic upstream failure"}`

func TestStreamFailureAccountingDatabaseMatrix(t *testing.T) {
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 5
	t.Cleanup(func() { constant.StreamingTimeout = oldTimeout })
	for _, dialect := range []common.DatabaseType{common.DatabaseTypeSQLite, common.DatabaseTypeMySQL, common.DatabaseTypePostgreSQL} {
		t.Run(string(dialect), func(t *testing.T) {
			var driver gorm.Dialector = sqlite.Open(filepath.Join(t.TempDir(), "stream.db"))
			if dialect != common.DatabaseTypeSQLite {
				dsn := os.Getenv("TEST_STREAM_ACCOUNTING_" + strings.ToUpper(string(dialect)) + "_DSN")
				if dsn == "" {
					t.Skip("isolated database not configured")
				}
				if dialect == common.DatabaseTypeMySQL {
					driver = mysql.Open(dsn)
				} else {
					driver = postgres.New(postgres.Config{DSN: dsn, PreferSimpleProtocol: true})
				}
			}
			db, err := gorm.Open(driver, &gorm.Config{})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			if dialect == common.DatabaseTypeSQLite {
				sqlDB.SetMaxOpenConns(1)
			} else {
				sqlDB.SetMaxOpenConns(4)
			}
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			logDB := db
			logDSN := os.Getenv("TEST_STREAM_ACCOUNTING_" + strings.ToUpper(string(dialect)) + "_LOG_DSN")
			if logDSN != "" || dialect == common.DatabaseTypeSQLite {
				var logDriver gorm.Dialector = sqlite.Open(filepath.Join(t.TempDir(), "stream-log.db"))
				if dialect == common.DatabaseTypeMySQL {
					logDriver = mysql.Open(logDSN)
				} else if dialect == common.DatabaseTypePostgreSQL {
					logDriver = postgres.New(postgres.Config{DSN: logDSN, PreferSimpleProtocol: true})
				}
				logDB, err = gorm.Open(logDriver, &gorm.Config{})
				require.NoError(t, err)
				logSQL, err := logDB.DB()
				require.NoError(t, err)
				logSQL.SetMaxOpenConns(1)
				t.Cleanup(func() { require.NoError(t, logSQL.Close()) })
			}

			oldDataExport := common.DataExportEnabled
			common.DataExportEnabled = true
			oldCache := model.CacheQuotaData
			model.CacheQuotaData = make(map[string]*model.QuotaData)
			t.Cleanup(func() { common.DataExportEnabled = oldDataExport; model.CacheQuotaData = oldCache })
			oldDB, oldLog := model.DB, model.LOG_DB
			oldMainType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
			oldRedis, oldMemory, oldBatch, oldLogEnabled := common.RedisEnabled, common.MemoryCacheEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled
			model.DB, model.LOG_DB = db, logDB
			common.SetDatabaseTypes(dialect, dialect)
			common.RedisEnabled, common.MemoryCacheEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled = false, false, false, true
			t.Cleanup(func() {
				model.DB, model.LOG_DB = oldDB, oldLog
				common.SetDatabaseTypes(oldMainType, oldLogType)
				common.RedisEnabled, common.MemoryCacheEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled = oldRedis, oldMemory, oldBatch, oldLogEnabled
			})
			require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Channel{}, &model.SubscriptionPlan{}, &model.UserSubscription{}, &model.SubscriptionPreConsumeRecord{}, &model.QuotaData{}, &model.QuotaDataArchive{}, &model.QuotaDataWriterLock{}, &model.QuotaDataBatchReceipt{}))
			require.NoError(t, db.AutoMigrate(&model.DashboardTokenCorrection{}, &model.DashboardRebuiltQuotaHour{}, &model.DashboardRebuiltQuotaData{}))
			require.NoError(t, logDB.AutoMigrate(&model.Log{}))
			versionQuery := "SELECT version()"
			if dialect == common.DatabaseTypeSQLite {
				versionQuery = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			var logVersion string
			require.NoError(t, logDB.Raw(versionQuery).Scan(&logVersion).Error)
			t.Logf("database=%s version=%s logVersion=%s separateLog=%t", dialect, version, logVersion, db != logDB)
			for _, funding := range []string{"wallet_only", "subscription_only"} {
				for _, tc := range []struct {
					name, contentType, body string
					wantErr, committed      bool
					wantCharge              int
					estimated               bool
				}{
					{"json_error", "application/json", streamAccountingError, true, false, 0, false},
					{"retry_success", "application/json", streamAccountingError, false, true, 120, false},
					{"metadata_error", "text/event-stream", strings.Split(streamAccountingPrefix, "data: {\"type\":\"content_block_delta\"")[0] + "data: " + streamAccountingError + "\n\n", true, true, 0, false},
					{"cancelled_partial", "text/event-stream", streamAccountingPrefix, false, true, 102, true},
					{"partial_error", "text/event-stream", streamAccountingPrefix + "data: " + streamAccountingError + "\n\n", true, true, 0, false},
					{"inflight_upgrade", "text/event-stream", streamAccountingPrefix, false, true, 102, true},
					{"missing_terminal", "text/event-stream", streamAccountingPrefix, false, true, 102, true},
					{"vendor_usage", "text/event-stream", streamAccountingPrefix + "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":20}}\n\ndata: {\"type\":\"message_stop\"}\n\n", false, true, 120, false},
				} {
					t.Run(funding+"/"+tc.name, func(t *testing.T) {
						if dialect == common.DatabaseTypeSQLite && funding == "subscription_only" && tc.wantErr {
							t.Skip("legacy subscription refund opens a nested transaction on the same database")
						}
						const starting = 10000
						label := strings.TrimSuffix(funding, "_only") + "_" + tc.name
						user := model.User{Username: label, AffCode: label, Quota: starting, Status: common.UserStatusEnabled, Group: "default"}
						require.NoError(t, db.Create(&user).Error)
						token := model.Token{UserId: user.Id, Key: label, Name: label, RemainQuota: starting, Status: common.TokenStatusEnabled}
						require.NoError(t, db.Create(&token).Error)
						channel := model.Channel{Name: label, Key: "synthetic-channel-key", Status: common.ChannelStatusEnabled}
						require.NoError(t, db.Create(&channel).Error)
						plan := model.SubscriptionPlan{Title: label, Enabled: true, QuotaResetPeriod: model.SubscriptionResetNever}
						require.NoError(t, db.Create(&plan).Error)
						model.InvalidateSubscriptionPlanCache(plan.Id)
						sub := model.UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: starting, Status: "active", StartTime: time.Now().Unix(), EndTime: time.Now().Add(time.Hour).Unix()}
						require.NoError(t, db.Create(&sub).Error)
						t.Cleanup(func() {
							require.NoError(t, logDB.Where("user_id = ?", user.Id).Delete(&model.Log{}).Error)
							require.NoError(t, db.Where("user_id = ?", user.Id).Delete(&model.QuotaData{}).Error)
							require.NoError(t, db.Where("user_id = ?", user.Id).Delete(&model.SubscriptionPreConsumeRecord{}).Error)
							require.NoError(t, db.Delete(&sub).Error)
							require.NoError(t, db.Delete(&plan).Error)
							require.NoError(t, db.Unscoped().Delete(&token).Error)
							require.NoError(t, db.Unscoped().Delete(&user).Error)
							require.NoError(t, db.Delete(&channel).Error)
						})
						response := httptest.NewRecorder()
						c, _ := gin.CreateTestContext(response)
						c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
						var cancel context.CancelFunc
						if tc.name == "cancelled_partial" {
							var requestContext context.Context
							requestContext, cancel = context.WithCancel(c.Request.Context())
							defer cancel()
							c.Request = c.Request.WithContext(requestContext)
							c.Writer = &cancelStreamAccountingWriter{ResponseWriter: c.Writer, cancel: cancel}
						}
						info := &relaycommon.RelayInfo{UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, RequestId: label, UserGroup: "default", UsingGroup: "default", OriginModelName: "synthetic-model", StartTime: time.Now(), ForcePreConsume: true, IsStream: true, RelayFormat: types.RelayFormatClaude, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id, ChannelType: constant.ChannelTypeAnthropic, UpstreamModelName: "synthetic-model"}, UserSetting: dto.UserSetting{BillingPreference: funding}, PriceData: hosttypes.PriceData{ModelRatio: 1, CompletionRatio: 1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}}}
						info.SetEstimatePromptTokens(100)
						require.Nil(t, service.PreConsumeBilling(c, 200, info))
						if tc.name == "inflight_upgrade" {
							// Reservation is already held by the draining old request.
							for _, field := range []string{"TokenUsageVersion", "VerifiedCount", "VerifiedRawTokens", "VerifiedTotalTokens"} {
								require.NoError(t, db.Migrator().DropColumn(&model.QuotaData{}, field))
							}
							history := model.QuotaData{UserID: 900000001, Username: "archived-owner", ModelName: "history", CreatedAt: 3600, Count: 7, Quota: 5597, TokenUsed: 297}
							require.NoError(t, db.Omit("TokenUsageVersion", "VerifiedCount", "VerifiedRawTokens", "VerifiedTotalTokens").Create(&history).Error)
							historicalLog := model.Log{UserId: 900000001, Username: "archived-owner", ModelName: "history", CreatedAt: 3601, Type: 2, Quota: 5597, PromptTokens: 155, CompletionTokens: 142}
							require.NoError(t, logDB.Create(&historicalLog).Error)
							t.Cleanup(func() {
								require.NoError(t, db.Where("user_id = ?", 900000001).Delete(&model.QuotaData{}).Error)
								require.NoError(t, logDB.Delete(&historicalLog).Error)
							})
							require.Error(t, model.CheckQuotaDataReady(), "replica startup must wait for the dashboard schema migration")
							for range 2 {
								require.NoError(t, db.AutoMigrate(&model.QuotaData{}))
								require.NoError(t, model.CheckQuotaDataReady())
							}
							var preserved model.QuotaData
							require.NoError(t, db.First(&preserved, history.Id).Error)
							assert.Equal(t, history, preserved)
						}
						upstream := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{tc.contentType}}, Body: io.NopCloser(strings.NewReader(tc.body))}
						if cancel != nil {
							upstream.Body = &cancelledStreamAccountingBody{Reader: strings.NewReader(tc.body), ctx: c.Request.Context()}
						}
						usage, apiErr := claudechannel.ClaudeStreamHandler(c, upstream, info)
						if tc.name == "retry_success" {
							require.NotNil(t, apiErr)
							require.Nil(t, usage)
							assert.Equal(t, "synthetic-request", c.GetString(common.UpstreamRequestIdKey))
							assert.Equal(t, "retry", service.DecideRelayRetry(c, apiErr, 1).Action)
							var held model.Token
							require.NoError(t, db.First(&held, token.Id).Error)
							assert.Equal(t, starting-200, held.RemainQuota)
							service.ResetUpstreamRequestID(c)
							upstream = &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(streamAccountingPrefix + streamAccountingTerminal))}
							usage, apiErr = claudechannel.ClaudeStreamHandler(c, upstream, info)
						}
						assert.Equal(t, tc.wantErr, apiErr != nil)
						assert.Equal(t, tc.committed, c.Writer.Written())
						if tc.committed && apiErr != nil {
							assert.Equal(t, "response_committed", service.DecideRelayRetry(c, apiErr, 1).Reason)
							assert.NotContains(t, response.Body.String(), "message_stop")
							assert.NotContains(t, response.Body.String(), "[DONE]")
						}
						if apiErr != nil {
							require.Nil(t, usage)
							assert.Equal(t, "synthetic-request", c.GetString(common.UpstreamRequestIdKey))
							refunded := make(chan struct{}, 1)
							callback := "stream_refund_" + label
							require.NoError(t, db.Callback().Update().After("gorm:commit_or_rollback_transaction").Register(callback, func(tx *gorm.DB) {
								if tx.Statement.Table == "tokens" && tx.Error == nil {
									select {
									case refunded <- struct{}{}:
									default:
									}
								}
							}))
							defer db.Callback().Update().Remove(callback)
							RefundFailedRequestBilling(c, info, apiErr)
							select {
							case <-refunded:
							case <-time.After(5 * time.Second):
								t.Fatal("refund did not finish")
							}
						} else {
							require.NotNil(t, usage)
							service.PostTextConsumeQuota(c, info, usage, nil)
						}
						var storedUser model.User
						require.NoError(t, db.First(&storedUser, user.Id).Error)
						var storedToken model.Token
						require.NoError(t, db.First(&storedToken, token.Id).Error)
						var storedChannel model.Channel
						require.NoError(t, db.First(&storedChannel, channel.Id).Error)
						require.NoError(t, db.First(&sub, sub.Id).Error)
						wantWallet := starting - tc.wantCharge
						if funding == "subscription_only" {
							wantWallet = starting
							assert.EqualValues(t, tc.wantCharge, sub.AmountUsed)
						} else {
							assert.Zero(t, sub.AmountUsed)
						}
						assert.Equal(t, wantWallet, storedUser.Quota)
						assert.Equal(t, starting-tc.wantCharge, storedToken.RemainQuota)
						assert.Equal(t, tc.wantCharge, storedToken.UsedQuota)
						assert.Equal(t, tc.wantCharge, storedUser.UsedQuota)
						assert.EqualValues(t, tc.wantCharge, storedChannel.UsedQuota)
						wantCount := int64(1)
						if tc.wantCharge == 0 {
							wantCount = 0
						}
						assert.Equal(t, int(wantCount), storedUser.RequestCount)
						var logs []model.Log
						require.NoError(t, logDB.Where("user_id = ?", user.Id).Find(&logs).Error)
						require.Len(t, logs, int(wantCount))
						require.NoError(t, model.SaveQuotaDataCache())
						buckets, err := model.GetQuotaDataByUserId(user.Id, 0, time.Now().Add(time.Hour).Unix())
						require.NoError(t, err)
						var dashboardQuota, dashboardCount, dashboardTokens int
						for _, bucket := range buckets {
							dashboardQuota += bucket.Quota
							dashboardCount += bucket.Count
							dashboardTokens += bucket.TokenUsed
						}
						assert.Equal(t, tc.wantCharge, dashboardQuota)
						assert.Equal(t, int(wantCount), dashboardCount)
						assert.Equal(t, tc.wantCharge, dashboardTokens)
						if tc.name == "inflight_upgrade" {
							require.NoError(t, model.SaveQuotaDataCache())
							// Released old WHERE updates one historical row, then an
							// upgrade/restart must not replay the completed new charge.
							oldWrite := db.Model(&model.QuotaData{}).Where("user_id = ? and username = ? and model_name = ? and created_at = ? and use_group = ? and token_id = ? and channel_id = ? and node_name = ?", 900000001, "archived-owner", "history", 3600, "", 0, 0, "").Updates(map[string]any{"count": gorm.Expr("count + 1"), "quota": gorm.Expr("quota + 300"), "token_used": gorm.Expr("token_used + 30")})
							require.NoError(t, oldWrite.Error)
							assert.EqualValues(t, 1, oldWrite.RowsAffected)
							require.NoError(t, db.AutoMigrate(&model.QuotaData{}))
							require.NoError(t, model.CheckQuotaDataReady())
							require.NoError(t, model.SaveQuotaDataCache())
							require.NoError(t, db.First(&storedUser, user.Id).Error)
							require.NoError(t, db.First(&storedToken, token.Id).Error)
							assert.Equal(t, wantWallet, storedUser.Quota)
							assert.Equal(t, starting-tc.wantCharge, storedToken.RemainQuota)
							preserved, err := model.GetQuotaDataByUserId(900000001, 0, 7200)
							require.NoError(t, err)
							require.Len(t, preserved, 1)
							assert.Equal(t, 8, preserved[0].Count)
							assert.Equal(t, 5897, preserved[0].Quota)
							assert.Equal(t, 327, preserved[0].TokenUsed)
						}
						if len(logs) > 0 {
							assert.Equal(t, tc.wantCharge, logs[0].Quota)
							assert.Equal(t, tc.estimated, logs[0].TokenUsageStatistics().Estimated)
						}
					})
				}
			}
		})
	}
}

func TestForeignUpstreamTextCannotChargeGrokViolationFee(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	settings := model_setting.GetGrokSettings()
	previous := *settings
	settings.ViolationDeductionEnabled = true
	settings.ViolationDeductionAmount = 1
	t.Cleanup(func() { *settings = previous })
	for _, channelType := range []int{constant.ChannelTypeAnthropic, constant.ChannelTypeAli, constant.ChannelTypeOpenAI} {
		t.Run(fmt.Sprint(channelType), func(t *testing.T) {
			upstreamErr := types.WithOpenAIError(types.OpenAIError{Message: service.CSAMViolationMarker, Type: "upstream_error", Code: "vendor_error"}, 502)
			normalized := service.NormalizeViolationFeeError(upstreamErr, channelType)
			assert.Equal(t, types.ErrorCode("vendor_error"), normalized.GetErrorCode())
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: channelType}}
			assert.False(t, service.ChargeViolationFeeIfNeeded(c, info, normalized))
		})
	}
}

// The client cancels only after useful output has actually been written. The
// upstream reader then unblocks without sleeps or timing-dependent assertions.
type cancelStreamAccountingWriter struct {
	gin.ResponseWriter
	cancel context.CancelFunc
}

func (w *cancelStreamAccountingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if bytes.Contains(p, []byte(`"text":"hello"`)) {
		w.cancel()
	}
	return n, err
}

type cancelledStreamAccountingBody struct {
	*strings.Reader
	ctx context.Context
}

func (r *cancelledStreamAccountingBody) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		<-r.ctx.Done()
		return 0, r.ctx.Err()
	}
	return n, err
}
func (*cancelledStreamAccountingBody) Close() error { return nil }

func TestBillingSessionAcceptsAsynchronousFundingBatch(t *testing.T) {
	require.NoError(t, i18n.Init())
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "batch.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	previousDB, previousBatch, previousRedis := model.DB, common.BatchUpdateEnabled, common.RedisEnabled
	model.DB, common.BatchUpdateEnabled, common.RedisEnabled = db, true, false
	t.Cleanup(func() {
		model.DB, common.BatchUpdateEnabled, common.RedisEnabled = previousDB, previousBatch, previousRedis
		require.NoError(t, sqlDB.Close())
	})
	require.NoError(t, db.AutoMigrate(&model.User{}))
	user := model.User{Username: "batch-user", Quota: 1000, Group: "default"}
	require.NoError(t, db.Create(&user).Error)

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	info := &relaycommon.RelayInfo{UserId: user.Id, UserSetting: dto.UserSetting{BillingPreference: "wallet_only"}}
	require.Nil(t, service.PreConsumeBilling(c, 0, info))
	require.NotNil(t, info.Billing)
	require.NoError(t, service.SettleBilling(c, info, 0))
}
