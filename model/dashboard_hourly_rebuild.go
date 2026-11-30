package model

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type DashboardHourRebuildResult struct {
	RebuiltBuckets int    `json:"rebuilt_buckets"`
	UnverifiedLogs int64  `json:"unverified_logs"`
	SkippedReason  string `json:"skipped_reason,omitempty"`
	PauseReason    string `json:"pause_reason,omitempty"`
}

// RebuildDashboardUsageHour publishes one explicitly confirmed, closed hour.
// The original buckets remain intact. The task lease serializes publication
// with repairs on other runners, and the high-water ID freezes the source.
func RebuildDashboardUsageHour(ctx context.Context, hour, highWater int64, taskID, runnerID string, shouldPause func(context.Context) string) (DashboardHourRebuildResult, error) {
	var result DashboardHourRebuildResult
	if hour <= 0 || hour%dashboardHourSeconds != 0 || hour >= time.Now().Truncate(time.Hour).Unix() || highWater <= 0 {
		return result, errors.New("dashboard rebuild requires a closed hour and a positive log high-water ID")
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return result, errors.New("dashboard rebuild requires a log database with stable numeric log IDs")
	}
	check := func() error {
		if shouldPause != nil {
			if reason := shouldPause(ctx); reason != "" {
				result.PauseReason = reason
				return errDashboardTokenBackfillPaused
			}
		}
		return ctx.Err()
	}
	byKey := make(map[historicalDashboardKey]dashboardRebuildTotals)
	byModel := make(map[historicalDashboardKey]dashboardRebuildTotals)
	scan := func(tx *gorm.DB) error {
		source := tx.Where("id <= ?", highWater)
		return scanDashboardLogHour(ctx, source, hour, check, func(row Log) error {
			prompt, completion := int64(row.PromptTokens), int64(row.CompletionTokens)
			if prompt < 0 || completion < 0 || prompt > math.MaxInt64-completion || row.Quota < 0 {
				return errDashboardRebuildInvalidSource
			}
			var metadata tokenStatisticsMetadata
			if row.Other != "" && common.UnmarshalJsonStr(row.Other, &metadata) != nil {
				return errDashboardRebuildInvalidSource
			}
			stats := calculateTokenStatistics(row.PromptTokens, row.CompletionTokens, metadata)
			if stats.Version == 0 {
				if metadata.InputTotal != nil || (metadata.usageSemantic() == "anthropic" && metadata.CacheRead != nil) {
					return errDashboardRebuildInvalidSource
				}
				result.UnverifiedLogs++
			}
			rowTotal := dashboardRebuildTotals{count: 1, quota: int64(row.Quota), tokens: stats.Total}
			if stats.Version == 0 {
				rowTotal.unverified = 1
			}
			key := historicalDashboardKey{row.UserId, row.TokenId, row.ChannelId, row.Username, row.ModelName, row.Group}
			modelKey := historicalDashboardKey{userID: row.UserId, username: row.Username, model: row.ModelName}
			if !addDashboardRebuildTotals(byKey, key, rowTotal) || !addDashboardRebuildTotals(byModel, modelKey, rowTotal) {
				return errDashboardRebuildInvalidSource
			}
			return nil
		})
	}
	var err error
	if common.UsingLogDatabase(common.DatabaseTypeSQLite) {
		// Production SQLite write transactions start IMMEDIATE. Keep the
		// source snapshot deferred so a historical read never locks writers.
		err = LOG_DB.WithContext(ctx).Connection(func(conn *gorm.DB) error {
			if err := conn.Exec("BEGIN DEFERRED").Error; err != nil {
				return err
			}
			readErr := scan(conn)
			cleanupCtx, cleanup := context.WithTimeout(context.Background(), time.Second)
			defer cleanup()
			if err := conn.WithContext(cleanupCtx).Exec("ROLLBACK").Error; err != nil {
				return err
			}
			return readErr
		})
	} else {
		opt := &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
		err = LOG_DB.WithContext(ctx).Transaction(scan, opt)
	}
	if errors.Is(err, errDashboardTokenBackfillPaused) {
		return result, nil
	}
	if errors.Is(err, errDashboardRebuildInvalidSource) {
		result.SkippedReason = "invalid_log_usage"
		return result, nil
	}
	if err != nil {
		return result, err
	}
	// A late log invalidates the owner's closed-source assertion. Re-submit
	// after the interval is quiescent to obtain a fresh high-water mark.
	var late []Log
	verificationCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	err = LOG_DB.WithContext(verificationCtx).Select("id").
		Where("type = ? AND created_at >= ? AND created_at < ? AND id > ?", LogTypeConsume, hour, hour+dashboardHourSeconds, highWater).
		Limit(1).Find(&late).Error
	cancel()
	if err != nil {
		return result, err
	}
	if len(late) != 0 {
		result.SkippedReason = "logs_changed_after_cutoff"
		return result, nil
	}
	if err := check(); err != nil {
		if errors.Is(err, errDashboardTokenBackfillPaused) {
			return result, nil
		}
		return result, err
	}
	err = DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var lease SystemTaskLock
		err := lockForUpdate(tx).Where("task_id = ? AND locked_by = ? AND locked_until >= ?", taskID, runnerID, common.GetTimestamp()).Take(&lease).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrSystemTaskLockLost
		}
		if err != nil {
			return err
		}
		// Either existing reporting source can have facts missing from the
		// logs. Verify each separately to avoid counting a replacement twice.
		marker := DashboardRebuiltQuotaHour{CreatedAt: hour}
		for _, table := range []string{"quota_data", "dashboard_rebuilt_quota_data"} {
			var existing []DashboardRebuiltQuotaData
			if err := lockForUpdate(tx.Table(table)).Select("user_id", "username", "model_name", "use_group", "token_id", "channel_id", "count", "quota", "token_used").
				Where("created_at = ?", hour).Find(&existing).Error; err != nil {
				return err
			}
			if !dashboardRebuildCovers(existing, byKey, byModel) {
				result.SkippedReason = "source_does_not_cover_existing_usage"
				return nil
			}
			if table == "quota_data" {
				marker.SourceRows = int64(len(existing))
				for _, row := range existing {
					if row.Count > math.MaxInt64-marker.SourceCount || row.Quota > math.MaxInt64-marker.SourceQuota || row.TokenUsed > math.MaxInt64-marker.SourceTokens {
						result.SkippedReason = "invalid_original_hour_totals"
						return nil
					}
					marker.SourceCount += row.Count
					marker.SourceQuota += row.Quota
					marker.SourceTokens += row.TokenUsed
				}
			}
		}
		if len(byKey) == 0 {
			return nil
		}
		rebuilt := make([]DashboardRebuiltQuotaData, 0, len(byKey))
		for key, total := range byKey {
			rebuilt = append(rebuilt, DashboardRebuiltQuotaData{
				CreatedAt: hour, UserID: key.userID, Username: key.username, ModelName: key.model,
				UseGroup: key.group, TokenID: key.tokenID, ChannelID: key.channelID,
				Count: total.count, Quota: total.quota, TokenUsed: total.tokens, LegacyCount: &total.unverified,
			})
		}
		if err := tx.Where("created_at = ?", hour).Delete(&DashboardRebuiltQuotaData{}).Error; err != nil {
			return err
		}
		if err := tx.CreateInBatches(&rebuilt, 100).Error; err != nil {
			return err
		}
		if err := tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&marker).Error; err != nil {
			return err
		}
		result.RebuiltBuckets = len(rebuilt)
		return nil
	})
	return result, err
}

var errDashboardRebuildInvalidSource = errors.New("invalid log usage in dashboard source")

type dashboardRebuildTotals struct {
	count, quota, tokens, unverified int64
}

func addDashboardRebuildTotals(totals map[historicalDashboardKey]dashboardRebuildTotals, key historicalDashboardKey, row dashboardRebuildTotals) bool {
	old := totals[key]
	if row.count < 0 || row.quota < 0 || row.tokens < 0 ||
		row.count > math.MaxInt64-old.count || row.quota > math.MaxInt64-old.quota || row.tokens > math.MaxInt64-old.tokens {
		return false
	}
	totals[key] = dashboardRebuildTotals{old.count + row.count, old.quota + row.quota, old.tokens + row.tokens, old.unverified + row.unverified}
	return true
}

func dashboardRebuildCovers(existing []DashboardRebuiltQuotaData, byKey, byModel map[historicalDashboardKey]dashboardRebuildTotals) bool {
	keys := make(map[historicalDashboardKey]dashboardRebuildTotals)
	models := make(map[historicalDashboardKey]dashboardRebuildTotals)
	for _, row := range existing {
		modelKey := historicalDashboardKey{userID: row.UserID, username: row.Username, model: row.ModelName}
		key := historicalDashboardKey{row.UserID, row.TokenID, row.ChannelID, row.Username, row.ModelName, row.UseGroup}
		total := dashboardRebuildTotals{count: row.Count, quota: row.Quota, tokens: row.TokenUsed}
		if !addDashboardRebuildTotals(models, modelKey, total) {
			return false
		}
		// Old buckets carry only user/model. Validate their totals alongside
		// other old buckets without assuming how their requests were routed.
		if key != modelKey && !addDashboardRebuildTotals(keys, key, total) {
			return false
		}
	}
	for _, pair := range [][2]map[historicalDashboardKey]dashboardRebuildTotals{{keys, byKey}, {models, byModel}} {
		for key, old := range pair[0] {
			source := pair[1][key]
			if source.count < old.count || source.quota < old.quota ||
				(source.count == old.count && source.quota != old.quota) || (source.unverified > 0 && source.tokens < old.tokens) {
				return false
			}
		}
	}
	return true
}
