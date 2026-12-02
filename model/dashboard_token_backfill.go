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

const dashboardHourSeconds = int64(time.Hour / time.Second)
const dashboardLogPageSize = 250

var errDashboardTokenBackfillPaused = errors.New("dashboard token backfill paused")

// DashboardTokenCorrection records a historical replacement without modifying
// the original bucket. The read-side match invalidates a stale correction if
// an old replica flushes additional data after the hour was inspected.
type DashboardTokenCorrection struct {
	BucketID        int   `gorm:"primaryKey;autoIncrement:false"`
	SourceCount     int   `gorm:"not null"`
	SourceQuota     int   `gorm:"not null"`
	SourceTokens    int   `gorm:"not null"`
	CorrectedTokens int64 `gorm:"not null"`
	LegacyCount     *int64
}

type DashboardTokenBackfillState struct {
	StartHour  int64 `gorm:"primaryKey;autoIncrement:false"`
	BeforeHour int64 `gorm:"not null"`
	NextBefore int64 `gorm:"not null"`
}

// DashboardRebuiltQuotaData holds closed hours recomputed from complete logs.
// Consume logs do not prove which node served them, so this table has no node.
type DashboardRebuiltQuotaData struct {
	ID          int64  `gorm:"primaryKey"`
	CreatedAt   int64  `gorm:"not null;index:idx_dashboard_rebuilt_created_at;autoCreateTime:false"`
	UserID      int    `gorm:"not null"`
	Username    string `gorm:"size:64"`
	ModelName   string `gorm:"size:64"`
	UseGroup    string `gorm:"size:64"`
	TokenID     int    `gorm:"not null"`
	ChannelID   int    `gorm:"not null"`
	Count       int64  `gorm:"not null"`
	Quota       int64  `gorm:"not null"`
	TokenUsed   int64  `gorm:"not null"`
	LegacyCount *int64
}

// DashboardRebuiltQuotaHour certifies the original bucket state when the hour
// was rebuilt. A late flush invalidates the replacement without hiding data.
type DashboardRebuiltQuotaHour struct {
	CreatedAt    int64 `gorm:"primaryKey;autoIncrement:false;autoCreateTime:false"`
	SourceRows   int64 `gorm:"not null"`
	SourceCount  int64 `gorm:"not null"`
	SourceQuota  int64 `gorm:"not null"`
	SourceTokens int64 `gorm:"not null"`
}

type DashboardTokenBackfillResult struct {
	Done             bool   `json:"done"`
	Hour             int64  `json:"hour,omitempty"`
	UpdatedBuckets   int    `json:"updated_buckets"`
	UnmatchedBuckets int    `json:"unmatched_buckets"`
	UnverifiedLogs   int64  `json:"unverified_logs"`
	PauseReason      string `json:"pause_reason,omitempty"`
}

func quotaDataReport(startTime, endTime int64, filters ...clause.Expression) (*gorm.DB, string) {
	// MySQL versions that materialize UNION queries must restrict both source
	// branches before the union, including user- and model-specific filters.
	conditions := clause.And(filters...)
	query := DB.Table("quota_data").Where("quota_data.created_at >= ? AND quota_data.created_at <= ?", startTime, endTime).Where(conditions)
	// The hour marker is indexed by time. Keep ordinary reports on the direct
	// aggregate query when there are no repairs to apply, without relying on
	// which process ran the repair or how the gateway was configured.
	var history struct{ Rebuilt, Corrected bool }
	if err := DB.Raw(`SELECT
		EXISTS (SELECT 1 FROM dashboard_rebuilt_quota_hours WHERE created_at >= ? AND created_at <= ?) AS rebuilt,
		EXISTS (SELECT 1 FROM dashboard_token_corrections) AS corrected`, startTime, endTime).Scan(&history).Error; err != nil {
		query.AddError(err)
		return query, quotaReportSums
	}
	if !history.Rebuilt && !history.Corrected {
		return query, quotaReportSums
	}
	const correctedTokens = "coalesce(correction.corrected_tokens, " + quotaNormalizedTokens + ")"
	const correctedLegacyCount = "CASE WHEN correction.bucket_id IS NULL THEN " + quotaLegacyCount + " ELSE coalesce(correction.legacy_count, quota_data.count) END"
	query = query.Joins(`LEFT JOIN dashboard_token_corrections AS correction
		ON correction.bucket_id = quota_data.id
		AND correction.source_count = quota_data.count
		AND correction.source_quota = quota_data.quota
		AND correction.source_tokens = quota_data.token_used`)
	if !history.Rebuilt {
		return query, "sum(" + correctedTokens + ") as token_used, min(case when (" + correctedLegacyCount +
			") = 0 then 1 else 0 end) as token_usage_version, sum(" + correctedLegacyCount + ") as legacy_count"
	}
	validHours := DB.Table("dashboard_rebuilt_quota_hours AS rebuilt_hour").Select("rebuilt_hour.created_at").
		Joins("LEFT JOIN quota_data AS source ON source.created_at = rebuilt_hour.created_at").
		Where("rebuilt_hour.created_at >= ? AND rebuilt_hour.created_at <= ?", startTime, endTime).
		Group("rebuilt_hour.created_at, rebuilt_hour.source_rows, rebuilt_hour.source_count, rebuilt_hour.source_quota, rebuilt_hour.source_tokens").
		Having(`count(source.id) = rebuilt_hour.source_rows AND coalesce(sum(source.count), 0) = rebuilt_hour.source_count
			AND coalesce(sum(source.quota), 0) = rebuilt_hour.source_quota AND coalesce(sum(source.token_used), 0) = rebuilt_hour.source_tokens`)
	original := query.Select(`quota_data.user_id, quota_data.username, quota_data.model_name, quota_data.created_at,
		quota_data.use_group, quota_data.token_id, quota_data.channel_id, quota_data.node_name, quota_data.count,
		quota_data.quota, `+correctedTokens+` AS token_used, `+correctedLegacyCount+` AS legacy_count`).
		Where("quota_data.created_at NOT IN (?)", validHours)
	rebuilt := DB.Table("dashboard_rebuilt_quota_data AS quota_data").
		Select("user_id, username, model_name, created_at, use_group, token_id, channel_id, '' AS node_name, count, quota, token_used, coalesce(legacy_count, count) AS legacy_count").
		Where("quota_data.created_at >= ? AND quota_data.created_at <= ? AND quota_data.created_at IN (?)", startTime, endTime, validHours).
		Where(conditions)
	return DB.Table("(? UNION ALL ?) AS quota_data", original, rebuilt),
		"sum(token_used) as token_used, min(case when legacy_count = 0 then 1 else 0 end) as token_usage_version, sum(legacy_count) as legacy_count"
}

type historicalDashboardKey struct {
	userID, tokenID, channelID int
	username, model, group     string
}

type historicalDashboardTotals struct {
	count, quota, raw, corrected, unverified int64
	invalid                                  bool
}

// DashboardBackfillLatestLogID samples the shared log table's primary key
// without reading request payloads or scanning a window of historical logs.
func DashboardBackfillLatestLogID(ctx context.Context) (int64, error) {
	var id sql.NullInt64
	err := LOG_DB.WithContext(ctx).Model(&Log{}).Select("max(id)").Scan(&id).Error
	return id.Int64, err
}

// RunDashboardTokenBackfill processes at most one frozen historical hour. The
// cursor and corrections commit together on the main DB. LOG_DB is read only.
func RunDashboardTokenBackfill(ctx context.Context, startHour, beforeHour int64, shouldPause func(context.Context) string) (DashboardTokenBackfillResult, error) {
	result := DashboardTokenBackfillResult{}
	if startHour <= 0 || startHour%dashboardHourSeconds != 0 || beforeHour%dashboardHourSeconds != 0 {
		return result, errors.New("dashboard backfill requires positive, hour-aligned timestamps")
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return result, errors.New("dashboard token backfill requires a log database with stable numeric log IDs")
	}
	if beforeHour <= startHour {
		result.Done = true
		return result, nil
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
	if err := check(); err != nil {
		if errors.Is(err, errDashboardTokenBackfillPaused) {
			return result, nil
		}
		return result, err
	}

	db := DB.WithContext(ctx)
	state := DashboardTokenBackfillState{StartHour: startHour}
	found := db.Where("start_hour = ?", startHour).Limit(1).Find(&state)
	if found.Error != nil {
		return result, found.Error
	}
	if found.RowsAffected == 0 {
		state.BeforeHour, state.NextBefore = beforeHour, beforeHour
		if err := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&state).Error; err != nil {
			return result, err
		}
		if err := db.First(&state, "start_hour = ?", startHour).Error; err != nil {
			return result, err
		}
	}
	if state.NextBefore <= startHour {
		result.Done = true
		return result, nil
	}

	var hour sql.NullInt64
	// Bound the scan on every run too, in case hosts disagree about the clock.
	end := min(state.NextBefore, state.BeforeHour)
	if beforeHour < end {
		return result, errors.New("dashboard backfill clock is behind recorded progress")
	}
	if err := db.Model(&QuotaData{}).Select("max(created_at)").
		Where("created_at >= ? AND created_at < ?", startHour, end).Scan(&hour).Error; err != nil {
		return result, err
	}
	if !hour.Valid {
		if err := check(); err != nil {
			if errors.Is(err, errDashboardTokenBackfillPaused) {
				return result, nil
			}
			return result, err
		}
		updated := db.Model(&DashboardTokenBackfillState{}).
			Where("start_hour = ? AND next_before = ?", startHour, state.NextBefore).
			Update("next_before", startHour)
		result.Done = updated.RowsAffected == 1
		return result, updated.Error
	}
	result.Hour = hour.Int64
	if hour.Int64%dashboardHourSeconds != 0 {
		return result, errors.New("dashboard backfill found an unaligned bucket")
	}
	var buckets []QuotaData
	if err := db.Select("id", "user_id", "username", "model_name", "use_group", "token_id", "channel_id", "count", "quota", "token_used").
		Where("created_at = ?", hour.Int64).Find(&buckets).Error; err != nil {
		return result, err
	}

	corrections, err := collectDashboardTokenCorrections(ctx, hour.Int64, buckets, &result, check)
	if err == nil {
		err = check()
	}
	if errors.Is(err, errDashboardTokenBackfillPaused) {
		result.UpdatedBuckets = 0
		return result, nil
	}
	if err != nil {
		return result, err
	}

	err = db.Transaction(func(tx *gorm.DB) error {
		// The first statement is a write to avoid a read-to-write upgrade under
		// SQLite. A competing or expired runner can never publish twice.
		updated := tx.Model(&DashboardTokenBackfillState{}).
			Where("start_hour = ? AND next_before = ?", startHour, state.NextBefore).
			Update("next_before", hour.Int64)
		if updated.Error != nil {
			return updated.Error
		}
		if updated.RowsAffected == 0 {
			return errors.New("dashboard backfill cursor changed")
		}
		if len(corrections) == 0 {
			return nil
		}
		return tx.Clauses(clause.OnConflict{UpdateAll: true}).
			CreateInBatches(&corrections, 100).Error
	})
	return result, err
}

func collectDashboardTokenCorrections(ctx context.Context, hour int64, buckets []QuotaData, result *DashboardTokenBackfillResult, check func() error) ([]DashboardTokenCorrection, error) {
	coarseCounts := make(map[historicalDashboardKey]int)
	bucketCounts := make(map[historicalDashboardKey]int)
	for _, bucket := range buckets {
		coarse := historicalDashboardKey{userID: bucket.UserID, username: bucket.Username, model: bucket.ModelName}
		coarseCounts[coarse]++
		bucketCounts[historicalDashboardKey{bucket.UserID, bucket.TokenID, bucket.ChannelID, bucket.Username, bucket.ModelName, bucket.UseGroup}]++
	}
	totals := make(map[historicalDashboardKey]historicalDashboardTotals)
	err := scanDashboardLogHour(ctx, LOG_DB, hour, check, func(row Log) error {
		coarse := historicalDashboardKey{userID: row.UserId, username: row.Username, model: row.ModelName}
		key := historicalDashboardKey{row.UserId, row.TokenId, row.ChannelId, row.Username, row.ModelName, row.Group}
		if coarseCounts[coarse] == 1 && bucketCounts[coarse] == 1 {
			// Older versions grouped by user/model without group, token,
			// channel or node. A coarse bucket mixed with detailed buckets
			// has no reliable way to attribute the same logs.
			key = coarse
		}
		if bucketCounts[key] != 1 || (key == coarse && coarseCounts[coarse] != 1) {
			return nil
		}
		total := totals[key]
		prompt, completion := int64(row.PromptTokens), int64(row.CompletionTokens)
		if prompt < 0 || completion < 0 || row.Quota < 0 || prompt > math.MaxInt64-completion {
			total.invalid = true
			totals[key] = total
			return nil
		}
		raw := prompt + completion
		stats := row.TokenUsageStatistics()
		if stats.Version == 0 {
			total.unverified++
		}
		if raw > math.MaxInt64-total.raw || stats.Total > math.MaxInt64-total.corrected ||
			int64(row.Quota) > math.MaxInt64-total.quota {
			total.invalid = true
			totals[key] = total
			return nil
		}
		total.count++
		total.raw += raw
		total.corrected += stats.Total
		total.quota += int64(row.Quota)
		totals[key] = total
		return nil
	})
	if err != nil {
		return nil, err
	}

	var corrections []DashboardTokenCorrection
	for _, bucket := range buckets {
		key := historicalDashboardKey{bucket.UserID, bucket.TokenID, bucket.ChannelID, bucket.Username, bucket.ModelName, bucket.UseGroup}
		total, ok := totals[key]
		// Consume logs do not carry a reliable historical node ID. When
		// more than one stored node shares a key, never allocate by guess.
		if !ok || total.invalid || bucketCounts[key] != 1 ||
			total.count != int64(bucket.Count) || total.quota != int64(bucket.Quota) || total.raw != int64(bucket.TokenUsed) {
			result.UnmatchedBuckets++
			continue
		}
		result.UnverifiedLogs += total.unverified
		if total.corrected == total.raw {
			continue
		}
		corrections = append(corrections, DashboardTokenCorrection{
			BucketID: bucket.Id, SourceCount: bucket.Count, SourceQuota: bucket.Quota,
			SourceTokens: bucket.TokenUsed, CorrectedTokens: total.corrected, LegacyCount: &total.unverified,
		})
	}
	result.UpdatedBuckets = len(corrections)
	return corrections, nil
}

// scanDashboardLogHour streams one hour in finite keyset pages. Callers
// choose their log snapshot and can stop before each page.
func scanDashboardLogHour(ctx context.Context, source *gorm.DB, hour int64, check func() error, visit func(Log) error) error {
	lastTime, lastID := hour-1, 0
	for {
		if err := check(); err != nil {
			return err
		}
		var rows []Log
		pageCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
		err := source.WithContext(pageCtx).
			Select("id", "created_at", "user_id", "username", "model_name", "group", "token_id", "channel_id", "quota", "prompt_tokens", "completion_tokens", "other").
			Where("type = ? AND created_at >= ? AND created_at < ?", LogTypeConsume, max(hour, lastTime), hour+dashboardHourSeconds).
			Where("(created_at > ? OR (created_at = ? AND id > ?))", lastTime, lastTime, lastID).
			Order("created_at, type, id").Limit(dashboardLogPageSize).Find(&rows).Error
		cancel()
		if err != nil {
			return err
		}
		for _, row := range rows {
			if err := visit(row); err != nil {
				return err
			}
		}
		if len(rows) < dashboardLogPageSize {
			return nil
		}
		last := rows[len(rows)-1]
		lastTime, lastID = last.CreatedAt, last.Id
		yield := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			yield.Stop()
			return ctx.Err()
		case <-yield.C:
		}
	}
}
