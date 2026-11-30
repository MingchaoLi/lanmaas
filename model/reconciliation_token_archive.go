package model

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

type ReconciliationTokenDayResult struct {
	RebuiltBuckets   int    `json:"rebuilt_buckets"`
	UnmatchedBuckets int    `json:"unmatched_buckets"`
	UnverifiedLogs   int64  `json:"unverified_logs"`
	SkippedReason    string `json:"skipped_reason,omitempty"`
	PauseReason      string `json:"pause_reason,omitempty"`
}

type reconciliationTokenDimension struct {
	userID    int
	modelName string
}

type reconciliationTokenTotals struct {
	count, quota, tokens, unverified int64
	invalid                          bool
}

const reconciliationTokenMaxDayGroups = 100_000

var errReconciliationTokenReadPaused = errors.New("reconciliation token archive paused")

// FindNextReconciliationTokenDay limits automatic enrichment to the recent
// archived dates requested by the caller. A completed check is terminal for
// automatic scheduling, even when historical logs did not cover every row.
func FindNextReconciliationTokenDay(ctx context.Context, earliest int64) (int64, error) {
	state, err := GetReconciliationArchiveState(ctx)
	if err != nil || state == nil {
		return 0, err
	}
	var candidates []int64
	err = LOG_DB.WithContext(ctx).Model(&ReconciliationDailySummary{}).
		Where("day_start >= ? AND day_start <= ? AND token_checked_at IS NULL", max(earliest, state.SummaryStart), state.ArchivedThrough).
		Order("day_start ASC").Limit(1).Pluck("day_start", &candidates).Error
	if err != nil || len(candidates) == 0 {
		return 0, err
	}
	return candidates[0], nil
}

// RebuildReconciliationTokenDay enriches an existing day without recreating
// monetary rows from potentially expired logs. The existing archive remains
// authoritative for both charges and the number of consume records.
func RebuildReconciliationTokenDay(ctx context.Context, dayStart int64, shouldPause func(context.Context) string) (ReconciliationTokenDayResult, error) {
	return RebuildReconciliationTokenDayThrough(ctx, dayStart, 0, shouldPause)
}

// RebuildReconciliationTokenDayThrough uses a shared log snapshot when cutoff
// is positive. A zero cutoff captures the latest log ID for this day alone.
func RebuildReconciliationTokenDayThrough(ctx context.Context, dayStart, cutoff int64, shouldPause func(context.Context) string) (ReconciliationTokenDayResult, error) {
	var result ReconciliationTokenDayResult
	day := reconciliationLocalDayStart(dayStart)
	dayEnd := common.ReconciliationNextDay(day).Unix()
	if dayStart <= 0 || dayStart != day.Unix() || dayEnd > time.Now().Unix() {
		return result, errors.New("reconciliation token archive requires a closed local day")
	}
	state, err := GetReconciliationArchiveState(ctx)
	if err != nil {
		return result, err
	}
	if state == nil || dayStart < state.SummaryStart || dayStart > state.ArchivedThrough {
		result.SkippedReason = "day_not_archived"
		return result, nil
	}
	check := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if shouldPause != nil {
			if reason := shouldPause(ctx); reason != "" {
				result.PauseReason = reason
				return errReconciliationTokenReadPaused
			}
		}
		return nil
	}
	if err = check(); err != nil {
		if errors.Is(err, errReconciliationTokenReadPaused) {
			return result, nil
		}
		return result, err
	}

	db := LOG_DB.WithContext(ctx)
	var archived []ReconciliationDailySummary
	if err = db.Where("day_start = ?", dayStart).Order("id ASC").Limit(reconciliationTokenMaxDayGroups + 1).Find(&archived).Error; err != nil {
		return result, err
	}
	if len(archived) > reconciliationTokenMaxDayGroups {
		result.SkippedReason = "too_many_archive_groups"
		return result, nil
	}
	if len(archived) == 0 {
		return result, nil
	}
	if cutoff == 0 {
		cutoff, err = DashboardBackfillLatestLogID(ctx)
		if err != nil {
			return result, err
		}
	}
	totals := make(map[reconciliationTokenDimension]reconciliationTokenTotals, len(archived))
	for _, row := range archived {
		totals[reconciliationTokenDimension{row.UserID, string(row.ModelName)}] = reconciliationTokenTotals{}
	}
	extraSource := false
	source := db.Where("id <= ? AND created_at < ?", cutoff, dayEnd)
	for hour := dayStart; hour < dayEnd; hour += dashboardHourSeconds {
		err = scanDashboardLogHour(ctx, source, hour, check, func(log Log) error {
			key := reconciliationTokenDimension{log.UserId, log.ModelName}
			total, exists := totals[key]
			if !exists {
				extraSource = true
				return nil
			}
			if total.invalid {
				return nil
			}
			var metadata tokenStatisticsMetadata
			if log.Other != "" && common.UnmarshalJsonStr(log.Other, &metadata) != nil {
				total.invalid = true
				totals[key] = total
				return nil
			}
			stats := calculateTokenStatistics(log.PromptTokens, log.CompletionTokens, metadata)
			if stats.Version == 0 {
				total.unverified++
				total.invalid = metadata.InputTotal != nil || (metadata.usageSemantic() == "anthropic" && metadata.CacheRead != nil)
			}
			prompt, completion := int64(log.PromptTokens), int64(log.CompletionTokens)
			if log.Quota < 0 || int64(log.Quota) > math.MaxInt64-total.quota || prompt < 0 || completion < 0 ||
				prompt > math.MaxInt64-completion || stats.Total > math.MaxInt64-total.tokens {
				total.invalid = true
			}
			if !total.invalid {
				total.count++
				total.quota += int64(log.Quota)
				total.tokens += stats.Total
			}
			totals[key] = total
			return nil
		})
		if errors.Is(err, errReconciliationTokenReadPaused) {
			return result, nil
		}
		if err != nil {
			return result, err
		}
	}

	var late []int64
	lateCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	err = db.WithContext(lateCtx).Model(&Log{}).
		Where("type = ? AND created_at >= ? AND created_at < ? AND id > ?", LogTypeConsume, dayStart, dayEnd, cutoff).
		Limit(1).Pluck("id", &late).Error
	cancel()
	if err != nil {
		return result, err
	}
	if len(late) > 0 {
		result.SkippedReason = "logs_changed_after_cutoff"
		return result, nil
	}
	if err = check(); err != nil {
		if errors.Is(err, errReconciliationTokenReadPaused) {
			return result, nil
		}
		return result, err
	}

	// Hold the same archive-state lock used by normal archive publication.
	// Re-read the day under that lock so an old worker's replacement cannot
	// inherit token evidence built for a different set of fee records.
	err = db.Transaction(func(tx *gorm.DB) error {
		var lockedState ReconciliationArchiveState
		if loadErr := lockForUpdate(tx).Where("id = ?", reconciliationArchiveStateID).Take(&lockedState).Error; loadErr != nil {
			return loadErr
		}
		var current []ReconciliationDailySummary
		if loadErr := lockForUpdate(tx).Where("day_start = ?", dayStart).Order("id ASC").Limit(reconciliationTokenMaxDayGroups + 1).Find(&current).Error; loadErr != nil {
			return loadErr
		}
		if len(current) != len(archived) || lockedState.SummaryStart > dayStart || lockedState.ArchivedThrough < dayStart {
			return errReconciliationArchiveChanged
		}
		for i := range current {
			row, before := current[i], archived[i]
			if row.ID != before.ID || row.UserID != before.UserID || row.ModelName != before.ModelName ||
				row.LogCount != before.LogCount || row.Quota != before.Quota {
				return errReconciliationArchiveChanged
			}
		}
		checkedAt := time.Now().Unix()
		for batch := range slices.Chunk(current, 100) {
			ids := make([]int64, 0, len(batch))
			args := make([]any, 0, len(batch)*2)
			var expression strings.Builder
			expression.WriteString("CASE id")
			for _, row := range batch {
				total := totals[reconciliationTokenDimension{row.UserID, string(row.ModelName)}]
				if total.invalid || total.count == 0 || total.count != row.LogCount || total.quota != row.Quota {
					result.UnmatchedBuckets++
					if row.TokenCheckedAt == nil {
						ids = append(ids, row.ID)
					}
					continue
				}
				result.RebuiltBuckets++
				result.UnverifiedLogs += total.unverified
				if row.TokenTotal != nil && *row.TokenTotal == total.tokens && row.TokenCheckedAt != nil {
					continue
				}
				ids = append(ids, row.ID)
				expression.WriteString(" WHEN ? THEN ?")
				args = append(args, row.ID, total.tokens)
			}
			if len(ids) == 0 {
				continue
			}
			updates := map[string]any{"token_checked_at": checkedAt}
			if len(args) > 0 {
				expression.WriteString(" ELSE token_total END")
				updates["token_total"] = gorm.Expr(expression.String(), args...)
			}
			if updateErr := tx.Model(&ReconciliationDailySummary{}).Where("id IN ?", ids).UpdateColumns(updates).Error; updateErr != nil {
				return updateErr
			}
		}
		return nil
	})
	if err != nil {
		return ReconciliationTokenDayResult{}, err
	}
	if extraSource || result.UnmatchedBuckets > 0 {
		result.SkippedReason = "source_does_not_cover_existing_usage"
	}
	return result, nil
}
