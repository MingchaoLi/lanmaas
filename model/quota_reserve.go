package model

import (
	"context"
	"errors"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

type cacheQuotaResult int

const (
	cacheQuotaInsufficient cacheQuotaResult = iota
	cacheQuotaOK
	cacheQuotaMiss
)

const userQuotaReserveScript = `
if tonumber(redis.call('HGET', KEYS[1], 'Id') or '0') ~= tonumber(ARGV[2])
  or tonumber(redis.call('HGET', KEYS[1], 'CacheSchema') or '0') ~= tonumber(ARGV[3])
  or redis.call('HEXISTS', KEYS[1], 'Quota') == 0 then
  return -1
end
local quota = tonumber(redis.call('HGET', KEYS[1], 'Quota'))
if quota == nil or quota < tonumber(ARGV[1]) then
  return 0
end
redis.call('HINCRBY', KEYS[1], 'Quota', -tonumber(ARGV[1]))
return 1`

const userQuotaDeltaScript = `
if tonumber(redis.call('HGET', KEYS[1], 'Id') or '0') ~= tonumber(ARGV[2])
  or tonumber(redis.call('HGET', KEYS[1], 'CacheSchema') or '0') ~= tonumber(ARGV[3])
  or redis.call('HEXISTS', KEYS[1], 'Quota') == 0 then
  return -1
end
redis.call('HINCRBY', KEYS[1], 'Quota', ARGV[1])
return 1`

const tokenQuotaReserveScript = `
if tonumber(redis.call('HGET', KEYS[1], 'Id') or '0') ~= tonumber(ARGV[2])
  or redis.call('HEXISTS', KEYS[1], 'RemainQuota') == 0
  or redis.call('HEXISTS', KEYS[1], 'UsedQuota') == 0 then
  return -1
end
local remain = tonumber(redis.call('HGET', KEYS[1], 'RemainQuota'))
if remain == nil or remain < tonumber(ARGV[1]) then
  return 0
end
redis.call('HINCRBY', KEYS[1], 'RemainQuota', -tonumber(ARGV[1]))
redis.call('HINCRBY', KEYS[1], 'UsedQuota', tonumber(ARGV[1]))
redis.call('HSET', KEYS[1], 'AccessedTime', ARGV[3])
return 1`

const tokenQuotaDeltaScript = `
if tonumber(redis.call('HGET', KEYS[1], 'Id') or '0') ~= tonumber(ARGV[2])
  or redis.call('HEXISTS', KEYS[1], 'RemainQuota') == 0
  or redis.call('HEXISTS', KEYS[1], 'UsedQuota') == 0 then
  return -1
end
redis.call('HINCRBY', KEYS[1], 'RemainQuota', tonumber(ARGV[1]))
redis.call('HINCRBY', KEYS[1], 'UsedQuota', -tonumber(ARGV[1]))
redis.call('HSET', KEYS[1], 'AccessedTime', ARGV[3])
return 1`

func quotaResultFromLua(result int, err error) (cacheQuotaResult, error) {
	if err != nil {
		return cacheQuotaMiss, err
	}
	switch result {
	case 1:
		return cacheQuotaOK, nil
	case 0:
		return cacheQuotaInsufficient, nil
	default:
		return cacheQuotaMiss, nil
	}
}

func cacheTryReserveUserQuota(userID int, amount int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), userQuotaReserveScript,
		[]string{getUserCacheKey(userID)}, amount, userID, userCacheSchemaVersion).Int()
	return quotaResultFromLua(result, err)
}

func cacheApplyUserQuotaDelta(userID int, delta int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), userQuotaDeltaScript,
		[]string{getUserCacheKey(userID)}, delta, userID, userCacheSchemaVersion).Int()
	return quotaResultFromLua(result, err)
}

func cacheTryReserveTokenQuota(id int, key string, amount int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), tokenQuotaReserveScript,
		[]string{getTokenCacheKey(key)}, amount, id, common.GetTimestamp()).Int()
	return quotaResultFromLua(result, err)
}

func cacheApplyTokenQuotaDelta(id int, key string, delta int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), tokenQuotaDeltaScript,
		[]string{getTokenCacheKey(key)}, delta, id, common.GetTimestamp()).Int()
	return quotaResultFromLua(result, err)
}

// persistUserQuotaDelta 把已在缓存侧预扣成功的增量落库；批量模式下入队，
// 直写模式下要求行存在（用户已删除时报错，交由调用方补偿缓存）。
func persistUserQuotaDelta(id int, delta int) error {
	if common.BatchUpdateEnabled {
		addNewRecord(BatchUpdateTypeUserQuota, id, delta)
		return nil
	}
	result := DB.Model(&User{}).Where("id = ?", id).Update("quota", gorm.Expr("quota + ?", delta))
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

func persistTokenQuotaDelta(id int, delta int) error {
	if common.BatchUpdateEnabled {
		addNewRecord(BatchUpdateTypeTokenQuota, id, delta)
		return nil
	}
	result := DB.Model(&Token{}).Where("id = ?", id).Updates(
		map[string]any{
			"remain_quota":  gorm.Expr("remain_quota + ?", delta),
			"used_quota":    gorm.Expr("used_quota - ?", delta),
			"accessed_time": common.GetTimestamp(),
		},
	)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

func reserveUserQuotaDB(id int, quota int) (bool, error) {
	result := DB.Model(&User{}).
		Where("id = ? AND quota >= ?", id, quota).
		Update("quota", gorm.Expr("quota - ?", quota))
	return result.RowsAffected == 1, result.Error
}

func reserveTokenQuotaDB(id int, quota int) (bool, error) {
	result := DB.Model(&Token{}).
		Where("id = ? AND remain_quota >= ?", id, quota).
		Updates(map[string]any{
			"remain_quota":  gorm.Expr("remain_quota - ?", quota),
			"used_quota":    gorm.Expr("used_quota + ?", quota),
			"accessed_time": common.GetTimestamp(),
		})
	return result.RowsAffected == 1, result.Error
}

// TryReserveUserQuota atomically checks and deducts a user's wallet quota.
// Synchronous billing always authorizes against a conditional database update.
// Redis is a display/auth hint, never authority across a settlement/cache gap.
// The legacy batch path remains isolated and cannot enter the new protocol.
func TryReserveUserQuota(id int, quota int) (bool, error) {
	if quota < 0 {
		return false, errors.New("quota cannot be negative")
	}
	if quota == 0 {
		return true, nil
	}
	if !common.BatchUpdateEnabled {
		reserved, err := reserveUserQuotaDB(id, quota)
		if err != nil {
			return false, err
		}
		if !reserved {
			var count int64
			if err := DB.Model(&User{}).Where("id = ?", id).Count(&count).Error; err != nil {
				return false, err
			}
			if count == 0 {
				return false, gorm.ErrRecordNotFound
			}
			return false, nil
		}
		if common.RedisEnabled {
			if err := invalidateUserCache(id); err != nil {
				common.SysError(common.LogText("committed wallet reservation cache update failed: %s", err.Error()))
			}
		}
		return true, nil
	}
	if !common.RedisEnabled {
		return reserveUserQuotaDB(id, quota)
	}

	result, err := cacheTryReserveUserQuota(id, int64(quota))
	if err == nil && result == cacheQuotaMiss {
		if _, hydrateErr := GetUserCache(id); hydrateErr == nil {
			result, err = cacheTryReserveUserQuota(id, int64(quota))
		}
	}
	if err != nil || result == cacheQuotaMiss {
		if err != nil {
			common.SysLog(common.LogText("user quota cache reserve unavailable, falling back to database: %s", err.Error()))
		}
		return reserveUserQuotaDB(id, quota)
	}
	if result == cacheQuotaInsufficient {
		return false, nil
	}
	if err = persistUserQuotaDelta(id, -quota); err != nil {
		compensated, compensateErr := cacheApplyUserQuotaDelta(id, int64(quota))
		if compensateErr != nil || compensated != cacheQuotaOK {
			common.SysError(common.LogText("failed to compensate reserved user quota: result=%d error=%v", compensated, compensateErr))
		}
		return false, err
	}
	return true, nil
}

// TryReserveTokenQuota atomically checks and deducts a token quota. Unlimited
// tokens skip the balance check but still update remain/used accounting.
func TryReserveTokenQuota(id int, key string, quota int, unlimited bool) (bool, error) {
	if quota < 0 {
		return false, errors.New("quota cannot be negative")
	}
	if quota == 0 {
		return true, nil
	}
	if unlimited {
		return true, DecreaseTokenQuota(id, key, quota)
	}
	if !common.BatchUpdateEnabled {
		reserved, err := reserveTokenQuotaDB(id, quota)
		if err != nil {
			return false, err
		}
		if !reserved {
			var count int64
			if err := DB.Model(&Token{}).Where("id = ?", id).Count(&count).Error; err != nil {
				return false, err
			}
			if count == 0 {
				return false, gorm.ErrRecordNotFound
			}
			return false, nil
		}
		if common.RedisEnabled {
			if err := invalidateTokenCacheForMutation(key); err != nil {
				common.SysError(common.LogText("committed token reservation cache update failed: %s", err.Error()))
			}
		}
		return true, nil
	}
	if !common.RedisEnabled {
		return reserveTokenQuotaDB(id, quota)
	}

	result, err := cacheTryReserveTokenQuota(id, key, int64(quota))
	if err == nil && result == cacheQuotaMiss {
		if _, hydrateErr := GetTokenByKey(key, true); hydrateErr == nil {
			result, err = cacheTryReserveTokenQuota(id, key, int64(quota))
		}
	}
	if err != nil || result == cacheQuotaMiss {
		if err != nil {
			common.SysLog(common.LogText("token quota cache reserve unavailable, falling back to database: %s", err.Error()))
		}
		return reserveTokenQuotaDB(id, quota)
	}
	if result == cacheQuotaInsufficient {
		return false, nil
	}
	if err = persistTokenQuotaDelta(id, -quota); err != nil {
		compensated, compensateErr := cacheApplyTokenQuotaDelta(id, key, int64(quota))
		if compensateErr != nil || compensated != cacheQuotaOK {
			common.SysError(common.LogText("failed to compensate reserved token quota: result=%d error=%v", compensated, compensateErr))
		}
		return false, err
	}
	return true, nil
}

// BillingSettlementReceipt commits with the funding and token adjustments. It
// resolves a lost commit acknowledgement without replaying a quota delta.
type BillingSettlementReceipt struct {
	Id             string `gorm:"primaryKey;size:64"`
	RequestId      string `gorm:"size:128;index"`
	UserId         int    `gorm:"index"`
	TokenId        int
	SubscriptionId int
	ActualQuota    int
	Delta          int
	CreatedAt      int64 `gorm:"type:bigint"`
}

type BillingSettlementParams struct {
	Id, RequestId, TokenKey         string
	UserId, TokenId, SubscriptionId int
	ActualQuota, Delta              int
	Playground                      bool
}

// SettleReservedBillingQuota applies the complete adjustment synchronously in
// the primary database. Reservation batches remain additive; this adjustment
// is never queued independently from its matching token adjustment.
func SettleReservedBillingQuota(params BillingSettlementParams) error {
	if params.Id == "" {
		return errors.New("billing settlement id is required")
	}
	if params.ActualQuota < 0 || params.Delta > params.ActualQuota || params.Delta < -common.MaxWalletQuota || params.Delta > common.MaxWalletQuota {
		return errors.New("invalid billing settlement quantities")
	}
	if err := common.ValidateWalletQuota(params.ActualQuota); err != nil {
		return err
	}
	applied := false
	err := DB.Transaction(func(tx *gorm.DB) error {
		if err := lockBillingFundingSubject(tx, params); err != nil {
			return err
		}
		if !params.Playground {
			var token Token
			if err := lockForUpdate(tx).Select("id").Where("id = ? AND user_id = ?", params.TokenId, params.UserId).First(&token).Error; err != nil {
				return err
			}
		}
		var receipt BillingSettlementReceipt
		found := lockForUpdate(tx).Where("id = ?", params.Id).Limit(1).Find(&receipt)
		if found.Error != nil {
			return found.Error
		}
		if found.RowsAffected > 0 {
			if receipt.UserId != params.UserId || receipt.TokenId != params.TokenId || receipt.SubscriptionId != params.SubscriptionId || receipt.ActualQuota != params.ActualQuota || receipt.Delta != params.Delta {
				return errors.New("billing settlement receipt conflicts with request")
			}
			return nil
		}
		if params.SubscriptionId > 0 {
			var sub UserSubscription
			if err := tx.Where("id = ?", params.SubscriptionId).First(&sub).Error; err != nil {
				return err
			}
			next := max(sub.AmountUsed+int64(params.Delta), 0)
			if sub.AmountTotal > 0 && next > sub.AmountTotal {
				return errors.New("subscription settlement exceeds total quota")
			}
			if err := tx.Model(&UserSubscription{}).Where("id = ?", sub.Id).Update("amount_used", next).Error; err != nil {
				return err
			}
		} else if params.Delta < 0 {
			result := tx.Model(&User{}).Where("id = ? AND quota <= ?", params.UserId, common.MaxWalletQuota+params.Delta).Update("quota", gorm.Expr("quota - ?", params.Delta))
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return ErrWalletQuotaLimitExceeded
			}
		} else {
			if err := tx.Model(&User{}).Where("id = ?", params.UserId).Update("quota", gorm.Expr("quota - ?", params.Delta)).Error; err != nil {
				return err
			}
		}
		if !params.Playground {
			if err := tx.Model(&Token{}).Where("id = ?", params.TokenId).Updates(map[string]any{"remain_quota": gorm.Expr("remain_quota - ?", params.Delta), "used_quota": gorm.Expr("used_quota + ?", params.Delta), "accessed_time": common.GetTimestamp()}).Error; err != nil {
				return err
			}
		}
		receipt = BillingSettlementReceipt{Id: params.Id, RequestId: params.RequestId, UserId: params.UserId, TokenId: params.TokenId, SubscriptionId: params.SubscriptionId, ActualQuota: params.ActualQuota, Delta: params.Delta, CreatedAt: common.GetTimestamp()}
		if err := tx.Create(&receipt).Error; err != nil {
			return err
		}
		applied = true
		return nil
	})
	if err != nil {
		receipt, resolveErr := ResolveBillingSettlement(params)
		if resolveErr != nil {
			return errors.Join(err, resolveErr)
		}
		if receipt == nil {
			return err
		}
		if receipt.ActualQuota != params.ActualQuota || receipt.Delta != params.Delta {
			return errors.New("billing settlement receipt conflicts with request")
		}
	}
	if applied {
		if params.SubscriptionId == 0 {
			if cacheErr := invalidateUserCache(params.UserId); cacheErr != nil {
				common.SysLog(common.LogText("failed to update committed billing quota cache: %s", cacheErr.Error()))
			}
		}
		if !params.Playground && common.RedisEnabled {
			if cacheErr := invalidateTokenCacheForMutation(params.TokenKey); cacheErr != nil {
				common.SysLog(common.LogText("failed to update committed billing token cache: %s", cacheErr.Error()))
			}
		}
	}
	return nil
}

// ResolveBillingSettlement locks the same funding subject before reading the
// receipt, so an in-flight commit/rollback has resolved before refund decides.
func ResolveBillingSettlement(params BillingSettlementParams) (*BillingSettlementReceipt, error) {
	var receipt BillingSettlementReceipt
	err := DB.Transaction(func(tx *gorm.DB) error {
		if err := lockBillingFundingSubject(tx, params); err != nil {
			return err
		}
		return lockForUpdate(tx).Where("id = ?", params.Id).Limit(1).Find(&receipt).Error
	})
	if err != nil {
		return nil, err
	}
	if receipt.Id == "" {
		return nil, nil
	}
	if receipt.UserId != params.UserId || receipt.TokenId != params.TokenId || receipt.SubscriptionId != params.SubscriptionId {
		return nil, errors.New("billing settlement receipt subject mismatch")
	}
	return &receipt, nil
}

// SQLite must reserve its writer before any read in this transaction: a
// deferred read snapshot cannot safely be upgraded after another connection
// commits, even with busy_timeout. Other engines retain their row locks.
func lockBillingFundingSubject(tx *gorm.DB, params BillingSettlementParams) error {
	if params.SubscriptionId > 0 {
		if tx.Dialector.Name() == "sqlite" {
			result := tx.Model(&UserSubscription{}).Where("id = ? AND user_id = ?", params.SubscriptionId, params.UserId).Update("amount_used", gorm.Expr("amount_used"))
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return gorm.ErrRecordNotFound
			}
			return nil
		}
		var sub UserSubscription
		return lockForUpdate(tx).Select("id").Where("id = ? AND user_id = ?", params.SubscriptionId, params.UserId).First(&sub).Error
	}
	if tx.Dialector.Name() == "sqlite" {
		result := tx.Model(&User{}).Where("id = ?", params.UserId).Update("quota", gorm.Expr("quota"))
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return gorm.ErrRecordNotFound
		}
		return nil
	}
	var user User
	return lockForUpdate(tx).Select("id").Where("id = ?", params.UserId).First(&user).Error
}
