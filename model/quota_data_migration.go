package model

import (
	"fmt"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

type QuotaDataWriterLock struct {
	Id int `gorm:"primaryKey"`
}
type QuotaDataBatchReceipt struct {
	Id        string `gorm:"primaryKey;size:64"`
	CreatedAt int64  `gorm:"not null"`
}
type QuotaDataArchive struct {
	Id         string `gorm:"primaryKey;size:64"`
	OriginalID int    `gorm:"index"`
	Snapshot   string `gorm:"type:text;not null"`
}

func CheckQuotaDataReady() error {
	for _, field := range []string{"TokenUsageVersion", "VerifiedCount", "VerifiedRawTokens", "VerifiedTotalTokens"} {
		if !DB.Migrator().HasColumn(&QuotaData{}, field) {
			return fmt.Errorf("dashboard migration is not ready: %s", field)
		}
	}
	for _, table := range []any{&QuotaDataWriterLock{}, &QuotaDataBatchReceipt{}, &BillingSettlementReceipt{}} {
		if !DB.Migrator().HasTable(table) {
			return fmt.Errorf("dashboard migration is not ready: missing %T", table)
		}
	}
	return nil
}

func migrateQuotaDataCompatibility(db *gorm.DB) error {
	// Existing experimental v0/v1 buckets are archived verbatim before merging.
	// Stored counts/quota/tokens are summed, never reconstructed from a sample.
	var keys []QuotaData
	cols := "user_id, username, model_name, created_at, use_group, token_id, channel_id, node_name"
	if err := db.Model(&QuotaData{}).Select(cols).Group(cols).Having("count(*) > 1").Find(&keys).Error; err != nil {
		return err
	}
	return db.Transaction(func(tx *gorm.DB) error {
		for _, key := range keys {
			var rows []QuotaData
			if err := lockForUpdate(tx).Where("user_id = ? AND username = ? AND model_name = ? AND created_at = ? AND use_group = ? AND token_id = ? AND channel_id = ? AND node_name = ?", key.UserID, key.Username, key.ModelName, key.CreatedAt, key.UseGroup, key.TokenID, key.ChannelID, key.NodeName).Order("id").Find(&rows).Error; err != nil {
				return err
			}
			if len(rows) < 2 {
				continue
			}
			merged := rows[0]
			merged.Count, merged.Quota, merged.TokenUsed = 0, 0, 0
			merged.VerifiedCount, merged.VerifiedRawTokens, merged.VerifiedTotalTokens = 0, 0, 0
			merged.TokenUsageVersion = 0
			for _, row := range rows {
				snapshot, err := common.Marshal(row)
				if err != nil {
					return err
				}
				if err := tx.Create(&QuotaDataArchive{Id: common.GetUUID(), OriginalID: row.Id, Snapshot: string(snapshot)}).Error; err != nil {
					return err
				}
				merged.Count += row.Count
				merged.Quota += row.Quota
				merged.TokenUsed += row.TokenUsed
				merged.VerifiedCount += row.VerifiedCount
				merged.VerifiedRawTokens += row.VerifiedRawTokens
				merged.VerifiedTotalTokens += row.VerifiedTotalTokens
				// A pre-bridge v1 label is not evidence of cache semantics.
				// Preserve the stored total but keep that historical count unknown.
			}
			if err := tx.Save(&merged).Error; err != nil {
				return err
			}
			for _, row := range rows[1:] {
				if err := tx.Delete(&QuotaData{}, row.Id).Error; err != nil {
					return err
				}
			}
		}
		var standalone []QuotaData
		if err := lockForUpdate(tx).Where("token_usage_version = ?", 1).Find(&standalone).Error; err != nil {
			return err
		}
		for _, row := range standalone {
			snapshot, err := common.Marshal(row)
			if err != nil {
				return err
			}
			if err := tx.Create(&QuotaDataArchive{Id: common.GetUUID(), OriginalID: row.Id, Snapshot: string(snapshot)}).Error; err != nil {
				return err
			}
			if err := tx.Model(&QuotaData{}).Where("id = ?", row.Id).Updates(map[string]any{"token_usage_version": 0}).Error; err != nil {
				return err
			}
		}
		return nil
	})
}
