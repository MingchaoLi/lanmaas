package model

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// The protocol does not add a new row dimension to quota_data. Old binaries
// continue to update exactly one compatibility bucket and leave verification
// counters untouched. Additional old writes therefore become unverified.
type QuotaDataProtocol struct {
	Id        int    `gorm:"primaryKey"`
	Mode      string `gorm:"size:16;not null"`
	Version   int    `gorm:"not null"`
	Phase     string `gorm:"size:16;not null;default:active"`
	GatePath  string `gorm:"type:text"`
	StorageID string `gorm:"size:32;not null;default:''"`
}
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

type QuotaDataSpool struct {
	Id   string `gorm:"primaryKey;size:64"`
	Path string `gorm:"type:text;not null"`
}

var quotaDataCompatibilityMode atomic.Value

func InitializeQuotaDataStorage(mode string, initialPhase ...string) error {
	phase := "active"
	if len(initialPhase) > 0 {
		phase = initialPhase[0]
	}
	gate := os.Getenv("QUOTA_DATA_CUTOVER_LOCK")
	if gate != "" {
		var err error
		gate, err = filepath.Abs(gate)
		if err != nil {
			return err
		}
	}
	if phase == "staging" && gate == "" {
		return errors.New("upgrading an existing database requires QUOTA_DATA_CUTOVER_LOCK")
	}
	var existingProtocol QuotaDataProtocol
	if DB.Migrator().HasTable(&QuotaDataProtocol{}) && DB.First(&existingProtocol, 1).Error == nil && existingProtocol.Phase == "legacy" {
		return errors.New("bridge admission is fenced for legacy rollback")
	}
	if err := migrateQuotaDataCompatibility(DB); err != nil {
		return err
	}
	protocol := QuotaDataProtocol{Id: 1, Mode: mode, Version: 2, Phase: phase, GatePath: gate, StorageID: common.GetUUID()}
	if err := DB.Clauses(clause.OnConflict{DoNothing: true}).Create(&protocol).Error; err != nil {
		return err
	}
	if err := DB.Model(&QuotaDataProtocol{}).Where("id = ? AND storage_id = ?", 1, "").Update("storage_id", common.GetUUID()).Error; err != nil {
		return err
	}
	if err := CheckQuotaDataReady(); err != nil {
		return err
	}
	return initializeQuotaDataJournal()
}

// CheckQuotaDataReady is a fail-closed startup gate, including replicas that
// are deliberately forbidden from running migrations.
func CheckQuotaDataReady() error {
	if err := ValidateAtomicBillingConfiguration(); err != nil {
		return err
	}
	for _, field := range []string{"TokenUsageVersion", "VerifiedCount", "VerifiedRawTokens", "VerifiedTotalTokens"} {
		if !DB.Migrator().HasColumn(&QuotaData{}, field) {
			return fmt.Errorf("dashboard migration is not ready: %s", field)
		}
	}
	for _, table := range []any{&QuotaDataProtocol{}, &QuotaDataWriterLock{}, &QuotaDataBatchReceipt{}, &QuotaDataSpool{}, &BillingSettlementReceipt{}} {
		if !DB.Migrator().HasTable(table) {
			return errors.New("dashboard protocol migration is not ready")
		}
	}
	var protocol QuotaDataProtocol
	if err := DB.First(&protocol, 1).Error; err != nil {
		return fmt.Errorf("dashboard protocol not ready: %w", err)
	}
	if len(protocol.StorageID) != 32 {
		return errors.New("dashboard storage identity is not ready")
	}
	if (protocol.Phase != "active" && protocol.Phase != "staging" && protocol.Phase != "legacy") || protocol.Version != 2 || (protocol.Mode != "rc10" && protocol.Mode != "rc45") {
		return errors.New("unsupported dashboard writer protocol")
	}
	if requested := os.Getenv("QUOTA_DATA_ROLLBACK_TARGET"); requested != "" && requested != protocol.Mode {
		return errors.New("dashboard rollback target does not match database writer protocol")
	}
	if err := CheckQuotaDataRollback(DB, protocol.Mode); err != nil {
		return err
	}
	quotaDataCompatibilityMode.Store(protocol.Mode)
	return nil
}

// CheckQuotaDataRollback is also used by the executable preflight before an
// old binary is admitted. It never downgrades schema or mutates history.
func CheckQuotaDataRollback(db *gorm.DB, target string) error {
	columns := "user_id, username, model_name, created_at"
	if target == "rc45" {
		columns += ", use_group, token_id, channel_id, node_name"
	} else if target != "rc10" {
		return errors.New("unsupported rollback target")
	}
	var duplicates []struct{ Count int }
	if err := db.Model(&QuotaData{}).Select("count(*) as count").Group(columns).Having("count(*) > 1").Limit(1).Find(&duplicates).Error; err != nil {
		return err
	}
	if len(duplicates) != 0 {
		return errors.New("legacy writer would update multiple dashboard rows; rollback blocked")
	}
	if target == "rc10" && db.Migrator().HasColumn(&QuotaData{}, "UseGroup") {
		var n int64
		if err := db.Model(&QuotaData{}).Where("use_group <> '' OR token_id <> 0 OR channel_id <> 0 OR node_name <> ''").Count(&n).Error; err != nil {
			return err
		}
		if n != 0 {
			return errors.New("rc10 rollback requires the coarse writer protocol; detailed buckets exist")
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

func CheckQuotaDataRollbackDSN(target string) error {
	db, _, err := chooseDB("SQL_DSN", false)
	if err != nil {
		return err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	defer sqlDB.Close()
	return quotaDataTransition(db, target, "check")
}

func ValidateAtomicBillingConfiguration() error {
	if common.BatchUpdateEnabled || os.Getenv("BATCH_UPDATE_ENABLED") == "true" {
		return errors.New("atomic billing and safe cutover require synchronous quota writes; BATCH_UPDATE_ENABLED must be false")
	}
	return nil
}
