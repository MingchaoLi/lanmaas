package model

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

// QuotaDataTransition requires all managed legacy and bridge processes to have
// exited. The shared kernel guard is inherited by a launched legacy child, so
// killing its launcher does not release admission while the child is alive.
func QuotaDataTransition(target, action string) error {
	if err := ValidateAtomicBillingConfiguration(); err != nil {
		return err
	}
	db, _, err := chooseDB("SQL_DSN", false)
	if err != nil {
		return err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	defer sqlDB.Close()
	return quotaDataTransition(db, target, action)
}
func quotaDataTransition(db *gorm.DB, target, action string) error {
	var protocol QuotaDataProtocol
	if err := db.First(&protocol, 1).Error; err != nil {
		return err
	}
	if protocol.Version != 2 || protocol.Mode != target {
		return errors.New("unsupported or mismatched dashboard protocol")
	}
	if protocol.GatePath == "" {
		return errors.New("dashboard cutover guard is not configured")
	}
	guard, err := os.OpenFile(protocol.GatePath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer guard.Close()
	if err := common.LockFileExclusive(guard, 0); err != nil {
		return errors.New("dashboard cutover blocked: a managed process is still active")
	}
	defer common.UnlockFile(guard)
	expected := protocol
	if err := db.First(&protocol, 1).Error; err != nil {
		return err
	}
	if protocol.Version != 2 || protocol.Mode != target || protocol.GatePath != expected.GatePath || protocol.StorageID != expected.StorageID {
		return errors.New("dashboard protocol changed during transition")
	}

	if err := CheckQuotaDataRollback(db, target); err != nil {
		return err
	}
	var spools []QuotaDataSpool
	if err := db.Find(&spools).Error; err != nil {
		return err
	}
	for _, spool := range spools {
		info, err := os.Lstat(spool.Path)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("registered dashboard spool unavailable: %s", spool.Id)
		}
		file, err := os.OpenFile(filepath.Join(spool.Path, ".writer.lock"), os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		if err := common.LockFileExclusive(file, 0); err != nil {
			_ = file.Close()
			return errors.New("dashboard spool is still active")
		}
		identity, identityErr := readQuotaDataSpoolIdentity(spool.Path)
		if identityErr != nil || identity != spool.Id {
			common.UnlockFile(file)
			_ = file.Close()
			return fmt.Errorf("registered dashboard spool identity is unavailable or mismatched: %s", spool.Id)
		}
		entries, readErr := os.ReadDir(spool.Path)
		common.UnlockFile(file)
		_ = file.Close()
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".pending-") {
				return errors.New("dashboard cutover blocked: unresolved pending spool file")
			}
		}
		if action != "activate" {
			for _, entry := range entries {
				if filepath.Ext(entry.Name()) == ".json" {
					return errors.New("dashboard rollback blocked: durable batches must be replayed by the bridge first")
				}
			}
		}
	}
	switch action {
	case "check":
		return nil
	case "activate":
		if protocol.Phase != "staging" && protocol.Phase != "active" {
			return errors.New("activation requires a staged bridge")
		}
		return db.Model(&QuotaDataProtocol{}).Where("id = ? AND version = ?", 1, 2).Update("phase", "active").Error
	case "stage":
		return db.Model(&QuotaDataProtocol{}).Where("id = ? AND version = ?", 1, 2).Update("phase", "staging").Error
	case "rollback":
		return db.Model(&QuotaDataProtocol{}).Where("id = ? AND version = ?", 1, 2).Update("phase", "legacy").Error
	default:
		return errors.New("unsupported dashboard cutover action")
	}
}

// LockLegacyQuotaDataWriter is held by the read-only launcher for the entire
// lifetime of the unmodified released binary. Callers pass the fd to the child.
func LockLegacyQuotaDataWriter(target string) ([]*os.File, error) {
	if err := ValidateAtomicBillingConfiguration(); err != nil {
		return nil, err
	}
	db, _, err := chooseDB("SQL_DSN", false)
	if err != nil {
		return nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	defer sqlDB.Close()
	var protocol QuotaDataProtocol
	if err := db.First(&protocol, 1).Error; err != nil {
		return nil, err
	}
	if protocol.Version != 2 || protocol.Mode != target || (protocol.Phase != "legacy" && protocol.Phase != "staging") || protocol.GatePath == "" {
		return nil, errors.New("legacy writer admission is disabled")
	}
	file, err := os.OpenFile(protocol.GatePath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := common.LockFileShared(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	// Recheck after taking the guard to close the activation/start race.
	if err := db.First(&protocol, 1).Error; err != nil {
		common.UnlockFile(file)
		_ = file.Close()
		return nil, err
	}
	if protocol.Phase != "legacy" && protocol.Phase != "staging" {
		common.UnlockFile(file)
		_ = file.Close()
		return nil, errors.New("legacy generation was fenced")
	}
	var spools []QuotaDataSpool
	if err := db.Find(&spools).Error; err != nil {
		common.UnlockFile(file)
		_ = file.Close()
		return nil, err
	}
	for _, spool := range spools {
		identity, err := readQuotaDataSpoolIdentity(spool.Path)
		if err != nil || identity != spool.Id {
			common.UnlockFile(file)
			_ = file.Close()
			return nil, errors.New("registered dashboard spool identity is unavailable or mismatched")
		}
	}
	if err := CheckQuotaDataRollback(db, target); err != nil {
		common.UnlockFile(file)
		_ = file.Close()
		return nil, err
	}
	legacy, err := os.OpenFile(protocol.GatePath+".legacy-writer", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		common.UnlockFile(file)
		_ = file.Close()
		return nil, err
	}
	if err := common.LockFileExclusive(legacy, 0); err != nil {
		common.UnlockFile(file)
		_ = file.Close()
		_ = legacy.Close()
		return nil, errors.New("only one unmodified legacy statistics writer may run")
	}
	return []*os.File{file, legacy}, nil
}
