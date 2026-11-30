package model

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type quotaDataJournalConfig struct {
	DB    *gorm.DB
	ID    string
	Dir   string
	Lock  *os.File
	Gate  *os.File
	Phase string
}
type quotaDataJournalEntry struct {
	ID   string    `json:"batch_id"`
	Data QuotaData `json:"data"`
}

var quotaJournal atomic.Pointer[quotaDataJournalConfig]
var quotaJournalUnavailable atomic.Bool

func initializeQuotaDataJournal() error {
	root := os.Getenv("QUOTA_DATA_SPOOL_DIR")
	if root == "" {
		root = filepath.Join(filepath.Dir(common.SQLitePath), "quota-data-spool")
	}
	var protocol QuotaDataProtocol
	if err := DB.First(&protocol, 1).Error; err != nil {
		return err
	}
	if len(protocol.StorageID) != 32 {
		return errors.New("dashboard storage identity is not ready")
	}
	identity := sha256.Sum256([]byte(protocol.StorageID))
	dir, err := filepath.Abs(filepath.Join(root, hex.EncodeToString(identity[:16])))
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return errors.New("dashboard spool requires a private durable directory")
	}
	CacheQuotaDataLock.Lock()
	defer CacheQuotaDataLock.Unlock()
	if previous := quotaJournal.Load(); previous != nil {
		if previous.Dir == dir {
			id, err := readQuotaDataSpoolIdentity(dir)
			if err != nil || id != previous.ID {
				quotaJournalUnavailable.Store(true)
				return errors.New("dashboard spool identity changed or is unavailable")
			}
			if err := registerQuotaDataSpool(DB, dir, id); err != nil {
				return err
			}
			if protocol.Phase != "active" && protocol.Phase != "staging" {
				return errors.New("dashboard generation changed during startup")
			}
			quotaJournal.Store(&quotaDataJournalConfig{DB: DB, ID: id, Dir: dir, Lock: previous.Lock, Gate: previous.Gate, Phase: previous.Phase})
			return nil
		}
		common.UnlockFile(previous.Lock)
		_ = previous.Lock.Close()
		if previous.Gate != nil {
			common.UnlockFile(previous.Gate)
			_ = previous.Gate.Close()
		}
		quotaJournal.Store(nil)
	}
	lock, err := os.OpenFile(filepath.Join(dir, ".writer.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err := common.LockFileExclusive(lock, 0); err != nil {
		_ = lock.Close()
		return errors.New("dashboard spool is already owned by another process")
	}
	success := false
	defer func() {
		if !success {
			common.UnlockFile(lock)
			_ = lock.Close()
		}
	}()

	id, err := readQuotaDataSpoolIdentity(dir)
	if errors.Is(err, os.ErrNotExist) {
		var registered []QuotaDataSpool
		if err := DB.Find(&registered).Error; err != nil {
			return err
		}
		for _, spool := range registered {
			if spool.Path == dir {
				return errors.New("registered dashboard spool identity is missing")
			}
		}
		id = common.GetUUID()
		identityFile, openErr := os.OpenFile(filepath.Join(dir, ".identity"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if openErr != nil {
			return openErr
		}
		_, writeErr := identityFile.WriteString(id)
		if writeErr == nil {
			writeErr = identityFile.Sync()
		}
		closeErr := identityFile.Close()
		if writeErr != nil {
			return writeErr
		}
		if closeErr != nil {
			return closeErr
		}
		directory, dirErr := os.Open(dir)
		if dirErr != nil {
			return dirErr
		}
		dirErr = directory.Sync()
		_ = directory.Close()
		if dirErr != nil {
			return dirErr
		}
	} else if err != nil {
		return err
	}
	if err := registerQuotaDataSpool(DB, dir, id); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".pending-") {
			return errors.New("dashboard spool has an unresolved pending file")
		}
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 {
			return errors.New("invalid dashboard spool file")
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return err
		}
		var pending quotaDataJournalEntry
		if err := common.Unmarshal(data, &pending); err != nil {
			return err
		}
		if len(pending.ID) != 32 || pending.ID+".json" != entry.Name() {
			return errors.New("invalid dashboard batch identity")
		}
		pending.Data.flushID, pending.Data.sealed = pending.ID, true
		CacheQuotaData["restored\x00"+pending.ID] = &pending.Data
	}
	if protocol.Phase == "legacy" {
		return errors.New("bridge admission is fenced for legacy rollback")
	}
	var gate *os.File
	defer func() {
		if !success && gate != nil {
			common.UnlockFile(gate)
			_ = gate.Close()
		}
	}()
	expectedProtocol := protocol
	if protocol.GatePath != "" {
		gate, err = os.OpenFile(protocol.GatePath, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		if err := common.LockFileShared(gate); err != nil {
			return err
		}
		if err := DB.First(&protocol, 1).Error; err != nil {
			return err
		}
		if protocol.Version != 2 || protocol.Mode != expectedProtocol.Mode || protocol.GatePath != expectedProtocol.GatePath || protocol.StorageID != expectedProtocol.StorageID || (protocol.Phase != "active" && protocol.Phase != "staging") {
			return errors.New("dashboard generation changed during startup")
		}
	}
	quotaJournal.Store(&quotaDataJournalConfig{DB: DB, ID: id, Dir: dir, Lock: lock, Gate: gate, Phase: protocol.Phase})
	success = true
	quotaJournalUnavailable.Store(false)
	return nil
}

// QuotaDataAdmissionError prevents further billing requests after a durable
// spool failure. Already admitted requests retain their in-memory increments;
// the updater and shutdown drain keep retrying rather than discarding them.
func QuotaDataAdmissionError() error {
	config := quotaJournal.Load()
	if config != nil && config.DB == DB && quotaJournalUnavailable.Load() {
		return errors.New("dashboard durable queue unavailable")
	}
	return nil
}

func persistQuotaDataBatch(data *QuotaData) error {
	config := quotaJournal.Load()
	if config == nil || config.DB != DB {
		return nil
	}
	if id, err := readQuotaDataSpoolIdentity(config.Dir); err != nil || id != config.ID {
		quotaJournalUnavailable.Store(true)
		return errors.New("dashboard spool identity changed or is unavailable")
	}
	encoded, err := common.Marshal(quotaDataJournalEntry{ID: data.flushID, Data: *data})
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(config.Dir, ".pending-")
	if err != nil {
		quotaJournalUnavailable.Store(true)
		return err
	}
	name := file.Name()
	defer os.Remove(name)
	if _, err = file.Write(encoded); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(name, filepath.Join(config.Dir, data.flushID+".json"))
	}
	if err == nil {
		directory, openErr := os.Open(config.Dir)
		if openErr != nil {
			err = openErr
		} else {
			err = directory.Sync()
			_ = directory.Close()
		}
	}
	if err != nil {
		quotaJournalUnavailable.Store(true)
		return fmt.Errorf("persist dashboard batch: %w", err)
	}
	return nil
}
func removeQuotaDataBatch(data *QuotaData) error {
	config := quotaJournal.Load()
	if config == nil || config.DB != DB {
		return nil
	}
	if id, err := readQuotaDataSpoolIdentity(config.Dir); err != nil || id != config.ID {
		quotaJournalUnavailable.Store(true)
		return errors.New("dashboard spool identity changed or is unavailable")
	}
	err := os.Remove(filepath.Join(config.Dir, data.flushID+".json"))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

var quotaDataRequests sync.WaitGroup

func TrackQuotaDataRequest() func() {
	quotaDataRequests.Add(1)
	return quotaDataRequests.Done
}

func WaitForQuotaDataRequests() { quotaDataRequests.Wait() }

func quotaDataStaged() bool {
	config := quotaJournal.Load()
	return config != nil && config.DB == DB && config.Phase == "staging"
}

// CloseQuotaDataStorage releases process admission only after the caller has
// stopped requests and durably drained or staged every cached batch.
func CloseQuotaDataStorage() {
	CacheQuotaDataLock.Lock()
	defer CacheQuotaDataLock.Unlock()
	if config := quotaJournal.Swap(nil); config != nil {
		common.UnlockFile(config.Lock)
		_ = config.Lock.Close()
		if config.Gate != nil {
			common.UnlockFile(config.Gate)
			_ = config.Gate.Close()
		}
	}
}

// The persistent UUID identifies a spool volume independently of its mount path.
// The file must survive process/pod replacement together with the queued data.
func readQuotaDataSpoolIdentity(dir string) (string, error) {
	path := filepath.Join(dir, ".identity")
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() != 32 {
		return "", errors.New("invalid dashboard spool identity")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if len(data) != 32 {
		return "", errors.New("invalid dashboard spool identity")
	}
	if _, err := hex.DecodeString(string(data)); err != nil {
		return "", errors.New("invalid dashboard spool identity")
	}
	return string(data), nil
}

// Serialize registration on the existing DB writer row. Path is TEXT, so a
// portable unique text index cannot guard simultaneous starts on all dialects.
func registerQuotaDataSpool(db *gorm.DB, path, id string) error {
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&QuotaDataWriterLock{Id: 1}).Error; err != nil {
			return err
		}
		if err := tx.Model(&QuotaDataWriterLock{}).Where("id = ?", 1).UpdateColumn("id", gorm.Expr("id")).Error; err != nil {
			return err
		}
		var registrations []QuotaDataSpool
		if err := tx.Find(&registrations).Error; err != nil {
			return err
		}
		found := false
		for _, spool := range registrations {
			if spool.Path == path && spool.Id != id {
				return errors.New("dashboard spool path refers to a different persistent identity")
			}
			if spool.Id == id && spool.Path != path {
				return errors.New("dashboard spool identity is registered in another namespace path")
			}
			if spool.Id == id && spool.Path == path {
				found = true
			}
		}
		if found {
			return nil
		}
		return tx.Create(&QuotaDataSpool{Id: id, Path: path}).Error
	})
}
