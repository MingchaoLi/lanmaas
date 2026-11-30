package model

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/glebarez/sqlite"
	mysqldsn "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestQuotaDataSpoolPersistentIdentityMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var db *gorm.DB
			var err error
			if dialect == "sqlite" {
				db, err = gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "identity.db")), &gorm.Config{})
			} else {
				dsn := os.Getenv("AUDIT_MYSQL_DSN")
				if dialect == "postgres" {
					dsn = os.Getenv("AUDIT_POSTGRES_DSN")
				}
				if dsn == "" {
					t.Skip("isolated database server not configured")
				}
				name := fmt.Sprintf("spool_identity_%d", time.Now().UnixNano())
				var admin *gorm.DB
				if dialect == "mysql" {
					config, parseErr := mysqldsn.ParseDSN(dsn)
					require.NoError(t, parseErr)
					admin, err = gorm.Open(mysql.Open(dsn), &gorm.Config{})
					require.NoError(t, err)
					require.NoError(t, admin.Exec("CREATE DATABASE `"+name+"`").Error)
					config.DBName = name
					db, err = gorm.Open(mysql.Open(config.FormatDSN()), &gorm.Config{})
				} else {
					parsed, parseErr := url.Parse(dsn)
					require.NoError(t, parseErr)
					admin, err = gorm.Open(postgres.Open(dsn), &gorm.Config{})
					require.NoError(t, err)
					require.NoError(t, admin.Exec("CREATE DATABASE "+name).Error)
					parsed.Path = "/" + name
					db, err = gorm.Open(postgres.Open(parsed.String()), &gorm.Config{})
				}
				require.NoError(t, err)
				t.Cleanup(func() {
					require.NoError(t, admin.Exec("DROP DATABASE "+name).Error)
					conn, e := admin.DB()
					require.NoError(t, e)
					require.NoError(t, conn.Close())
				})
			}
			require.NoError(t, err)
			conn, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			oldDB, oldCache := DB, CacheQuotaData
			DB, CacheQuotaData = db, make(map[string]*QuotaData)
			t.Cleanup(func() {
				CloseQuotaDataStorage()
				DB, CacheQuotaData = oldDB, oldCache
				quotaJournalUnavailable.Store(false)
			})
			require.NoError(t, db.AutoMigrate(&QuotaData{}, &QuotaDataProtocol{}, &QuotaDataSpool{}, &QuotaDataWriterLock{}))
			protocol := QuotaDataProtocol{Id: 1, Version: 2, Mode: "rc45", Phase: "active", StorageID: common.GetUUID(), GatePath: filepath.Join(t.TempDir(), "guard")}
			require.NoError(t, db.Create(&protocol).Error)
			t.Setenv("QUOTA_DATA_SPOOL_DIR", t.TempDir())
			require.NoError(t, initializeQuotaDataJournal())
			config := quotaJournal.Load()
			require.NotNil(t, config)
			originalID, dir := config.ID, config.Dir
			require.Len(t, originalID, 32)
			var registered QuotaDataSpool
			require.NoError(t, db.First(&registered).Error)
			assert.Equal(t, originalID, registered.Id)
			identityPath := filepath.Join(dir, ".identity")
			CloseQuotaDataStorage()
			require.NoError(t, initializeQuotaDataJournal())
			assert.Equal(t, originalID, quotaJournal.Load().ID, "restart preserves volume identity")
			CloseQuotaDataStorage()

			// A replacement mount at the exact registered path must not inherit its ID.
			oldVolume := dir + "-old-volume"
			require.NoError(t, os.Rename(dir, oldVolume))
			require.NoError(t, os.Mkdir(dir, 0700))
			require.NoError(t, os.WriteFile(identityPath, []byte(common.GetUUID()), 0600))
			require.ErrorContains(t, initializeQuotaDataJournal(), "different persistent identity")
			require.ErrorContains(t, quotaDataTransition(db, "rc45", "check"), "identity")
			require.NoError(t, os.RemoveAll(dir))
			require.NoError(t, os.Rename(oldVolume, dir))

			require.NoError(t, os.Remove(identityPath))
			require.ErrorContains(t, initializeQuotaDataJournal(), "identity is missing")
			_, statErr := os.Stat(identityPath)
			require.ErrorIs(t, statErr, os.ErrNotExist, "must not silently regenerate registered identity")
			require.ErrorContains(t, quotaDataTransition(db, "rc45", "rollback"), "identity")
			require.NoError(t, os.WriteFile(identityPath, []byte(originalID), 0600))

			// Every registered spool, including another node's path, is mandatory.
			remote := filepath.Join(t.TempDir(), "remote")
			require.NoError(t, os.Mkdir(remote, 0700))
			remoteID := common.GetUUID()
			require.NoError(t, os.WriteFile(filepath.Join(remote, ".identity"), []byte(remoteID), 0600))
			require.NoError(t, registerQuotaDataSpool(db, remote, remoteID))
			require.NoError(t, quotaDataTransition(db, "rc45", "check"))
			require.NoError(t, os.Remove(filepath.Join(remote, ".identity")))
			for _, action := range []string{"check", "activate", "rollback"} {
				require.ErrorContains(t, quotaDataTransition(db, "rc45", action), "identity")
			}
			require.NoError(t, os.WriteFile(filepath.Join(remote, ".identity"), []byte(remoteID), 0600))

			pending := filepath.Join(dir, ".pending-interrupted")
			require.NoError(t, os.WriteFile(pending, []byte("uncommitted"), 0600))
			require.ErrorContains(t, initializeQuotaDataJournal(), "unresolved pending")
			for _, action := range []string{"check", "activate", "rollback"} {
				require.ErrorContains(t, quotaDataTransition(db, "rc45", action), "pending")
			}
			require.FileExists(t, pending)
			require.NoError(t, os.Remove(pending))
			require.NoError(t, initializeQuotaDataJournal())
			require.NoError(t, os.WriteFile(identityPath, []byte(common.GetUUID()), 0600))
			require.ErrorContains(t, persistQuotaDataBatch(&QuotaData{flushID: common.GetUUID()}), "identity changed")
			require.ErrorContains(t, removeQuotaDataBatch(&QuotaData{flushID: common.GetUUID()}), "identity changed")
			require.ErrorContains(t, initializeQuotaDataJournal(), "identity changed")
			assert.True(t, quotaJournalUnavailable.Load())
			require.NoError(t, os.WriteFile(identityPath, []byte(originalID), 0600))
			CloseQuotaDataStorage()
			require.NoError(t, quotaDataTransition(db, "rc45", "check"))
		})
	}
}
