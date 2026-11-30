package model

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type scheduledWriterEntry struct {
	ID   int
	Name string
}

func openSQLiteScheduledTest(t *testing.T, path string, prepared bool) *gorm.DB {
	t.Helper()
	config := newGormConfig(prepared)
	config.Logger = logger.Default.LogMode(logger.Silent)
	db, err := gorm.Open(sqlite.Open("file:"+path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)"), config)
	require.NoError(t, err)
	raw, err := db.DB()
	require.NoError(t, err)
	raw.SetMaxOpenConns(8)
	t.Cleanup(func() { _ = raw.Close() })
	require.NoError(t, db.AutoMigrate(&scheduledWriterEntry{}))
	return db
}

// This context reports when the waiting operation starts selecting on Done.
// Admission has already enqueued it at that point, without timing-based sleeps.
type sqliteAdmissionContext struct {
	context.Context
	queued chan struct{}
	once   sync.Once
}

func (c *sqliteAdmissionContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.queued) })
	return c.Context.Done()
}
func waitSQLiteAdmission(t *testing.T, c *sqliteAdmissionContext) {
	t.Helper()
	select {
	case <-c.queued:
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not enter admission")
	}
}
func waitSQLiteWrite(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("SQLite write did not finish")
		return nil
	}
}

func TestSQLiteWriteSchedulerPreservesFIFOAndConcurrentReads(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "prepared"}[prepared], func(t *testing.T) {
			db := openSQLiteScheduledTest(t, filepath.Join(t.TempDir(), "fair.db"), prepared)
			owner := db.Begin()
			require.NoError(t, owner.Error)
			require.NoError(t, owner.Create(&scheduledWriterEntry{Name: "owner"}).Error)
			secondContext := &sqliteAdmissionContext{Context: context.Background(), queued: make(chan struct{})}
			second := make(chan error, 1)
			go func() {
				second <- db.WithContext(secondContext).Session(&gorm.Session{PrepareStmt: true}).Exec("INSERT INTO scheduled_writer_entries (name) VALUES (?)", "second").Error
			}()
			waitSQLiteAdmission(t, secondContext)
			cancelBase, cancel := context.WithCancel(context.Background())
			cancelContext := &sqliteAdmissionContext{Context: cancelBase, queued: make(chan struct{})}
			cancelled := make(chan error, 1)
			go func() {
				cancelled <- db.WithContext(cancelContext).Create(&scheduledWriterEntry{Name: "cancelled"}).Error
			}()
			waitSQLiteAdmission(t, cancelContext)
			fourthContext := &sqliteAdmissionContext{Context: context.Background(), queued: make(chan struct{})}
			fourth := make(chan error, 1)
			go func() {
				fourth <- db.WithContext(fourthContext).Session(&gorm.Session{SkipDefaultTransaction: true, PrepareStmt: true}).Create(&scheduledWriterEntry{Name: "fourth"}).Error
			}()
			waitSQLiteAdmission(t, fourthContext)
			cancel()
			require.ErrorIs(t, waitSQLiteWrite(t, cancelled), context.Canceled)
			read := make(chan error, 1)
			go func() {
				var count int64
				err := db.Model(&scheduledWriterEntry{}).Count(&count).Error
				if err == nil && count != 0 {
					err = errors.New("read observed uncommitted writer")
				}
				read <- err
			}()
			require.NoError(t, waitSQLiteWrite(t, read), "queued writers must not reserve all read connections")
			require.NoError(t, owner.Commit().Error)
			require.NoError(t, waitSQLiteWrite(t, second))
			require.NoError(t, waitSQLiteWrite(t, fourth))
			var names []string
			require.NoError(t, db.Model(&scheduledWriterEntry{}).Order("id").Pluck("name", &names).Error)
			assert.Equal(t, []string{"owner", "second", "fourth"}, names)
			raw, err := db.DB()
			require.NoError(t, err)
			assert.Equal(t, 8, raw.Stats().MaxOpenConnections)
		})
	}
}

func TestSQLiteWriteSchedulerPreparedNestedRollbackAndPanicRelease(t *testing.T) {
	db := openSQLiteScheduledTest(t, filepath.Join(t.TempDir(), "nested.db"), true)
	rollback := errors.New("synthetic nested rollback")
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		tx = tx.Session(&gorm.Session{PrepareStmt: true})
		if err := tx.Create(&scheduledWriterEntry{Name: "outer"}).Error; err != nil {
			return err
		}
		err := tx.Transaction(func(nested *gorm.DB) error {
			if err := nested.Exec("INSERT INTO scheduled_writer_entries (name) VALUES (?)", "nested").Error; err != nil {
				return err
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			return errors.New("nested rollback was not returned")
		}
		return nil
	}))
	assert.Panics(t, func() {
		_ = db.Transaction(func(tx *gorm.DB) error {
			require.NoError(t, tx.Create(&scheduledWriterEntry{Name: "panic"}).Error)
			panic("synthetic panic")
		})
	})
	require.NoError(t, db.Create(&scheduledWriterEntry{Name: "after"}).Error)
	var names []string
	require.NoError(t, db.Model(&scheduledWriterEntry{}).Order("id").Pluck("name", &names).Error)
	assert.Equal(t, []string{"outer", "after"}, names)
}

func TestSQLiteWriteSchedulerCancellationRollsBackBeforeNextWriter(t *testing.T) {
	db := openSQLiteScheduledTest(t, filepath.Join(t.TempDir(), "cancel.db"), true)
	ctx, cancel := context.WithCancel(context.Background())
	owner := db.WithContext(ctx).Begin()
	require.NoError(t, owner.Error)
	require.NoError(t, owner.Create(&scheduledWriterEntry{Name: "cancelled-owner"}).Error)
	nextContext := &sqliteAdmissionContext{Context: context.Background(), queued: make(chan struct{})}
	next := make(chan error, 1)
	go func() { next <- db.WithContext(nextContext).Create(&scheduledWriterEntry{Name: "next"}).Error }()
	waitSQLiteAdmission(t, nextContext)
	cancel()
	require.NoError(t, waitSQLiteWrite(t, next), "cancellation must finish native rollback before admitting next writer")
	var names []string
	require.NoError(t, db.Model(&scheduledWriterEntry{}).Order("id").Pluck("name", &names).Error)
	assert.Equal(t, []string{"next"}, names)
	assert.ErrorIs(t, owner.Rollback().Error, sql.ErrTxDone)
}

func TestSQLiteWriteSchedulerBeginFailureReleasesSharedFileQueue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "closed.db")
	closed := openSQLiteScheduledTest(t, path, true)
	raw, err := closed.DB()
	require.NoError(t, err)
	require.NoError(t, raw.Close())
	require.Error(t, closed.Begin().Error)
	reopened := openSQLiteScheduledTest(t, path, true)
	require.NoError(t, reopened.Create(&scheduledWriterEntry{Name: "reopened"}).Error)
}

// Barrier controls only the external Commit call; all SQL and rollback behavior
// still use the real SQLite transaction.
type sqliteCommitBarrier struct {
	gorm.Tx
	entered chan struct{}
	proceed chan struct{}
}

func (t *sqliteCommitBarrier) Commit() error { close(t.entered); <-t.proceed; return t.Tx.Commit() }
func TestSQLiteWriteSchedulerCommitAlreadyStartedKeepsRealOutcome(t *testing.T) {
	db := openSQLiteScheduledTest(t, filepath.Join(t.TempDir(), "commit.db"), true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	owner := db.WithContext(ctx).Begin()
	require.NoError(t, owner.Error)
	require.NoError(t, owner.Create(&scheduledWriterEntry{Name: "committed"}).Error)
	transaction, ok := owner.Statement.ConnPool.(*sqliteWriterTransaction)
	require.True(t, ok)
	barrier := &sqliteCommitBarrier{Tx: transaction.Tx, entered: make(chan struct{}), proceed: make(chan struct{})}
	transaction.Tx = barrier
	result := make(chan error, 1)
	go func() { result <- owner.Commit().Error }()
	select {
	case <-barrier.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("commit did not start")
	}
	cancel()
	close(barrier.proceed)
	require.NoError(t, waitSQLiteWrite(t, result), "commit already started must keep its real outcome")
	require.NoError(t, db.Create(&scheduledWriterEntry{Name: "next"}).Error)
	var names []string
	require.NoError(t, db.Model(&scheduledWriterEntry{}).Order("id").Pluck("name", &names).Error)
	assert.Equal(t, []string{"committed", "next"}, names)
}

func TestSQLiteWriteSchedulerDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var driver gorm.Dialector = sqlite.Open("file:" + filepath.Join(t.TempDir(), "matrix.db") + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
			config := newGormConfig(dialect != "postgres")
			config.Logger = logger.Default.LogMode(logger.Silent)
			if dialect != "sqlite" {
				dsn := os.Getenv("TEST_SCHEDULER_" + map[string]string{"mysql": "MYSQL", "postgres": "POSTGRES"}[dialect] + "_DSN")
				if dsn == "" {
					t.Skip("isolated scheduler database not configured")
				}
				if dialect == "mysql" {
					driver = mysql.Open(dsn)
				} else {
					driver = postgres.New(postgres.Config{DSN: dsn, PreferSimpleProtocol: true})
				}
			}
			db, err := gorm.Open(driver, config)
			require.NoError(t, err)
			raw, err := db.DB()
			require.NoError(t, err)
			raw.SetMaxOpenConns(8)
			t.Cleanup(func() { _ = raw.Close() })
			require.NoError(t, db.Migrator().DropTable(&scheduledWriterEntry{}))
			require.NoError(t, db.AutoMigrate(&scheduledWriterEntry{}))
			t.Cleanup(func() { _ = db.Migrator().DropTable(&scheduledWriterEntry{}) })
			query := "SELECT version()"
			if dialect == "sqlite" {
				query = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(query).Scan(&version).Error)
			t.Logf("database=%s %s", dialect, version)
			rollback := errors.New("synthetic rollback")
			require.ErrorIs(t, db.Transaction(func(tx *gorm.DB) error {
				if err := tx.Create(&scheduledWriterEntry{Name: "rolled-back"}).Error; err != nil {
					return err
				}
				return rollback
			}), rollback)
			require.NoError(t, db.Transaction(func(tx *gorm.DB) error { return tx.Create(&scheduledWriterEntry{Name: "committed"}).Error }))
			require.NoError(t, db.Session(&gorm.Session{PrepareStmt: true}).Exec("INSERT INTO scheduled_writer_entries (name) VALUES (?)", "raw-committed").Error)
			var names []string
			require.NoError(t, db.Model(&scheduledWriterEntry{}).Order("id").Pluck("name", &names).Error)
			assert.Equal(t, []string{"committed", "raw-committed"}, names)
			assert.Equal(t, 8, raw.Stats().MaxOpenConnections)
		})
	}
}
