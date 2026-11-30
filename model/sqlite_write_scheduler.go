package model

import (
	"container/list"
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"
)

// SQLiteWriteScheduler admits GORM transactions and Exec writes in FIFO order
// before they reserve a SQL connection. Read queries retain the normal pool.
// SQLite's own file locks remain the correctness boundary across processes.
// Direct sql.DB/sql.Stmt and streaming raw write-result queries retain their
// native driver behavior; callers needing scheduling must use a GORM transaction.
type SQLiteWriteScheduler struct{}

func (SQLiteWriteScheduler) Name() string { return "newapi:sqlite_write_scheduler" }

var sqliteWriteSchedulers struct {
	sync.Mutex
	files []sqliteScheduledDatabase
}

type sqliteScheduledDatabase struct {
	file  os.FileInfo
	db    *sql.DB
	queue *sqliteWriterQueue
}

func (SQLiteWriteScheduler) Initialize(db *gorm.DB) error {
	if db.Dialector.Name() != "sqlite" {
		return nil
	}
	if _, ok := db.ConnPool.(*sqliteWriterPool); ok {
		return nil
	}
	raw, err := db.DB()
	if err != nil {
		return err
	}
	var file os.FileInfo
	rows, err := raw.QueryContext(context.Background(), "PRAGMA database_list")
	if err != nil {
		return err
	}
	for rows.Next() {
		var sequence int
		var name, path string
		if err = rows.Scan(&sequence, &name, &path); err != nil {
			rows.Close()
			return err
		}
		if name == "main" && path != "" {
			file, err = os.Stat(path)
			if err != nil {
				rows.Close()
				return err
			}
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	sqliteWriteSchedulers.Lock()
	var queue *sqliteWriterQueue
	for _, entry := range sqliteWriteSchedulers.files {
		if (file != nil && entry.file != nil && os.SameFile(file, entry.file)) || (file == nil && entry.db == raw) {
			queue = entry.queue
			break
		}
	}
	if queue == nil {
		queue = &sqliteWriterQueue{}
		sqliteWriteSchedulers.files = append(sqliteWriteSchedulers.files, sqliteScheduledDatabase{file: file, db: raw, queue: queue})
	}
	sqliteWriteSchedulers.Unlock()
	pool := &sqliteWriterPool{ConnPool: db.ConnPool, db: raw, queue: queue}
	db.ConnPool = pool
	db.Statement.ConnPool = pool
	// Prepared sessions can execute a cached statement without calling the outer
	// ConnPool.ExecContext. Protect those framework paths at their callback boundary.
	if err = db.Callback().Raw().Before("gorm:raw").Register("newapi:sqlite_write_acquire", pool.acquireStatement); err != nil {
		return err
	}
	if err = db.Callback().Raw().After("gorm:raw").Register("newapi:sqlite_write_release", releaseSQLiteStatement); err != nil {
		return err
	}
	if err = db.Callback().Create().Before("gorm:create").Register("newapi:sqlite_write_acquire", pool.acquireStatement); err != nil {
		return err
	}
	if err = db.Callback().Create().After("gorm:commit_or_rollback_transaction").Register("newapi:sqlite_write_release", releaseSQLiteStatement); err != nil {
		return err
	}
	if err = db.Callback().Update().Before("gorm:update").Register("newapi:sqlite_write_acquire", pool.acquireStatement); err != nil {
		return err
	}
	if err = db.Callback().Update().After("gorm:commit_or_rollback_transaction").Register("newapi:sqlite_write_release", releaseSQLiteStatement); err != nil {
		return err
	}
	if err = db.Callback().Delete().Before("gorm:delete").Register("newapi:sqlite_write_acquire", pool.acquireStatement); err != nil {
		return err
	}
	return db.Callback().Delete().After("gorm:commit_or_rollback_transaction").Register("newapi:sqlite_write_release", releaseSQLiteStatement)
}

type sqliteWriterWaiter struct {
	ready   chan struct{}
	element *list.Element
	granted bool
}
type sqliteWriterQueue struct {
	mu      sync.Mutex
	active  bool
	waiters list.List
}
type sqliteWriterLease struct {
	queue    *sqliteWriterQueue
	released atomic.Bool
}

func (q *sqliteWriterQueue) acquire(ctx context.Context) (*sqliteWriterLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q.mu.Lock()
	if !q.active {
		q.active = true
		q.mu.Unlock()
		return &sqliteWriterLease{queue: q}, nil
	}
	waiter := &sqliteWriterWaiter{ready: make(chan struct{})}
	waiter.element = q.waiters.PushBack(waiter)
	q.mu.Unlock()
	// A forgotten outer transaction must not turn a legacy busy_timeout failure
	// into an unlimited admission deadlock when callers use Background contexts.
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	var err error
	select {
	case <-waiter.ready:
	case <-ctx.Done():
		err = ctx.Err()
	case <-timeout.C:
		err = errors.New("SQLite writer admission timed out")
	}
	if err == nil {
		err = ctx.Err()
	}
	q.mu.Lock()
	if err != nil {
		if waiter.granted {
			q.advanceLocked()
		} else {
			q.waiters.Remove(waiter.element)
		}
		q.mu.Unlock()
		return nil, err
	}
	q.mu.Unlock()
	return &sqliteWriterLease{queue: q}, nil
}
func (q *sqliteWriterQueue) advanceLocked() {
	next := q.waiters.Front()
	if next == nil {
		q.active = false
		return
	}
	q.waiters.Remove(next)
	waiter := next.Value.(*sqliteWriterWaiter)
	waiter.granted = true
	close(waiter.ready)
}
func (l *sqliteWriterLease) release() {
	if l == nil || l.released.Swap(true) {
		return
	}
	l.queue.mu.Lock()
	l.queue.advanceLocked()
	l.queue.mu.Unlock()
}

type sqliteStatementLeaseKey struct{}

const sqliteStatementLeaseSetting = "newapi:sqlite_statement_lease"

type sqliteWriterPool struct {
	gorm.ConnPool
	db    *sql.DB
	queue *sqliteWriterQueue
}

func (p *sqliteWriterPool) GetDBConn() (*sql.DB, error) { return p.db, nil }

func sqliteTransactionPool(pool gorm.ConnPool) bool {
	switch value := pool.(type) {
	case *sqliteWriterTransaction:
		return true
	case *gorm.PreparedStmtTX:
		return sqliteTransactionPool(value.Tx)
	case *gorm.PreparedStmtDB:
		return sqliteTransactionPool(value.ConnPool)
	}
	return false
}
func (p *sqliteWriterPool) acquireStatement(db *gorm.DB) {
	if db.Error != nil || db.DryRun || sqliteTransactionPool(db.Statement.ConnPool) {
		return
	}
	if current, ok := db.Statement.Context.Value(sqliteStatementLeaseKey{}).(*sqliteWriterLease); ok && current.queue == p.queue && !current.released.Load() {
		return
	}
	lease, err := p.queue.acquire(db.Statement.Context)
	if err != nil {
		db.AddError(err)
		return
	}
	db.Statement.Context = context.WithValue(db.Statement.Context, sqliteStatementLeaseKey{}, lease)
	db.InstanceSet(sqliteStatementLeaseSetting, lease)
}
func releaseSQLiteStatement(db *gorm.DB) {
	if value, ok := db.InstanceGet(sqliteStatementLeaseSetting); ok {
		value.(*sqliteWriterLease).release()
	}
}
func (p *sqliteWriterPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if lease, ok := ctx.Value(sqliteStatementLeaseKey{}).(*sqliteWriterLease); ok && lease.queue == p.queue && !lease.released.Load() {
		return p.ConnPool.ExecContext(ctx, query, args...)
	}
	lease, err := p.queue.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer lease.release()
	return p.ConnPool.ExecContext(ctx, query, args...)
}
func (p *sqliteWriterPool) BeginTx(ctx context.Context, options *sql.TxOptions) (gorm.ConnPool, error) {
	var lease *sqliteWriterLease
	var err error
	lease, err = p.queue.acquire(ctx)
	if err != nil {
		return nil, err
	}
	connection, err := p.db.Conn(ctx)
	if err != nil {
		lease.release()
		return nil, err
	}
	// Own cancellation ourselves so release follows the completed rollback, not
	// database/sql's early ErrTxDone signal from its concurrent awaitDone goroutine.
	raw, err := connection.BeginTx(context.WithoutCancel(ctx), options)
	if err != nil {
		connection.Close()
		lease.release()
		return nil, err
	}
	var transaction gorm.Tx = raw
	if prepared, ok := p.ConnPool.(*gorm.PreparedStmtDB); ok {
		transaction = &gorm.PreparedStmtTX{Tx: raw, PreparedStmtDB: prepared}
	}
	result := &sqliteWriterTransaction{Tx: transaction, connection: connection, lease: lease, ctx: ctx, done: make(chan struct{})}
	if ctx.Done() != nil {
		go result.watchCancellation()
	}
	return result, nil
}

type sqliteWriterTransaction struct {
	gorm.Tx
	connection *sql.Conn
	lease      *sqliteWriterLease
	ctx        context.Context
	done       chan struct{}
	finishMu   sync.Mutex
	finished   bool
}

func (t *sqliteWriterTransaction) GetDBConn() (*sql.DB, error) {
	if connector, ok := t.Tx.(gorm.GetDBConnector); ok {
		return connector.GetDBConn()
	}
	return nil, gorm.ErrInvalidDB
}
func (t *sqliteWriterTransaction) watchCancellation() {
	select {
	case <-t.ctx.Done():
		_ = t.Rollback()
	case <-t.done:
	}
}
func (t *sqliteWriterTransaction) Commit() error   { return t.finish(true) }
func (t *sqliteWriterTransaction) Rollback() error { return t.finish(false) }
func (t *sqliteWriterTransaction) finish(commit bool) error {
	t.finishMu.Lock()
	defer t.finishMu.Unlock()
	if t.finished {
		return sql.ErrTxDone
	}
	var err error
	if commit && t.ctx.Err() == nil {
		err = t.Tx.Commit()
	} else {
		err = t.Tx.Rollback()
		if commit && t.ctx.Err() != nil {
			err = t.ctx.Err()
		}
	}
	_ = t.connection.Close()
	t.finished = true
	close(t.done)
	t.lease.release()
	return err
}
