// Package clastkv implements a local, SQLite-backed, append-only-log key/value
// store. Writes are grouped into atomic transactions and every key mutation
// creates a new version.
package clastkv

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	_ "modernc.org/sqlite"
)

// NodeType describes the kind of a log node.
type NodeType string

const (
	NodeModify NodeType = "modify"
	NodeDelete NodeType = "delete"
)

// OperationType describes an operation in a write transaction.
type OperationType string

const (
	OperationCreate OperationType = "create"
	OperationSet    OperationType = "set"
	OperationDelete OperationType = "delete"
)

var (
	ErrClosed           = errors.New("clastkv: database is closed")
	ErrEmptyTransaction = errors.New("clastkv: transaction has no operations")
	ErrInvalidOperation = errors.New("clastkv: invalid operation")
	ErrKeyNotFound      = errors.New("clastkv: key not found")
	ErrKeyDeleted       = errors.New("clastkv: key has been deleted")
	ErrKeyNameActive    = errors.New("clastkv: key name is already active")
	ErrVersionConflict  = errors.New("clastkv: version conflict")
)

// VersionConflictError reports an optimistic concurrency check failure.
type VersionConflictError struct {
	KeyID    int64
	Expected int64
	Actual   int64
}

func (e *VersionConflictError) Error() string {
	return fmt.Sprintf("%v for key %d: expected %d, actual %d", ErrVersionConflict, e.KeyID, e.Expected, e.Actual)
}

func (e *VersionConflictError) Unwrap() error { return ErrVersionConflict }

// Operation is one ordered operation in a write transaction. Create uses Name
// and Value. Set uses KeyID, ExpectedVersion, and Value. Delete uses KeyID and
// ExpectedVersion.
type Operation struct {
	Type            OperationType
	Name            string
	KeyID           int64
	ExpectedVersion int64
	Value           string
}

// Entry is a version node from the append-only log.
type Entry struct {
	NodeID        int64
	KeyID         int64
	KeyName       string
	Version       int64
	Value         string
	Type          NodeType
	TransactionID int64
}

// Commit is the result of a successful atomic write.
type Commit struct {
	TransactionID int64
	Entries       []Entry
}

// CompactResult reports rows removed by Compact.
type CompactResult struct {
	LogEntries   int64
	Keys         int64
	Transactions int64
}

// DB is a local ClastKV database.
type DB struct {
	sql *sql.DB
}

const schema = `
CREATE TABLE IF NOT EXISTS kv_transactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS kv_keys (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    current_version INTEGER NOT NULL DEFAULT -1 CHECK (current_version >= -1),
    current_node_id INTEGER,
    FOREIGN KEY (current_node_id) REFERENCES kv_log(id) ON DELETE SET NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS kv_one_active_name
ON kv_keys(name) WHERE active = 1;

CREATE TABLE IF NOT EXISTS kv_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    key_id INTEGER NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 0),
    node_type TEXT NOT NULL CHECK (node_type IN ('modify', 'delete')),
    value TEXT,
    transaction_id INTEGER NOT NULL,
    FOREIGN KEY (key_id) REFERENCES kv_keys(id) ON DELETE CASCADE,
    FOREIGN KEY (transaction_id) REFERENCES kv_transactions(id),
    UNIQUE (key_id, version),
    CHECK (
        (node_type = 'modify' AND value IS NOT NULL) OR
        (node_type = 'delete' AND value IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS kv_log_transaction ON kv_log(transaction_id);
CREATE INDEX IF NOT EXISTS kv_log_key ON kv_log(key_id, version);
`

// Open opens or creates a database at path. A DB uses one SQLite connection;
// separate DB instances and processes are coordinated by SQLite's file locks.
func Open(path string) (*DB, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("clastkv: empty database path")
	}

	sqldb, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("clastkv: open sqlite: %w", err)
	}
	sqldb.SetMaxOpenConns(1)
	sqldb.SetMaxIdleConns(1)

	db := &DB{sql: sqldb}
	if err := db.initialize(context.Background()); err != nil {
		_ = sqldb.Close()
		return nil, err
	}
	return db, nil
}

func (db *DB) initialize(ctx context.Context) error {
	for _, pragma := range []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = FULL",
		"PRAGMA foreign_keys = ON",
		"PRAGMA busy_timeout = 5000",
	} {
		if _, err := db.sql.ExecContext(ctx, pragma); err != nil {
			return fmt.Errorf("clastkv: configure sqlite: %w", err)
		}
	}
	if _, err := db.sql.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("clastkv: initialize schema: %w", err)
	}
	return nil
}

// Close closes the database.
func (db *DB) Close() error {
	if db == nil || db.sql == nil {
		return nil
	}
	return db.sql.Close()
}

// Write applies operations in order and commits them atomically. Every log
// entry in the returned commit shares the same TransactionID.
func (db *DB) Write(ctx context.Context, operations ...Operation) (commit Commit, err error) {
	if db == nil || db.sql == nil {
		return Commit{}, ErrClosed
	}
	if len(operations) == 0 {
		return Commit{}, ErrEmptyTransaction
	}

	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return Commit{}, fmt.Errorf("clastkv: begin transaction: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	result, err := tx.ExecContext(ctx, "INSERT INTO kv_transactions DEFAULT VALUES")
	if err != nil {
		return Commit{}, fmt.Errorf("clastkv: create transaction: %w", err)
	}
	transactionID, err := result.LastInsertId()
	if err != nil {
		return Commit{}, fmt.Errorf("clastkv: read transaction id: %w", err)
	}
	commit.TransactionID = transactionID
	commit.Entries = make([]Entry, 0, len(operations))

	for index, operation := range operations {
		entry, applyErr := applyOperation(ctx, tx, transactionID, operation)
		if applyErr != nil {
			return Commit{}, fmt.Errorf("clastkv: operation %d: %w", index, applyErr)
		}
		commit.Entries = append(commit.Entries, entry)
	}

	if err = tx.Commit(); err != nil {
		return Commit{}, fmt.Errorf("clastkv: commit transaction: %w", err)
	}
	return commit, nil
}

func applyOperation(ctx context.Context, tx *sql.Tx, transactionID int64, operation Operation) (Entry, error) {
	switch operation.Type {
	case OperationCreate:
		return createKey(ctx, tx, transactionID, operation)
	case OperationSet:
		return mutateKey(ctx, tx, transactionID, operation, NodeModify)
	case OperationDelete:
		return mutateKey(ctx, tx, transactionID, operation, NodeDelete)
	default:
		return Entry{}, fmt.Errorf("%w: %q", ErrInvalidOperation, operation.Type)
	}
}

func createKey(ctx context.Context, tx *sql.Tx, transactionID int64, operation Operation) (Entry, error) {
	var exists int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM kv_keys WHERE name = ? AND active = 1", operation.Name).Scan(&exists)
	if err == nil {
		return Entry{}, fmt.Errorf("%w: %q", ErrKeyNameActive, operation.Name)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Entry{}, fmt.Errorf("clastkv: check key name: %w", err)
	}

	result, err := tx.ExecContext(ctx, "INSERT INTO kv_keys(name) VALUES (?)", operation.Name)
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: create key: %w", err)
	}
	keyID, err := result.LastInsertId()
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: read key id: %w", err)
	}

	entry := Entry{
		KeyID:         keyID,
		KeyName:       operation.Name,
		Version:       0,
		Value:         operation.Value,
		Type:          NodeModify,
		TransactionID: transactionID,
	}
	if err := appendEntry(ctx, tx, &entry); err != nil {
		return Entry{}, err
	}
	return entry, nil
}

// Create creates a key and its version-zero modification node.
func (db *DB) Create(ctx context.Context, name, value string) (Entry, error) {
	commit, err := db.Write(ctx, Operation{Type: OperationCreate, Name: name, Value: value})
	if err != nil {
		return Entry{}, err
	}
	return commit.Entries[0], nil
}

// Set appends a modification node if expectedVersion is still current.
func (db *DB) Set(ctx context.Context, keyID, expectedVersion int64, value string) (Entry, error) {
	commit, err := db.Write(ctx, Operation{
		Type:            OperationSet,
		KeyID:           keyID,
		ExpectedVersion: expectedVersion,
		Value:           value,
	})
	if err != nil {
		return Entry{}, err
	}
	return commit.Entries[0], nil
}

// Delete appends a deletion node if expectedVersion is still current.
func (db *DB) Delete(ctx context.Context, keyID, expectedVersion int64) (Entry, error) {
	commit, err := db.Write(ctx, Operation{
		Type:            OperationDelete,
		KeyID:           keyID,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return Entry{}, err
	}
	return commit.Entries[0], nil
}

func mutateKey(ctx context.Context, tx *sql.Tx, transactionID int64, operation Operation, nodeType NodeType) (Entry, error) {
	if operation.KeyID <= 0 || operation.ExpectedVersion < 0 {
		return Entry{}, fmt.Errorf("%w: key id and expected version must be non-negative", ErrInvalidOperation)
	}

	var name string
	var active bool
	var version int64
	err := tx.QueryRowContext(ctx, `
        SELECT name, active, current_version
        FROM kv_keys
        WHERE id = ?
    `, operation.KeyID).Scan(&name, &active, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, fmt.Errorf("%w: id %d", ErrKeyNotFound, operation.KeyID)
	}
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: read key: %w", err)
	}
	if !active {
		return Entry{}, fmt.Errorf("%w: id %d", ErrKeyDeleted, operation.KeyID)
	}
	if version != operation.ExpectedVersion {
		return Entry{}, &VersionConflictError{KeyID: operation.KeyID, Expected: operation.ExpectedVersion, Actual: version}
	}

	entry := Entry{
		KeyID:         operation.KeyID,
		KeyName:       name,
		Version:       version + 1,
		Type:          nodeType,
		TransactionID: transactionID,
	}
	if nodeType == NodeModify {
		entry.Value = operation.Value
	}
	if err := appendEntry(ctx, tx, &entry); err != nil {
		return Entry{}, err
	}
	return entry, nil
}

func appendEntry(ctx context.Context, tx *sql.Tx, entry *Entry) error {
	var value any
	if entry.Type == NodeModify {
		value = entry.Value
	}
	result, err := tx.ExecContext(ctx, `
        INSERT INTO kv_log(key_id, version, node_type, value, transaction_id)
        VALUES (?, ?, ?, ?, ?)
    `, entry.KeyID, entry.Version, entry.Type, value, entry.TransactionID)
	if err != nil {
		return fmt.Errorf("clastkv: append log entry: %w", err)
	}
	entry.NodeID, err = result.LastInsertId()
	if err != nil {
		return fmt.Errorf("clastkv: read node id: %w", err)
	}

	active := 1
	if entry.Type == NodeDelete {
		active = 0
	}
	result, err = tx.ExecContext(ctx, `
        UPDATE kv_keys
        SET active = ?, current_version = ?, current_node_id = ?
        WHERE id = ? AND current_version = ?
    `, active, entry.Version, entry.NodeID, entry.KeyID, entry.Version-1)
	if err != nil {
		return fmt.Errorf("clastkv: update key state: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("clastkv: verify key state: %w", err)
	}
	if rows != 1 {
		return fmt.Errorf("clastkv: key state changed while appending")
	}
	return nil
}

// Get returns the current active value for name.
func (db *DB) Get(ctx context.Context, name string) (Entry, error) {
	if db == nil || db.sql == nil {
		return Entry{}, ErrClosed
	}
	return scanEntry(db.sql.QueryRowContext(ctx, `
        SELECT l.id, k.id, k.name, l.version, l.value, l.node_type, l.transaction_id
        FROM kv_keys k
        JOIN kv_log l ON l.id = k.current_node_id
        WHERE k.name = ? AND k.active = 1
    `, name))
}

// GetByID returns the latest node for a key ID, including a deletion node.
func (db *DB) GetByID(ctx context.Context, keyID int64) (Entry, error) {
	if db == nil || db.sql == nil {
		return Entry{}, ErrClosed
	}
	return scanEntry(db.sql.QueryRowContext(ctx, `
        SELECT l.id, k.id, k.name, l.version, l.value, l.node_type, l.transaction_id
        FROM kv_keys k
        JOIN kv_log l ON l.id = k.current_node_id
        WHERE k.id = ?
    `, keyID))
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanEntry(row rowScanner) (Entry, error) {
	var entry Entry
	var value sql.NullString
	err := row.Scan(
		&entry.NodeID,
		&entry.KeyID,
		&entry.KeyName,
		&entry.Version,
		&value,
		&entry.Type,
		&entry.TransactionID,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, ErrKeyNotFound
	}
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: read entry: %w", err)
	}
	if value.Valid {
		entry.Value = value.String
	}
	return entry, nil
}

// History returns all currently retained nodes for a key in ascending version
// order. A pruned deleted key returns ErrKeyNotFound.
func (db *DB) History(ctx context.Context, keyID int64) ([]Entry, error) {
	if db == nil || db.sql == nil {
		return nil, ErrClosed
	}
	rows, err := db.sql.QueryContext(ctx, `
        SELECT l.id, k.id, k.name, l.version, l.value, l.node_type, l.transaction_id
        FROM kv_keys k
        JOIN kv_log l ON l.key_id = k.id
        WHERE k.id = ?
        ORDER BY l.version
    `, keyID)
	if err != nil {
		return nil, fmt.Errorf("clastkv: read history: %w", err)
	}
	defer rows.Close()

	var entries []Entry
	for rows.Next() {
		entry, scanErr := scanEntry(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clastkv: read history: %w", err)
	}
	if len(entries) == 0 {
		return nil, ErrKeyNotFound
	}
	return entries, nil
}

// Compact prunes the log atomically. It retains only the current modification
// node of each active key and completely removes deleted keys and their logs.
func (db *DB) Compact(ctx context.Context) (result CompactResult, err error) {
	if db == nil || db.sql == nil {
		return CompactResult{}, ErrClosed
	}
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: begin compaction: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	removed, err := tx.ExecContext(ctx, `
        DELETE FROM kv_log
        WHERE id NOT IN (
            SELECT current_node_id
            FROM kv_keys
            WHERE active = 1 AND current_node_id IS NOT NULL
        )
    `)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune log: %w", err)
	}
	result.LogEntries, _ = removed.RowsAffected()

	removed, err = tx.ExecContext(ctx, "DELETE FROM kv_keys WHERE active = 0")
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune deleted keys: %w", err)
	}
	result.Keys, _ = removed.RowsAffected()

	removed, err = tx.ExecContext(ctx, `
        DELETE FROM kv_transactions
        WHERE NOT EXISTS (
            SELECT 1 FROM kv_log WHERE kv_log.transaction_id = kv_transactions.id
        )
    `)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune transactions: %w", err)
	}
	result.Transactions, _ = removed.RowsAffected()

	if err = tx.Commit(); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: commit compaction: %w", err)
	}
	return result, nil
}
