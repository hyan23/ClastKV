package clastkv

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	_ "modernc.org/sqlite"
)

// DB is one local ClastKV client database.
type DB struct {
	sql      *sql.DB
	clientID string
}

const schema = `
CREATE TABLE IF NOT EXISTS kv_metadata (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_version INTEGER NOT NULL,
    client_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS kv_transactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    status TEXT NOT NULL CHECK (status IN ('unpushed', 'prepared', 'accepted', 'conflict', 'cascade_conflict')),
    resolution_push_id INTEGER,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS kv_pushes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    status TEXT NOT NULL CHECK (status IN ('prepared', 'pushed')),
    prepare_event_id INTEGER,
    pushed_event_id INTEGER,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS kv_keys (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    current_node_id INTEGER,
    FOREIGN KEY (current_node_id) REFERENCES kv_nodes(id) ON DELETE SET NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS kv_one_active_name
ON kv_keys(name) WHERE active = 1;

CREATE TABLE IF NOT EXISTS kv_nodes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    key_id INTEGER NOT NULL,
    parent_node_id INTEGER,
    version INTEGER NOT NULL CHECK (version >= 0),
    node_type TEXT NOT NULL CHECK (node_type IN ('modify', 'delete', 'conflict')),
    value TEXT,
    transaction_id INTEGER,
    push_id INTEGER,
    conflict_from_node_id INTEGER,
    conflict_to_node_id INTEGER,
    conflict_from_version INTEGER,
    conflict_to_version INTEGER,
    event_id INTEGER UNIQUE,
    FOREIGN KEY (key_id) REFERENCES kv_keys(id) ON DELETE CASCADE,
    FOREIGN KEY (parent_node_id) REFERENCES kv_nodes(id),
    FOREIGN KEY (transaction_id) REFERENCES kv_transactions(id),
    FOREIGN KEY (push_id) REFERENCES kv_pushes(id),
    FOREIGN KEY (conflict_from_node_id) REFERENCES kv_nodes(id),
    FOREIGN KEY (conflict_to_node_id) REFERENCES kv_nodes(id),
    CHECK (
        (node_type = 'modify' AND value IS NOT NULL AND transaction_id IS NOT NULL AND push_id IS NULL) OR
        (node_type = 'delete' AND value IS NULL AND transaction_id IS NOT NULL AND push_id IS NULL) OR
        (node_type = 'conflict' AND value IS NULL AND transaction_id IS NULL AND push_id IS NOT NULL
            AND conflict_from_node_id IS NOT NULL AND conflict_to_node_id IS NOT NULL
            AND conflict_from_version IS NOT NULL AND conflict_to_version IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS kv_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL CHECK (event_type IN ('modify', 'delete', 'conflict', 'prepare_push', 'pushed')),
    node_id INTEGER,
    transaction_id INTEGER,
    push_id INTEGER,
    FOREIGN KEY (node_id) REFERENCES kv_nodes(id) ON DELETE CASCADE,
    FOREIGN KEY (transaction_id) REFERENCES kv_transactions(id),
    FOREIGN KEY (push_id) REFERENCES kv_pushes(id)
);

CREATE TABLE IF NOT EXISTS kv_transaction_dependencies (
    transaction_id INTEGER NOT NULL,
    depends_on_transaction_id INTEGER NOT NULL,
    PRIMARY KEY (transaction_id, depends_on_transaction_id),
    FOREIGN KEY (transaction_id) REFERENCES kv_transactions(id) ON DELETE CASCADE,
    FOREIGN KEY (depends_on_transaction_id) REFERENCES kv_transactions(id) ON DELETE CASCADE,
    CHECK (transaction_id != depends_on_transaction_id)
);

CREATE TABLE IF NOT EXISTS kv_push_items (
    push_id INTEGER NOT NULL,
    transaction_id INTEGER NOT NULL UNIQUE,
    ordinal INTEGER NOT NULL,
    decision TEXT CHECK (decision IN ('accept', 'conflict')),
    PRIMARY KEY (push_id, transaction_id),
    UNIQUE (push_id, ordinal),
    FOREIGN KEY (push_id) REFERENCES kv_pushes(id) ON DELETE CASCADE,
    FOREIGN KEY (transaction_id) REFERENCES kv_transactions(id)
);

CREATE INDEX IF NOT EXISTS kv_nodes_key_event ON kv_nodes(key_id, event_id);
CREATE INDEX IF NOT EXISTS kv_nodes_transaction ON kv_nodes(transaction_id);
CREATE INDEX IF NOT EXISTS kv_events_push ON kv_events(push_id, id);
CREATE INDEX IF NOT EXISTS kv_dependencies_parent ON kv_transaction_dependencies(depends_on_transaction_id);
`

// Open opens or creates a database owned by clientID. Reopening an existing
// database with a different client ID fails.
func Open(path, clientID string) (*DB, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("clastkv: empty database path")
	}
	if clientID == "" {
		return nil, fmt.Errorf("clastkv: empty client id")
	}

	sqldb, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("clastkv: open sqlite: %w", err)
	}
	sqldb.SetMaxOpenConns(1)
	sqldb.SetMaxIdleConns(1)
	db := &DB{sql: sqldb, clientID: clientID}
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

	var legacy int
	err := db.sql.QueryRowContext(ctx, `
        SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'kv_keys')
        AND NOT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'kv_metadata')
    `).Scan(&legacy)
	if err != nil {
		return fmt.Errorf("clastkv: inspect schema: %w", err)
	}
	if legacy != 0 {
		return ErrIncompatibleSchema
	}
	if _, err := db.sql.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("clastkv: initialize schema: %w", err)
	}

	result, err := db.sql.ExecContext(ctx, `
        INSERT INTO kv_metadata(singleton, schema_version, client_id)
        VALUES (1, 2, ?)
        ON CONFLICT(singleton) DO NOTHING
    `, db.clientID)
	if err != nil {
		return fmt.Errorf("clastkv: initialize metadata: %w", err)
	}
	_ = result
	var version int
	var storedClientID string
	if err := db.sql.QueryRowContext(ctx, "SELECT schema_version, client_id FROM kv_metadata WHERE singleton = 1").Scan(&version, &storedClientID); err != nil {
		return fmt.Errorf("clastkv: read metadata: %w", err)
	}
	if version != 2 {
		return fmt.Errorf("%w: version %d", ErrIncompatibleSchema, version)
	}
	if storedClientID != db.clientID {
		return fmt.Errorf("%w: database belongs to %q", ErrClientIDMismatch, storedClientID)
	}
	return nil
}

// ClientID returns the immutable ID of this local database.
func (db *DB) ClientID() string {
	if db == nil {
		return ""
	}
	return db.clientID
}

// Close closes the database.
func (db *DB) Close() error {
	if db == nil || db.sql == nil {
		return nil
	}
	return db.sql.Close()
}

// Write applies operations in order and commits them atomically.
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
	defer rollbackOnError(tx, &err)

	inserted, err := tx.ExecContext(ctx, "INSERT INTO kv_transactions(status) VALUES ('unpushed')")
	if err != nil {
		return Commit{}, fmt.Errorf("clastkv: create transaction: %w", err)
	}
	txSeq, err := inserted.LastInsertId()
	if err != nil {
		return Commit{}, fmt.Errorf("clastkv: read transaction id: %w", err)
	}
	commit.TransactionID = db.id(txSeq)
	commit.Entries = make([]Entry, 0, len(operations))

	for index, operation := range operations {
		entry, applyErr := db.applyOperation(ctx, tx, txSeq, operation)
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

func rollbackOnError(tx *sql.Tx, err *error) {
	if *err != nil {
		_ = tx.Rollback()
	}
}

func (db *DB) id(sequence int64) ID { return ID{ClientID: db.clientID, Sequence: sequence} }

func (db *DB) requireLocalID(id ID) (int64, error) {
	if !id.valid() || id.ClientID != db.clientID {
		return 0, fmt.Errorf("%w: non-local id %s", ErrInvalidOperation, id)
	}
	return id.Sequence, nil
}

func (db *DB) applyOperation(ctx context.Context, tx *sql.Tx, txSeq int64, operation Operation) (Entry, error) {
	switch operation.Type {
	case OperationCreate:
		return db.createKey(ctx, tx, txSeq, operation)
	case OperationSet:
		return db.mutateKey(ctx, tx, txSeq, operation, NodeModify)
	case OperationDelete:
		return db.mutateKey(ctx, tx, txSeq, operation, NodeDelete)
	default:
		return Entry{}, fmt.Errorf("%w: %q", ErrInvalidOperation, operation.Type)
	}
}

func (db *DB) createKey(ctx context.Context, tx *sql.Tx, txSeq int64, operation Operation) (Entry, error) {
	var exists int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM kv_keys WHERE name = ? AND active = 1", operation.Name).Scan(&exists)
	if err == nil {
		return Entry{}, fmt.Errorf("%w: %q", ErrKeyNameActive, operation.Name)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Entry{}, fmt.Errorf("clastkv: check key name: %w", err)
	}

	// Recreating a name depends on the transaction which made its previous key
	// invisible. This lets a rejected deletion cascade to the new key.
	var previousTx sql.NullInt64
	err = tx.QueryRowContext(ctx, `
        SELECT n.transaction_id
        FROM kv_keys k
        LEFT JOIN kv_nodes n ON n.id = k.current_node_id
        WHERE k.name = ? AND k.active = 0
        ORDER BY k.id DESC LIMIT 1
    `, operation.Name).Scan(&previousTx)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Entry{}, fmt.Errorf("clastkv: inspect previous key: %w", err)
	}

	inserted, err := tx.ExecContext(ctx, "INSERT INTO kv_keys(name) VALUES (?)", operation.Name)
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: create key: %w", err)
	}
	keySeq, err := inserted.LastInsertId()
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: read key id: %w", err)
	}
	if previousTx.Valid && previousTx.Int64 != txSeq {
		if err := addDependency(ctx, tx, txSeq, previousTx.Int64); err != nil {
			return Entry{}, err
		}
	}

	entry := Entry{KeyID: db.id(keySeq), KeyName: operation.Name, Version: 0, Value: operation.Value, Type: NodeModify}
	txID := db.id(txSeq)
	entry.TransactionID = &txID
	if err := db.appendTransactionNode(ctx, tx, txSeq, keySeq, nil, &entry); err != nil {
		return Entry{}, err
	}
	return entry, nil
}

func (db *DB) mutateKey(ctx context.Context, tx *sql.Tx, txSeq int64, operation Operation, nodeType NodeType) (Entry, error) {
	keySeq, err := db.requireLocalID(operation.KeyID)
	if err != nil || operation.ExpectedVersion < 0 {
		return Entry{}, fmt.Errorf("%w: invalid key id or expected version", ErrInvalidOperation)
	}

	var name string
	var active bool
	var parentSeq, version int64
	var parentTx sql.NullInt64
	err = tx.QueryRowContext(ctx, `
        SELECT k.name, k.active, n.id, n.version, n.transaction_id
        FROM kv_keys k JOIN kv_nodes n ON n.id = k.current_node_id
        WHERE k.id = ?
    `, keySeq).Scan(&name, &active, &parentSeq, &version, &parentTx)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, fmt.Errorf("%w: %s", ErrKeyNotFound, operation.KeyID)
	}
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: read key: %w", err)
	}
	if !active {
		return Entry{}, fmt.Errorf("%w: %s", ErrKeyDeleted, operation.KeyID)
	}
	if version != operation.ExpectedVersion {
		return Entry{}, &VersionConflictError{KeyID: operation.KeyID, Expected: operation.ExpectedVersion, Actual: version}
	}
	if parentTx.Valid && parentTx.Int64 != txSeq {
		if err := addDependency(ctx, tx, txSeq, parentTx.Int64); err != nil {
			return Entry{}, err
		}
	}

	parentID := db.id(parentSeq)
	txID := db.id(txSeq)
	entry := Entry{
		KeyID: operation.KeyID, KeyName: name, ParentNodeID: &parentID,
		Version: version + 1, Type: nodeType, TransactionID: &txID,
	}
	if nodeType == NodeModify {
		entry.Value = operation.Value
	}
	if err := db.appendTransactionNode(ctx, tx, txSeq, keySeq, &parentSeq, &entry); err != nil {
		return Entry{}, err
	}
	return entry, nil
}

func addDependency(ctx context.Context, tx *sql.Tx, transactionID, dependencyID int64) error {
	_, err := tx.ExecContext(ctx, `
        INSERT OR IGNORE INTO kv_transaction_dependencies(transaction_id, depends_on_transaction_id)
        VALUES (?, ?)
    `, transactionID, dependencyID)
	if err != nil {
		return fmt.Errorf("clastkv: record transaction dependency: %w", err)
	}
	return nil
}

func (db *DB) appendTransactionNode(ctx context.Context, tx *sql.Tx, txSeq, keySeq int64, parentSeq *int64, entry *Entry) error {
	var value any
	if entry.Type == NodeModify {
		value = entry.Value
	}
	inserted, err := tx.ExecContext(ctx, `
        INSERT INTO kv_nodes(key_id, parent_node_id, version, node_type, value, transaction_id)
        VALUES (?, ?, ?, ?, ?, ?)
    `, keySeq, parentSeq, entry.Version, entry.Type, value, txSeq)
	if err != nil {
		return fmt.Errorf("clastkv: append node: %w", err)
	}
	nodeSeq, err := inserted.LastInsertId()
	if err != nil {
		return fmt.Errorf("clastkv: read node id: %w", err)
	}
	entry.NodeID = db.id(nodeSeq)

	inserted, err = tx.ExecContext(ctx, `
        INSERT INTO kv_events(event_type, node_id, transaction_id) VALUES (?, ?, ?)
    `, entry.Type, nodeSeq, txSeq)
	if err != nil {
		return fmt.Errorf("clastkv: append event: %w", err)
	}
	eventSeq, err := inserted.LastInsertId()
	if err != nil {
		return fmt.Errorf("clastkv: read event id: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE kv_nodes SET event_id = ? WHERE id = ?", eventSeq, nodeSeq); err != nil {
		return fmt.Errorf("clastkv: link node event: %w", err)
	}

	active := 1
	if entry.Type == NodeDelete {
		active = 0
	}
	result, err := tx.ExecContext(ctx, "UPDATE kv_keys SET active = ?, current_node_id = ? WHERE id = ?", active, nodeSeq, keySeq)
	if err != nil {
		return fmt.Errorf("clastkv: update key state: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows != 1 {
		return fmt.Errorf("clastkv: key state changed while appending")
	}
	return nil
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
func (db *DB) Set(ctx context.Context, keyID ID, expectedVersion int64, value string) (Entry, error) {
	commit, err := db.Write(ctx, Operation{Type: OperationSet, KeyID: keyID, ExpectedVersion: expectedVersion, Value: value})
	if err != nil {
		return Entry{}, err
	}
	return commit.Entries[0], nil
}

// Delete appends a deletion node if expectedVersion is still current.
func (db *DB) Delete(ctx context.Context, keyID ID, expectedVersion int64) (Entry, error) {
	commit, err := db.Write(ctx, Operation{Type: OperationDelete, KeyID: keyID, ExpectedVersion: expectedVersion})
	if err != nil {
		return Entry{}, err
	}
	return commit.Entries[0], nil
}

// Get returns the current visible active value for name.
func (db *DB) Get(ctx context.Context, name string) (Entry, error) {
	if db == nil || db.sql == nil {
		return Entry{}, ErrClosed
	}
	return db.scanEntry(db.sql.QueryRowContext(ctx, entrySelect+" WHERE k.name = ? AND k.active = 1", name))
}

// GetByID returns the current visible node for a key ID. A fully conflicted or
// pruned key is not visible and returns ErrKeyNotFound.
func (db *DB) GetByID(ctx context.Context, keyID ID) (Entry, error) {
	if db == nil || db.sql == nil {
		return Entry{}, ErrClosed
	}
	keySeq, err := db.requireLocalID(keyID)
	if err != nil {
		return Entry{}, ErrKeyNotFound
	}
	return db.scanEntry(db.sql.QueryRowContext(ctx, entrySelect+" WHERE k.id = ? AND k.current_node_id IS NOT NULL", keySeq))
}

const entrySelect = `
SELECT n.id, k.id, k.name, n.parent_node_id, n.version, n.value, n.node_type,
       n.transaction_id, n.conflict_from_node_id, n.conflict_to_node_id,
       n.conflict_from_version, n.conflict_to_version
FROM kv_keys k JOIN kv_nodes n ON n.id = k.current_node_id
`

type rowScanner interface{ Scan(dest ...any) error }

func (db *DB) scanEntry(row rowScanner) (Entry, error) {
	var entry Entry
	var nodeSeq, keySeq int64
	var parent, transaction, from, to, fromVersion, toVersion sql.NullInt64
	var value sql.NullString
	err := row.Scan(&nodeSeq, &keySeq, &entry.KeyName, &parent, &entry.Version, &value, &entry.Type,
		&transaction, &from, &to, &fromVersion, &toVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, ErrKeyNotFound
	}
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: read entry: %w", err)
	}
	entry.NodeID, entry.KeyID = db.id(nodeSeq), db.id(keySeq)
	if value.Valid {
		entry.Value = value.String
	}
	setOptionalIDs(db, &entry, parent, transaction, from, to)
	if fromVersion.Valid {
		v := fromVersion.Int64
		entry.ConflictFromVer = &v
	}
	if toVersion.Valid {
		v := toVersion.Int64
		entry.ConflictToVer = &v
	}
	return entry, nil
}

func setOptionalIDs(db *DB, entry *Entry, parent, transaction, from, to sql.NullInt64) {
	if parent.Valid {
		id := db.id(parent.Int64)
		entry.ParentNodeID = &id
	}
	if transaction.Valid {
		id := db.id(transaction.Int64)
		entry.TransactionID = &id
	}
	if from.Valid {
		id := db.id(from.Int64)
		entry.ConflictFrom = &id
	}
	if to.Valid {
		id := db.id(to.Int64)
		entry.ConflictTo = &id
	}
}

// History returns every retained branch node for keyID in append order.
func (db *DB) History(ctx context.Context, keyID ID) ([]Entry, error) {
	if db == nil || db.sql == nil {
		return nil, ErrClosed
	}
	keySeq, err := db.requireLocalID(keyID)
	if err != nil {
		return nil, ErrKeyNotFound
	}
	rows, err := db.sql.QueryContext(ctx, `
        SELECT n.id, k.id, k.name, n.parent_node_id, n.version, n.value, n.node_type,
               n.transaction_id, n.conflict_from_node_id, n.conflict_to_node_id,
               n.conflict_from_version, n.conflict_to_version
        FROM kv_keys k JOIN kv_nodes n ON n.key_id = k.id
        WHERE k.id = ? ORDER BY n.event_id
    `, keySeq)
	if err != nil {
		return nil, fmt.Errorf("clastkv: read history: %w", err)
	}
	defer rows.Close()
	var entries []Entry
	for rows.Next() {
		entry, scanErr := db.scanEntry(rows)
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
