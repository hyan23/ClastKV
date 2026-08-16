package clastkv

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"

	_ "modernc.org/sqlite"
)

// DB is one local ClastKV client database.
type DB struct {
	sql      *sql.DB
	clientID string
}

const schemaVersion = 4

const schema = `
CREATE TABLE metadata (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_version INTEGER NOT NULL,
    client_id TEXT NOT NULL,
    next_id INTEGER NOT NULL CHECK (next_id > 0)
);

CREATE TABLE log (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    type TEXT NOT NULL CHECK (type IN ('modify', 'delete', 'conflict', 'prepare_push', 'pushed', 'pulled')),

    node_id TEXT UNIQUE,
    transaction_id TEXT,
    key_id TEXT,
    key_name TEXT,
    parent_node_id TEXT,
    dependency_node_id TEXT,
    version INTEGER,
    value TEXT,
	origin TEXT CHECK (origin IN ('local', 'remote')),

    push_id TEXT,
    push_boundary INTEGER,

    conflict_from_node_id TEXT,
    conflict_to_node_id TEXT,
    conflict_from_version INTEGER,
    conflict_to_version INTEGER,
    visible_node_id TEXT,

    payload TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CHECK (
        (type = 'modify' AND node_id IS NOT NULL AND transaction_id IS NOT NULL AND key_id IS NOT NULL
            AND key_name IS NOT NULL AND version IS NOT NULL AND value IS NOT NULL) OR
        (type = 'delete' AND node_id IS NOT NULL AND transaction_id IS NOT NULL AND key_id IS NOT NULL
            AND key_name IS NOT NULL AND version IS NOT NULL AND value IS NULL) OR
        (type = 'conflict' AND node_id IS NOT NULL AND transaction_id IS NULL AND key_id IS NOT NULL
            AND key_name IS NOT NULL AND version IS NOT NULL AND value IS NULL
            AND push_id IS NOT NULL AND conflict_from_node_id IS NOT NULL
            AND conflict_to_node_id IS NOT NULL AND conflict_from_version IS NOT NULL
            AND conflict_to_version IS NOT NULL) OR
        (type = 'prepare_push' AND transaction_id IS NULL AND key_id IS NULL
            AND push_id IS NOT NULL AND push_boundary IS NOT NULL AND payload IS NOT NULL) OR
        (type = 'pushed' AND transaction_id IS NULL AND key_id IS NULL
            AND push_id IS NOT NULL AND push_boundary IS NOT NULL AND payload IS NOT NULL) OR
		(type = 'pulled' AND transaction_id IS NULL AND key_id IS NULL
			AND push_id IS NULL AND payload IS NOT NULL)
    )
);

CREATE INDEX log_by_key ON log(key_id, sequence);
CREATE INDEX log_by_name ON log(key_name, sequence);
CREATE INDEX log_by_transaction ON log(transaction_id, sequence);
CREATE INDEX log_by_push ON log(push_id, sequence);
CREATE INDEX log_by_type ON log(type, sequence);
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
	var metadataExists int
	if err := db.sql.QueryRowContext(ctx, `
        SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'metadata')
    `).Scan(&metadataExists); err != nil {
		return fmt.Errorf("clastkv: inspect schema: %w", err)
	}
	if metadataExists != 0 {
		var version int
		var storedClientID string
		if err := db.sql.QueryRowContext(ctx, "SELECT schema_version, client_id FROM metadata WHERE singleton = 1").Scan(&version, &storedClientID); err != nil {
			return fmt.Errorf("%w: %v", ErrIncompatibleSchema, err)
		}
		if version != schemaVersion {
			return fmt.Errorf("%w: version %d", ErrIncompatibleSchema, version)
		}
		if storedClientID != db.clientID {
			return fmt.Errorf("%w: database belongs to %q", ErrClientIDMismatch, storedClientID)
		}
		return nil
	}

	var oldSchema int
	if err := db.sql.QueryRowContext(ctx, `
        SELECT EXISTS(
            SELECT 1 FROM sqlite_master
            WHERE type = 'table' AND name IN ('kv_keys', 'kv_metadata', 'kv_log', 'kv_nodes')
        )
    `).Scan(&oldSchema); err != nil {
		return fmt.Errorf("clastkv: inspect legacy schema: %w", err)
	}
	if oldSchema != 0 {
		return ErrIncompatibleSchema
	}
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("clastkv: begin schema creation: %w", err)
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("clastkv: initialize schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
        INSERT INTO metadata(singleton, schema_version, client_id, next_id) VALUES (1, ?, ?, 1)
    `, schemaVersion, db.clientID); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("clastkv: initialize metadata: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("clastkv: commit schema creation: %w", err)
	}
	return nil
}

func (db *DB) ClientID() string {
	if db == nil {
		return ""
	}
	return db.clientID
}

func (db *DB) Close() error {
	if db == nil || db.sql == nil {
		return nil
	}
	return db.sql.Close()
}

func (db *DB) id(sequence int64) ID { return ID{ClientID: db.clientID, Sequence: sequence} }

func encodeID(id ID) (string, error) {
	if !id.valid() {
		return "", fmt.Errorf("%w: invalid id %s", ErrInvalidOperation, id)
	}
	client := base64.RawURLEncoding.EncodeToString([]byte(id.ClientID))
	return client + "." + strconv.FormatInt(id.Sequence, 10), nil
}

func decodeID(encoded string) (ID, error) {
	separator := strings.LastIndexByte(encoded, '.')
	if separator <= 0 || separator == len(encoded)-1 {
		return ID{}, fmt.Errorf("clastkv: invalid stored id %q", encoded)
	}
	client, err := base64.RawURLEncoding.DecodeString(encoded[:separator])
	if err != nil {
		return ID{}, fmt.Errorf("clastkv: decode stored id: %w", err)
	}
	sequence, err := strconv.ParseInt(encoded[separator+1:], 10, 64)
	if err != nil || sequence <= 0 {
		return ID{}, fmt.Errorf("clastkv: decode stored id sequence %q", encoded)
	}
	return ID{ClientID: string(client), Sequence: sequence}, nil
}

func (db *DB) requireID(id ID) (string, error) { return encodeID(id) }

func (db *DB) requireLocalID(id ID) (string, error) {
	if !id.valid() || id.ClientID != db.clientID {
		return "", fmt.Errorf("%w: non-local id %s", ErrInvalidOperation, id)
	}
	return encodeID(id)
}

func rollbackOnError(tx *sql.Tx, err *error) {
	if *err != nil {
		_ = tx.Rollback()
	}
}

func (db *DB) allocateID(ctx context.Context, tx *sql.Tx) (ID, error) {
	var sequence int64
	if err := tx.QueryRowContext(ctx, `
        UPDATE metadata SET next_id = next_id + 1 WHERE singleton = 1 RETURNING next_id - 1
	`).Scan(&sequence); err != nil {
		return ID{}, fmt.Errorf("clastkv: allocate id: %w", err)
	}
	return db.id(sequence), nil
}

// Write appends every operation in one SQLite transaction. All committed rows
// are immutable and share one database-generated TransactionID.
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
	if _, err = tx.ExecContext(ctx, "UPDATE metadata SET singleton = singleton WHERE singleton = 1"); err != nil {
		return Commit{}, fmt.Errorf("clastkv: lock database: %w", err)
	}

	transactionID, err := db.allocateID(ctx, tx)
	if err != nil {
		return Commit{}, err
	}
	commit.Entries = make([]Entry, 0, len(operations))
	for index, operation := range operations {
		entry, applyErr := db.applyOperation(ctx, tx, transactionID, operation)
		if applyErr != nil {
			return Commit{}, fmt.Errorf("clastkv: operation %d: %w", index, applyErr)
		}
		commit.Entries = append(commit.Entries, entry)
	}
	commit.TransactionID = transactionID
	if err = tx.Commit(); err != nil {
		return Commit{}, fmt.Errorf("clastkv: commit transaction: %w", err)
	}
	return commit, nil
}

func (db *DB) applyOperation(ctx context.Context, tx *sql.Tx, transactionID ID, operation Operation) (Entry, error) {
	switch operation.Type {
	case OperationCreate:
		return db.createKey(ctx, tx, transactionID, operation)
	case OperationSet:
		return db.mutateKey(ctx, tx, transactionID, operation, NodeModify)
	case OperationDelete:
		return db.mutateKey(ctx, tx, transactionID, operation, NodeDelete)
	default:
		return Entry{}, fmt.Errorf("%w: %q", ErrInvalidOperation, operation.Type)
	}
}

func (db *DB) createKey(ctx context.Context, tx *sql.Tx, transactionID ID, operation Operation) (Entry, error) {
	active, err := db.activeKeyByName(ctx, tx, operation.Name)
	if err != nil {
		return Entry{}, err
	}
	if active {
		return Entry{}, fmt.Errorf("%w: %q", ErrKeyNameActive, operation.Name)
	}
	dependency, err := db.latestNameDependency(ctx, tx, operation.Name)
	if err != nil {
		return Entry{}, err
	}

	keyID, err := db.allocateID(ctx, tx)
	if err != nil {
		return Entry{}, err
	}
	nodeID, err := db.allocateID(ctx, tx)
	if err != nil {
		return Entry{}, err
	}
	encodedNode, _ := encodeID(nodeID)
	encodedTransaction, _ := encodeID(transactionID)
	encodedKey, _ := encodeID(keyID)
	_, err = tx.ExecContext(ctx, `
		INSERT INTO log(type, node_id, transaction_id, key_id, key_name, dependency_node_id, version, value, origin)
		VALUES ('modify', ?, ?, ?, ?, ?, 0, ?, 'local')
	`, encodedNode, encodedTransaction, encodedKey, operation.Name, nullableID(dependency), operation.Value)
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: append create: %w", err)
	}
	return Entry{
		NodeID: nodeID, KeyID: keyID, KeyName: operation.Name,
		Version: 0, Value: operation.Value, Type: NodeModify, TransactionID: &transactionID,
	}, nil
}

func nullableID(id *ID) any {
	if id == nil {
		return nil
	}
	encoded, _ := encodeID(*id)
	return encoded
}

func (db *DB) mutateKey(ctx context.Context, tx *sql.Tx, transactionID ID, operation Operation, nodeType NodeType) (Entry, error) {
	encodedKey, err := db.requireID(operation.KeyID)
	if err != nil || operation.ExpectedVersion < 0 {
		return Entry{}, fmt.Errorf("%w: invalid key id or expected version", ErrInvalidOperation)
	}
	parent, visible, err := db.currentState(ctx, tx, encodedKey)
	if err != nil {
		return Entry{}, err
	}
	if !visible {
		return Entry{}, fmt.Errorf("%w: %s", ErrKeyNotFound, operation.KeyID)
	}
	if parent.Type == NodeDelete {
		return Entry{}, fmt.Errorf("%w: %s", ErrKeyDeleted, operation.KeyID)
	}
	if parent.Version != operation.ExpectedVersion {
		return Entry{}, &VersionConflictError{KeyID: operation.KeyID, Expected: operation.ExpectedVersion, Actual: parent.Version}
	}

	var value any
	if nodeType == NodeModify {
		value = operation.Value
	}
	nodeID, err := db.allocateID(ctx, tx)
	if err != nil {
		return Entry{}, err
	}
	encodedNode, _ := encodeID(nodeID)
	encodedTransaction, _ := encodeID(transactionID)
	encodedParent, _ := encodeID(parent.NodeID)
	_, err = tx.ExecContext(ctx, `
		INSERT INTO log(type, node_id, transaction_id, key_id, key_name, parent_node_id, version, value, origin)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'local')
	`, nodeType, encodedNode, encodedTransaction, encodedKey, parent.KeyName, encodedParent, parent.Version+1, value)
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: append mutation: %w", err)
	}
	parentID := parent.NodeID
	return Entry{
		NodeID: nodeID, KeyID: operation.KeyID, KeyName: parent.KeyName,
		ParentNodeID: &parentID, Version: parent.Version + 1, Value: operation.Value,
		Type: nodeType, TransactionID: &transactionID,
	}, nil
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (db *DB) activeKeyByName(ctx context.Context, q queryer, name string) (bool, error) {
	rows, err := q.QueryContext(ctx, `
        SELECT key_id FROM log
		WHERE key_id IS NOT NULL AND key_name = ?
		GROUP BY key_id ORDER BY key_id DESC
    `, name)
	if err != nil {
		return false, fmt.Errorf("clastkv: inspect key name: %w", err)
	}
	var keyIDs []string
	for rows.Next() {
		var keyID string
		if err := rows.Scan(&keyID); err != nil {
			rows.Close()
			return false, fmt.Errorf("clastkv: inspect key name: %w", err)
		}
		keyIDs = append(keyIDs, keyID)
	}
	if err := rows.Close(); err != nil {
		return false, fmt.Errorf("clastkv: inspect key name: %w", err)
	}
	for _, keyID := range keyIDs {
		entry, visible, err := db.currentState(ctx, q, keyID)
		if err != nil {
			return false, err
		}
		if visible && entry.Type == NodeModify {
			return true, nil
		}
	}
	return false, nil
}

func (db *DB) latestNameDependency(ctx context.Context, q queryer, name string) (*ID, error) {
	rows, err := q.QueryContext(ctx, `
        SELECT key_id FROM log
		WHERE key_id IS NOT NULL AND key_name = ?
		GROUP BY key_id ORDER BY key_id DESC
    `, name)
	if err != nil {
		return nil, fmt.Errorf("clastkv: inspect previous key: %w", err)
	}
	var keyIDs []string
	for rows.Next() {
		var keyID string
		if err := rows.Scan(&keyID); err != nil {
			rows.Close()
			return nil, err
		}
		keyIDs = append(keyIDs, keyID)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for _, keyID := range keyIDs {
		entry, visible, err := db.currentState(ctx, q, keyID)
		if err != nil {
			return nil, err
		}
		if visible && entry.Type == NodeDelete {
			id := entry.NodeID
			return &id, nil
		}
		// Only the most recent incarnation can have made the name available.
		return nil, nil
	}
	return nil, nil
}

func (db *DB) currentState(ctx context.Context, q queryer, encodedKey string) (Entry, bool, error) {
	latest, err := db.scanEntry(q.QueryRowContext(ctx, nodeSelect+`
        WHERE key_id = ? AND type IN ('modify', 'delete', 'conflict')
        ORDER BY sequence DESC LIMIT 1
	`, encodedKey))
	if errors.Is(err, ErrKeyNotFound) {
		return Entry{}, false, nil
	}
	if err != nil {
		return Entry{}, false, err
	}
	if latest.Type != NodeConflict {
		return latest, true, nil
	}
	if latest.VisibleNodeID == nil {
		return Entry{}, false, nil
	}
	encodedVisible, _ := encodeID(*latest.VisibleNodeID)
	visible, err := db.scanEntry(q.QueryRowContext(ctx, nodeSelect+" WHERE node_id = ?", encodedVisible))
	if err != nil {
		return Entry{}, false, err
	}
	return visible, true, nil
}

const nodeSelect = `
SELECT node_id, key_id, key_name, parent_node_id, version, value, type,
       transaction_id, conflict_from_node_id, conflict_to_node_id,
       conflict_from_version, conflict_to_version, visible_node_id
FROM log
`

type rowScanner interface{ Scan(dest ...any) error }

func (db *DB) scanEntry(row rowScanner) (Entry, error) {
	var entry Entry
	var encodedNode, encodedKey string
	var parent, transaction, from, to, visible sql.NullString
	var fromVersion, toVersion sql.NullInt64
	var value sql.NullString
	err := row.Scan(&encodedNode, &encodedKey, &entry.KeyName, &parent, &entry.Version, &value, &entry.Type,
		&transaction, &from, &to, &fromVersion, &toVersion, &visible)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, ErrKeyNotFound
	}
	if err != nil {
		return Entry{}, fmt.Errorf("clastkv: read entry: %w", err)
	}
	entry.NodeID, err = decodeID(encodedNode)
	if err != nil {
		return Entry{}, err
	}
	entry.KeyID, err = decodeID(encodedKey)
	if err != nil {
		return Entry{}, err
	}
	if value.Valid {
		entry.Value = value.String
	}
	if err := setOptionalIDs(&entry, parent, transaction, from, to, visible); err != nil {
		return Entry{}, err
	}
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

func setOptionalIDs(entry *Entry, values ...sql.NullString) error {
	targets := []**ID{&entry.ParentNodeID, &entry.TransactionID, &entry.ConflictFrom, &entry.ConflictTo, &entry.VisibleNodeID}
	for index, value := range values {
		if value.Valid {
			id, err := decodeID(value.String)
			if err != nil {
				return err
			}
			*targets[index] = &id
		}
	}
	return nil
}

func (db *DB) Create(ctx context.Context, name, value string) (Entry, error) {
	commit, err := db.Write(ctx, Operation{Type: OperationCreate, Name: name, Value: value})
	if err != nil {
		return Entry{}, err
	}
	return commit.Entries[0], nil
}

func (db *DB) Set(ctx context.Context, keyID ID, expectedVersion int64, value string) (Entry, error) {
	commit, err := db.Write(ctx, Operation{Type: OperationSet, KeyID: keyID, ExpectedVersion: expectedVersion, Value: value})
	if err != nil {
		return Entry{}, err
	}
	return commit.Entries[0], nil
}

func (db *DB) Delete(ctx context.Context, keyID ID, expectedVersion int64) (Entry, error) {
	commit, err := db.Write(ctx, Operation{Type: OperationDelete, KeyID: keyID, ExpectedVersion: expectedVersion})
	if err != nil {
		return Entry{}, err
	}
	return commit.Entries[0], nil
}

func (db *DB) Get(ctx context.Context, name string) (Entry, error) {
	if db == nil || db.sql == nil {
		return Entry{}, ErrClosed
	}
	rows, err := db.sql.QueryContext(ctx, `
		SELECT key_id FROM log WHERE key_id IS NOT NULL AND key_name = ?
		GROUP BY key_id ORDER BY key_id DESC
    `, name)
	if err != nil {
		return Entry{}, err
	}
	var keyIDs []string
	for rows.Next() {
		var keyID string
		if err := rows.Scan(&keyID); err != nil {
			rows.Close()
			return Entry{}, err
		}
		keyIDs = append(keyIDs, keyID)
	}
	if err := rows.Close(); err != nil {
		return Entry{}, err
	}
	for _, keyID := range keyIDs {
		entry, visible, err := db.currentState(ctx, db.sql, keyID)
		if err != nil {
			return Entry{}, err
		}
		if visible && entry.Type == NodeModify {
			return entry, nil
		}
	}
	return Entry{}, ErrKeyNotFound
}

func (db *DB) GetByID(ctx context.Context, keyID ID) (Entry, error) {
	if db == nil || db.sql == nil {
		return Entry{}, ErrClosed
	}
	encodedKey, err := db.requireID(keyID)
	if err != nil {
		return Entry{}, ErrKeyNotFound
	}
	entry, visible, err := db.currentState(ctx, db.sql, encodedKey)
	if err != nil {
		return Entry{}, err
	}
	if !visible {
		return Entry{}, ErrKeyNotFound
	}
	return entry, nil
}

func (db *DB) History(ctx context.Context, keyID ID) ([]Entry, error) {
	if db == nil || db.sql == nil {
		return nil, ErrClosed
	}
	encodedKey, err := db.requireID(keyID)
	if err != nil {
		return nil, ErrKeyNotFound
	}
	rows, err := db.sql.QueryContext(ctx, nodeSelect+`
        WHERE key_id = ? AND type IN ('modify', 'delete', 'conflict') ORDER BY sequence
	`, encodedKey)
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
