package clastkv

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

type pulledPayload struct {
	Cursor            string `json:"cursor"`
	LastTransactionID ID     `json:"last_transaction_id"`
}

type mergeDecision int

const (
	mergeAppend mergeDecision = iota + 1
	mergeIgnore
	mergeWait
)

// Pull downloads accepted remote transactions without changing local state.
func (db *DB) Pull(ctx context.Context, service PullService) (PullBatch, error) {
	if db == nil || db.sql == nil {
		return PullBatch{}, ErrClosed
	}
	if service == nil {
		return PullBatch{}, fmt.Errorf("clastkv: nil pull service")
	}
	cursor, err := db.latestPulledCursor(ctx, db.sql)
	if err != nil {
		return PullBatch{}, err
	}
	batch, err := service.Pull(ctx, PullRequest{ClientID: db.clientID, Cursor: cursor})
	if err != nil {
		return PullBatch{}, err
	}
	if batch.AfterCursor != cursor {
		return PullBatch{}, fmt.Errorf("%w: response starts at %q, want %q", ErrInvalidPullResult, batch.AfterCursor, cursor)
	}
	return batch, nil
}

// Merge atomically processes the longest mergeable prefix of batch. Pulled
// data is invisible before this method commits.
func (db *DB) Merge(ctx context.Context, batch PullBatch) (result MergeResult, err error) {
	if db == nil || db.sql == nil {
		return MergeResult{}, ErrClosed
	}
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return MergeResult{}, err
	}
	defer rollbackOnError(tx, &err)
	if _, err = tx.ExecContext(ctx, "UPDATE metadata SET singleton=singleton WHERE singleton=1"); err != nil {
		return MergeResult{}, err
	}
	result, err = db.mergeBatchInTx(ctx, tx, batch)
	if err != nil {
		return MergeResult{}, err
	}
	if err = tx.Commit(); err != nil {
		return MergeResult{}, err
	}
	return result, nil
}

// PushAndMerge finalizes a push and merges a previously downloaded batch in
// one SQLite transaction. The network push request remains outside the lock.
func (db *DB) PushAndMerge(ctx context.Context, service PushService, batch PullBatch) (result SyncResult, err error) {
	request, decisions, err := db.performPushRequest(ctx, service)
	if err != nil {
		return SyncResult{}, err
	}
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return SyncResult{}, err
	}
	defer rollbackOnError(tx, &err)
	if _, err = tx.ExecContext(ctx, "UPDATE metadata SET singleton=singleton WHERE singleton=1"); err != nil {
		return SyncResult{}, err
	}
	result.Push, err = db.finalizePushInTx(ctx, tx, request.PushID, decisions)
	if err != nil {
		return SyncResult{}, err
	}
	result.Merge, err = db.mergeBatchInTx(ctx, tx, batch)
	if err != nil {
		return SyncResult{}, err
	}
	if err = tx.Commit(); err != nil {
		return SyncResult{}, err
	}
	return result, nil
}

func (db *DB) mergeBatchInTx(ctx context.Context, tx *sql.Tx, batch PullBatch) (MergeResult, error) {
	currentCursor, err := db.latestPulledCursor(ctx, tx)
	if err != nil {
		return MergeResult{}, err
	}
	if batch.AfterCursor != currentCursor {
		resumeAt := -1
		for index, pulled := range batch.Transactions {
			if pulled.Cursor == currentCursor {
				resumeAt = index
				break
			}
		}
		if resumeAt >= 0 {
			batch.Transactions = batch.Transactions[resumeAt+1:]
			batch.AfterCursor = currentCursor
		} else {
			allPresent, err := db.batchAlreadyPresent(ctx, tx, batch)
			if err != nil {
				return MergeResult{}, err
			}
			if allPresent {
				return MergeResult{Processed: len(batch.Transactions), Ignored: len(batch.Transactions), Cursor: currentCursor}, nil
			}
			return MergeResult{}, fmt.Errorf("%w: batch cursor %q, current %q", ErrInvalidPullResult, batch.AfterCursor, currentCursor)
		}
	}
	boundary, _, err := loadLatestPushBoundary(ctx, tx)
	if err != nil {
		return MergeResult{}, err
	}
	result := MergeResult{Cursor: currentCursor}
	var lastTransaction ID
	for _, pulled := range batch.Transactions {
		if pulled.Cursor == "" || !pulled.Transaction.ID.valid() || len(pulled.Transaction.Entries) == 0 {
			return MergeResult{}, ErrInvalidPullResult
		}
		decision, err := db.classifyRemoteTransaction(ctx, tx, pulled.Transaction, boundary)
		if err != nil {
			return MergeResult{}, err
		}
		if decision == mergeWait {
			blocked := pulled.Transaction.ID
			result.Blocked = true
			result.BlockedTransaction = &blocked
			break
		}
		if decision == mergeAppend {
			if err := db.appendRemoteTransaction(ctx, tx, pulled.Transaction); err != nil {
				return MergeResult{}, err
			}
			result.Merged++
		} else {
			result.Ignored++
		}
		result.Processed++
		result.Cursor = pulled.Cursor
		lastTransaction = pulled.Transaction.ID
	}
	if result.Processed > 0 {
		payload, _ := json.Marshal(pulledPayload{Cursor: result.Cursor, LastTransactionID: lastTransaction})
		if _, err := tx.ExecContext(ctx, `INSERT INTO log(type,payload) VALUES('pulled',?)`, string(payload)); err != nil {
			return MergeResult{}, fmt.Errorf("clastkv: append pulled: %w", err)
		}
	}
	return result, nil
}

func (db *DB) latestPulledCursor(ctx context.Context, q queryer) (string, error) {
	var payloadJSON string
	err := q.QueryRowContext(ctx, `SELECT payload FROM log WHERE type='pulled' ORDER BY sequence DESC LIMIT 1`).Scan(&payloadJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var payload pulledPayload
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		return "", err
	}
	return payload.Cursor, nil
}

func (db *DB) batchAlreadyPresent(ctx context.Context, q queryer, batch PullBatch) (bool, error) {
	for _, pulled := range batch.Transactions {
		for _, entry := range pulled.Transaction.Entries {
			encoded, err := encodeID(entry.NodeID)
			if err != nil {
				return false, err
			}
			var exists int
			if err := q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM log WHERE node_id=?)", encoded).Scan(&exists); err != nil {
				return false, err
			}
			if exists == 0 {
				return false, nil
			}
		}
	}
	return true, nil
}

func (db *DB) classifyRemoteTransaction(ctx context.Context, tx *sql.Tx, transaction PushTransaction, pushedBoundary int64) (mergeDecision, error) {
	existing := 0
	for _, entry := range transaction.Entries {
		if entry.TransactionID == nil || *entry.TransactionID != transaction.ID ||
			(entry.Type != NodeModify && entry.Type != NodeDelete) || !entry.NodeID.valid() || !entry.KeyID.valid() {
			return 0, ErrInvalidPullResult
		}
		encodedNode, _ := encodeID(entry.NodeID)
		var present int
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM log WHERE node_id=?)", encodedNode).Scan(&present); err != nil {
			return 0, err
		}
		existing += present
	}
	if existing == len(transaction.Entries) {
		checkedNames := make(map[string]bool)
		for _, entry := range transaction.Entries {
			if checkedNames[entry.KeyName] {
				continue
			}
			checkedNames[entry.KeyName] = true
			local, found, err := db.activeEntryByName(ctx, tx, entry.KeyName)
			if err != nil {
				return 0, err
			}
			if found {
				confirmed, err := db.entryConfirmed(ctx, tx, local, pushedBoundary)
				if err != nil {
					return 0, err
				}
				if !confirmed {
					return mergeWait, nil
				}
			}
		}
		return mergeIgnore, nil
	}
	if existing != 0 {
		return 0, fmt.Errorf("%w: transaction %s is partially present", ErrMergeInconsistent, transaction.ID)
	}

	type keyRange struct{ first, last Entry }
	keys := make(map[ID]keyRange)
	previous := make(map[ID]Entry)
	for _, entry := range transaction.Entries {
		rangeForKey, ok := keys[entry.KeyID]
		if !ok {
			rangeForKey.first = entry
		} else {
			prior := previous[entry.KeyID]
			if prior.Type == NodeDelete || entry.KeyName != prior.KeyName || entry.Version != prior.Version+1 ||
				entry.ParentNodeID == nil || *entry.ParentNodeID != prior.NodeID {
				return 0, fmt.Errorf("%w: malformed remote key chain", ErrMergeInconsistent)
			}
		}
		rangeForKey.last = entry
		keys[entry.KeyID] = rangeForKey
		previous[entry.KeyID] = entry
	}
	var transactionDecision mergeDecision
	for _, remote := range keys {
		local, found, err := db.activeEntryByName(ctx, tx, remote.first.KeyName)
		if err != nil {
			return 0, err
		}
		decision := mergeAppend
		if found {
			confirmed, err := db.entryConfirmed(ctx, tx, local, pushedBoundary)
			if err != nil {
				return 0, err
			}
			if !confirmed {
				return mergeWait, nil
			}
			if local.KeyID != remote.first.KeyID {
				decision = mergeIgnore
			} else if local.Version < remote.first.Version {
				if local.Version+1 != remote.first.Version || remote.first.ParentNodeID == nil || *remote.first.ParentNodeID != local.NodeID {
					return 0, fmt.Errorf("%w: remote chain does not follow local leaf", ErrMergeInconsistent)
				}
				decision = mergeAppend
			} else if local.Version >= remote.last.Version {
				decision = mergeIgnore
			} else {
				return 0, fmt.Errorf("%w: local version splits transaction", ErrMergeInconsistent)
			}
		}
		if transactionDecision == 0 {
			transactionDecision = decision
		} else if transactionDecision != decision {
			return 0, fmt.Errorf("%w: keys disagree on merge decision", ErrMergeInconsistent)
		}
	}
	return transactionDecision, nil
}

func (db *DB) activeEntryByName(ctx context.Context, q queryer, name string) (Entry, bool, error) {
	rows, err := q.QueryContext(ctx, `SELECT key_id FROM log WHERE key_name=? AND key_id IS NOT NULL GROUP BY key_id ORDER BY MAX(sequence) DESC`, name)
	if err != nil {
		return Entry{}, false, err
	}
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			rows.Close()
			return Entry{}, false, err
		}
		keys = append(keys, key)
	}
	rows.Close()
	for _, key := range keys {
		entry, visible, err := db.currentState(ctx, q, key)
		if err != nil {
			return Entry{}, false, err
		}
		if visible && entry.Type == NodeModify {
			return entry, true, nil
		}
	}
	return Entry{}, false, nil
}

func (db *DB) entryConfirmed(ctx context.Context, q queryer, entry Entry, pushedBoundary int64) (bool, error) {
	encodedNode, _ := encodeID(entry.NodeID)
	var sequence int64
	var origin string
	if err := q.QueryRowContext(ctx, "SELECT sequence,origin FROM log WHERE node_id=?", encodedNode).Scan(&sequence, &origin); err != nil {
		return false, err
	}
	return origin == "remote" || (origin == "local" && sequence <= pushedBoundary), nil
}

func (db *DB) appendRemoteTransaction(ctx context.Context, tx *sql.Tx, transaction PushTransaction) error {
	encodedTransaction, err := encodeID(transaction.ID)
	if err != nil {
		return ErrInvalidPullResult
	}
	for _, entry := range transaction.Entries {
		encodedNode, _ := encodeID(entry.NodeID)
		encodedKey, _ := encodeID(entry.KeyID)
		var parent any
		if entry.ParentNodeID != nil {
			parent, _ = encodeID(*entry.ParentNodeID)
		}
		var value any
		if entry.Type == NodeModify {
			value = entry.Value
		}
		if _, err := tx.ExecContext(ctx, `
            INSERT INTO log(type,node_id,transaction_id,key_id,key_name,parent_node_id,version,value,origin)
            VALUES(?,?,?,?,?,?,?,?, 'remote')
        `, entry.Type, encodedNode, encodedTransaction, encodedKey, entry.KeyName, parent, entry.Version, value); err != nil {
			return fmt.Errorf("clastkv: append remote node: %w", err)
		}
	}
	return nil
}
