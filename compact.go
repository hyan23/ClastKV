package clastkv

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
)

type compactNode struct {
	sequence    int64
	nodeID      string
	keyID       string
	transaction sql.NullString
	parent      sql.NullString
	visible     sql.NullString
	nodeType    NodeType
	origin      sql.NullString
}

// Compact deletes unneeded rows from log in one SQLite transaction. It keeps
// every unpushed transaction, every conflict branch through its visible base,
// each current visible modification, an unresolved prepare, and the latest
// pushed marker.
func (db *DB) Compact(ctx context.Context) (result CompactResult, err error) {
	if db == nil || db.sql == nil {
		return CompactResult{}, ErrClosed
	}
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: begin compaction: %w", err)
	}
	defer rollbackOnError(tx, &err)
	if _, err = tx.ExecContext(ctx, "UPDATE metadata SET singleton = singleton WHERE singleton = 1"); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: lock compaction: %w", err)
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT sequence, node_id, key_id, transaction_id, parent_node_id, visible_node_id, type, origin
        FROM log WHERE type IN ('modify', 'delete', 'conflict') ORDER BY sequence
    `)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: load nodes for compaction: %w", err)
	}
	var nodes []compactNode
	byNodeID := make(map[string]compactNode)
	latestByKey := make(map[string]compactNode)
	transactionFirst := make(map[string]int64)
	for rows.Next() {
		var node compactNode
		if err := rows.Scan(&node.sequence, &node.nodeID, &node.keyID, &node.transaction, &node.parent, &node.visible, &node.nodeType, &node.origin); err != nil {
			rows.Close()
			return CompactResult{}, fmt.Errorf("clastkv: read compact node: %w", err)
		}
		nodes = append(nodes, node)
		byNodeID[node.nodeID] = node
		latestByKey[node.keyID] = node
		if node.transaction.Valid && node.origin.String == "local" {
			if first, ok := transactionFirst[node.transaction.String]; !ok || node.sequence < first {
				transactionFirst[node.transaction.String] = node.sequence
			}
		}
	}
	if err := rows.Close(); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: load nodes for compaction: %w", err)
	}

	keepSequence := make(map[int64]bool)
	var latestBoundary, latestPushedSequence int64
	var latestPayload sql.NullString
	err = tx.QueryRowContext(ctx, `
        SELECT sequence, push_boundary, payload FROM log WHERE type = 'pushed' ORDER BY sequence DESC LIMIT 1
    `).Scan(&latestPushedSequence, &latestBoundary, &latestPayload)
	if err != nil && err != sql.ErrNoRows {
		return CompactResult{}, fmt.Errorf("clastkv: read latest pushed marker: %w", err)
	}
	if latestPushedSequence != 0 {
		keepSequence[latestPushedSequence] = true
	}
	excluded := make(map[string]bool)
	if latestPayload.Valid {
		var payload pushedPayload
		if err := json.Unmarshal([]byte(latestPayload.String), &payload); err != nil {
			return CompactResult{}, fmt.Errorf("clastkv: decode latest pushed marker: %w", err)
		}
		for _, transactionID := range payload.Cascades {
			encoded, _ := encodeID(transactionID)
			excluded[encoded] = true
		}
	}
	var prepareSequence int64
	err = tx.QueryRowContext(ctx, `
        SELECT p.sequence FROM log p
        WHERE p.type = 'prepare_push'
          AND NOT EXISTS (SELECT 1 FROM log done WHERE done.type = 'pushed' AND done.push_id = p.push_id)
        ORDER BY p.sequence DESC LIMIT 1
    `).Scan(&prepareSequence)
	if err != nil && err != sql.ErrNoRows {
		return CompactResult{}, fmt.Errorf("clastkv: read prepare marker: %w", err)
	}
	if prepareSequence != 0 {
		keepSequence[prepareSequence] = true
	}
	var pulledSequence int64
	err = tx.QueryRowContext(ctx, `SELECT sequence FROM log WHERE type='pulled' ORDER BY sequence DESC LIMIT 1`).Scan(&pulledSequence)
	if err != nil && err != sql.ErrNoRows {
		return CompactResult{}, fmt.Errorf("clastkv: read pulled marker: %w", err)
	}
	if pulledSequence != 0 {
		keepSequence[pulledSequence] = true
	}

	keepNode := func(node compactNode) { keepSequence[node.sequence] = true }
	var keepAncestors func(compactNode, string)
	keepAncestors = func(node compactNode, stopNodeID string) {
		keepNode(node)
		if node.nodeID == stopNodeID || !node.parent.Valid {
			return
		}
		parent, ok := byNodeID[node.parent.String]
		if ok {
			keepAncestors(parent, stopNodeID)
		}
	}

	// Conflict nodes are permanent leaves. Preserve their rejected branch and
	// the accepted node named by visible_node_id; a nil visible ID means root.
	for _, node := range nodes {
		if node.nodeType == NodeConflict {
			stop := ""
			if node.visible.Valid {
				stop = node.visible.String
			}
			keepAncestors(node, stop)
		}
	}
	// Transactions beyond the latest completed boundary are unpushed unless the
	// latest push recorded them as local cascade conflicts.
	for _, node := range nodes {
		if !node.transaction.Valid || node.origin.String != "local" {
			continue
		}
		transactionID := node.transaction.String
		if transactionFirst[transactionID] > latestBoundary && !excluded[transactionID] {
			keepNode(node)
			if node.parent.Valid {
				parent, ok := byNodeID[node.parent.String]
				for ok {
					keepNode(parent)
					if parent.transaction.Valid && transactionFirst[parent.transaction.String] <= latestBoundary {
						break
					}
					if !parent.parent.Valid {
						break
					}
					parent, ok = byNodeID[parent.parent.String]
				}
			}
		}
	}
	// A normally accepted active key only needs its visible leaf. Conflict and
	// unpushed cases above already preserve the larger required range.
	for _, latest := range latestByKey {
		switch latest.nodeType {
		case NodeModify:
			keepNode(latest)
		case NodeConflict:
			if latest.visible.Valid {
				if visible, ok := byNodeID[latest.visible.String]; ok && visible.nodeType == NodeModify {
					keepNode(visible)
				}
			}
		}
	}

	allRows, err := tx.QueryContext(ctx, "SELECT sequence, type, key_id, transaction_id FROM log ORDER BY sequence")
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: scan log for compaction: %w", err)
	}
	var remove []int64
	removedKeys := make(map[string]bool)
	keptKeys := make(map[string]bool)
	removedTransactions := make(map[string]bool)
	keptTransactions := make(map[string]bool)
	for allRows.Next() {
		var sequence int64
		var eventType string
		var keyID, transactionID sql.NullString
		if err := allRows.Scan(&sequence, &eventType, &keyID, &transactionID); err != nil {
			allRows.Close()
			return CompactResult{}, err
		}
		if keepSequence[sequence] {
			if keyID.Valid {
				keptKeys[keyID.String] = true
			}
			if transactionID.Valid {
				keptTransactions[transactionID.String] = true
			}
			continue
		}
		remove = append(remove, sequence)
		if eventType == string(NodeModify) || eventType == string(NodeDelete) || eventType == string(NodeConflict) {
			result.Nodes++
		} else {
			result.Pushes++
		}
		if keyID.Valid {
			removedKeys[keyID.String] = true
		}
		if transactionID.Valid {
			removedTransactions[transactionID.String] = true
		}
	}
	if err := allRows.Close(); err != nil {
		return CompactResult{}, err
	}
	for keyID := range removedKeys {
		if !keptKeys[keyID] {
			result.Keys++
		}
	}
	for transactionID := range removedTransactions {
		if !keptTransactions[transactionID] {
			result.Transactions++
		}
	}
	for start := 0; start < len(remove); start += 500 {
		end := start + 500
		if end > len(remove) {
			end = len(remove)
		}
		placeholders := strings.TrimSuffix(strings.Repeat("?,", end-start), ",")
		arguments := make([]any, 0, end-start)
		for _, sequence := range remove[start:end] {
			arguments = append(arguments, sequence)
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM log WHERE sequence IN ("+placeholders+")", arguments...); err != nil {
			return CompactResult{}, fmt.Errorf("clastkv: delete pruned log rows: %w", err)
		}
	}
	if err = tx.Commit(); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: commit compaction: %w", err)
	}
	return result, nil
}
