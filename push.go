package clastkv

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

type preparePayload struct {
	TransactionIDs []ID `json:"transaction_ids"`
}

type storedResult struct {
	TransactionID ID       `json:"transaction_id"`
	Decision      Decision `json:"decision"`
}

type pushedPayload struct {
	Results  []storedResult `json:"results"`
	Cascades []ID           `json:"cascaded_conflicts,omitempty"`
}

func (db *DB) Push(ctx context.Context, service PushService) (PushResult, error) {
	request, results, err := db.performPushRequest(ctx, service)
	if err != nil {
		return PushResult{}, err
	}
	return db.finalizePush(ctx, request.PushID, results)
}

func (db *DB) performPushRequest(ctx context.Context, service PushService) (PushRequest, []TransactionResult, error) {
	if db == nil || db.sql == nil {
		return PushRequest{}, nil, ErrClosed
	}
	if service == nil {
		return PushRequest{}, nil, fmt.Errorf("clastkv: nil push service")
	}
	request, err := db.preparePush(ctx)
	if err != nil {
		return PushRequest{}, nil, err
	}
	response, err := service.Push(ctx, request)
	if err != nil {
		return PushRequest{}, nil, err
	}
	results, err := validatePushResponse(request, response)
	return request, results, err
}

func (db *DB) preparePush(ctx context.Context) (request PushRequest, err error) {
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: begin push preparation: %w", err)
	}
	defer rollbackOnError(tx, &err)
	if _, err = tx.ExecContext(ctx, "UPDATE metadata SET singleton = singleton WHERE singleton = 1"); err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: lock push preparation: %w", err)
	}

	var encodedPush, payloadJSON string
	var boundary int64
	err = tx.QueryRowContext(ctx, `
        SELECT p.push_id, p.push_boundary, p.payload
        FROM log p
        WHERE p.type = 'prepare_push'
          AND NOT EXISTS (SELECT 1 FROM log d WHERE d.type = 'pushed' AND d.push_id = p.push_id)
        ORDER BY p.sequence LIMIT 1
    `).Scan(&encodedPush, &boundary, &payloadJSON)
	if errors.Is(err, sql.ErrNoRows) {
		lastBoundary, excluded, loadErr := loadLatestPushBoundary(ctx, tx)
		if loadErr != nil {
			return PushRequest{}, loadErr
		}
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(sequence), 0) FROM log").Scan(&boundary); err != nil {
			return PushRequest{}, fmt.Errorf("clastkv: calculate push boundary: %w", err)
		}
		rows, queryErr := tx.QueryContext(ctx, `
            SELECT transaction_id FROM log
            WHERE type IN ('modify', 'delete') AND origin = 'local'
              AND sequence > ? AND sequence <= ?
            GROUP BY transaction_id ORDER BY MIN(sequence)
        `, lastBoundary, boundary)
		if queryErr != nil {
			return PushRequest{}, fmt.Errorf("clastkv: select push transactions: %w", queryErr)
		}
		var prepared preparePayload
		for rows.Next() {
			var encodedTransaction string
			if err := rows.Scan(&encodedTransaction); err != nil {
				rows.Close()
				return PushRequest{}, err
			}
			if excluded[encodedTransaction] {
				continue
			}
			transactionID, err := decodeID(encodedTransaction)
			if err != nil {
				rows.Close()
				return PushRequest{}, err
			}
			prepared.TransactionIDs = append(prepared.TransactionIDs, transactionID)
		}
		if err := rows.Close(); err != nil {
			return PushRequest{}, err
		}
		payload, err := json.Marshal(prepared)
		if err != nil {
			return PushRequest{}, err
		}
		payloadJSON = string(payload)
		pushID, err := db.allocateID(ctx, tx)
		if err != nil {
			return PushRequest{}, err
		}
		encodedPush, _ = encodeID(pushID)
		if _, err := tx.ExecContext(ctx, `
            INSERT INTO log(type, push_id, push_boundary, payload)
            VALUES ('prepare_push', ?, ?, ?)
        `, encodedPush, boundary, payloadJSON); err != nil {
			return PushRequest{}, fmt.Errorf("clastkv: append prepare push: %w", err)
		}
	} else if err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: find prepared push: %w", err)
	}
	if err = tx.Commit(); err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: commit push preparation: %w", err)
	}
	pushID, err := decodeID(encodedPush)
	if err != nil {
		return PushRequest{}, err
	}
	return db.loadPushRequest(ctx, pushID, payloadJSON)
}

func loadLatestPushBoundary(ctx context.Context, q queryer) (int64, map[string]bool, error) {
	excluded := make(map[string]bool)
	var boundary int64
	var payloadJSON string
	err := q.QueryRowContext(ctx, `
        SELECT push_boundary, payload FROM log WHERE type = 'pushed' ORDER BY sequence DESC LIMIT 1
    `).Scan(&boundary, &payloadJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, excluded, nil
	}
	if err != nil {
		return 0, nil, fmt.Errorf("clastkv: read previous push: %w", err)
	}
	var payload pushedPayload
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		return 0, nil, fmt.Errorf("clastkv: decode previous push: %w", err)
	}
	for _, id := range payload.Cascades {
		encoded, _ := encodeID(id)
		excluded[encoded] = true
	}
	return boundary, excluded, nil
}

func (db *DB) loadPushRequest(ctx context.Context, pushID ID, payloadJSON string) (PushRequest, error) {
	var prepared preparePayload
	if err := json.Unmarshal([]byte(payloadJSON), &prepared); err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: decode prepare push: %w", err)
	}
	request := PushRequest{PushID: pushID, ClientID: db.clientID}
	for _, transactionID := range prepared.TransactionIDs {
		encodedTransaction, _ := encodeID(transactionID)
		item := PushTransaction{ID: transactionID}
		rows, err := db.sql.QueryContext(ctx, nodeSelect+`
            WHERE transaction_id = ? AND type IN ('modify', 'delete') ORDER BY sequence
        `, encodedTransaction)
		if err != nil {
			return PushRequest{}, err
		}
		for rows.Next() {
			entry, err := db.scanEntry(rows)
			if err != nil {
				rows.Close()
				return PushRequest{}, err
			}
			item.Entries = append(item.Entries, entry)
		}
		if err := rows.Close(); err != nil {
			return PushRequest{}, err
		}
		request.Transactions = append(request.Transactions, item)
	}
	return request, nil
}

func validatePushResponse(request PushRequest, response PushResponse) ([]TransactionResult, error) {
	if response.PushID != request.PushID || len(response.Results) != len(request.Transactions) {
		return nil, ErrInvalidPushResult
	}
	decisions := make(map[ID]Decision, len(response.Results))
	for _, result := range response.Results {
		if result.Decision != DecisionAccept && result.Decision != DecisionConflict {
			return nil, ErrInvalidPushResult
		}
		if _, exists := decisions[result.TransactionID]; exists {
			return nil, ErrInvalidPushResult
		}
		decisions[result.TransactionID] = result.Decision
	}
	ordered := make([]TransactionResult, 0, len(request.Transactions))
	for _, transaction := range request.Transactions {
		decision, ok := decisions[transaction.ID]
		if !ok {
			return nil, ErrInvalidPushResult
		}
		ordered = append(ordered, TransactionResult{TransactionID: transaction.ID, Decision: decision})
	}
	return ordered, nil
}

func (db *DB) finalizePush(ctx context.Context, pushID ID, results []TransactionResult) (result PushResult, err error) {
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return PushResult{}, err
	}
	defer rollbackOnError(tx, &err)
	if _, err = tx.ExecContext(ctx, "UPDATE metadata SET singleton = singleton WHERE singleton = 1"); err != nil {
		return PushResult{}, err
	}
	result, err = db.finalizePushInTx(ctx, tx, pushID, results)
	if err != nil {
		return PushResult{}, err
	}
	if err = tx.Commit(); err != nil {
		return PushResult{}, err
	}
	return result, nil
}

type logNodeDependency struct {
	nodeID, transaction, keyID string
	parent, explicit           sql.NullString
	sequence                   int64
	origin                     string
}

func (db *DB) finalizePushInTx(ctx context.Context, tx *sql.Tx, pushID ID, results []TransactionResult) (PushResult, error) {
	encodedPush, err := db.requireLocalID(pushID)
	if err != nil {
		return PushResult{}, ErrInvalidPushResult
	}
	var stored string
	err = tx.QueryRowContext(ctx, `SELECT payload FROM log WHERE type='pushed' AND push_id=? ORDER BY sequence DESC LIMIT 1`, encodedPush).Scan(&stored)
	if err == nil {
		return db.decodePushResult(ctx, tx, pushID, stored)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return PushResult{}, err
	}
	var boundary int64
	var prepareJSON string
	if err := tx.QueryRowContext(ctx, `SELECT push_boundary,payload FROM log WHERE type='prepare_push' AND push_id=?`, encodedPush).Scan(&boundary, &prepareJSON); err != nil {
		return PushResult{}, err
	}
	var prepared preparePayload
	if err := json.Unmarshal([]byte(prepareJSON), &prepared); err != nil || len(prepared.TransactionIDs) != len(results) {
		return PushResult{}, ErrInvalidPushResult
	}
	rejected := make(map[string]bool)
	payload := pushedPayload{}
	for index, result := range results {
		if result.TransactionID != prepared.TransactionIDs[index] {
			return PushResult{}, ErrInvalidPushResult
		}
		encoded, err := db.requireLocalID(result.TransactionID)
		if err != nil {
			return PushResult{}, ErrInvalidPushResult
		}
		payload.Results = append(payload.Results, storedResult{TransactionID: result.TransactionID, Decision: result.Decision})
		if result.Decision == DecisionConflict {
			rejected[encoded] = true
		}
	}

	nodes, nodeTransactions, transactionFirst, dependencies, err := loadDependencyGraph(ctx, tx)
	if err != nil {
		return PushResult{}, err
	}
	var cascades []ID
	for changed := true; changed; {
		changed = false
		for transaction, first := range transactionFirst {
			if first <= boundary || rejected[transaction] {
				continue
			}
			for dependency := range dependencies[transaction] {
				if rejected[dependency] {
					rejected[transaction] = true
					id, _ := decodeID(transaction)
					cascades = append(cascades, id)
					changed = true
					break
				}
			}
		}
	}
	_ = nodeTransactions
	sort.Slice(cascades, func(i, j int) bool { return cascades[i].Sequence < cascades[j].Sequence })
	payload.Cascades = cascades

	keys := make(map[string]bool)
	for _, node := range nodes {
		if rejected[node.transaction] {
			keys[node.keyID] = true
		}
	}
	conflicts := 0
	for key := range keys {
		created, err := db.appendConflictForKey(ctx, tx, pushID, key, rejected)
		if err != nil {
			return PushResult{}, err
		}
		if created {
			conflicts++
		}
	}
	payloadBytes, _ := json.Marshal(payload)
	if _, err := tx.ExecContext(ctx, `INSERT INTO log(type,push_id,push_boundary,payload) VALUES('pushed',?,?,?)`, encodedPush, boundary, string(payloadBytes)); err != nil {
		return PushResult{}, err
	}
	return PushResult{PushID: pushID, Results: append([]TransactionResult(nil), results...), CascadedConflicts: cascades, ConflictNodeCount: conflicts}, nil
}

func loadDependencyGraph(ctx context.Context, q queryer) ([]logNodeDependency, map[string]string, map[string]int64, map[string]map[string]bool, error) {
	rows, err := q.QueryContext(ctx, `
        SELECT node_id,transaction_id,key_id,parent_node_id,dependency_node_id,sequence,origin
        FROM log WHERE type IN ('modify','delete') ORDER BY sequence
    `)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	var nodes []logNodeDependency
	nodeTransactions := make(map[string]string)
	transactionFirst := make(map[string]int64)
	for rows.Next() {
		var node logNodeDependency
		if err := rows.Scan(&node.nodeID, &node.transaction, &node.keyID, &node.parent, &node.explicit, &node.sequence, &node.origin); err != nil {
			rows.Close()
			return nil, nil, nil, nil, err
		}
		nodes = append(nodes, node)
		nodeTransactions[node.nodeID] = node.transaction
		if node.origin == "local" {
			if first, ok := transactionFirst[node.transaction]; !ok || node.sequence < first {
				transactionFirst[node.transaction] = node.sequence
			}
		}
	}
	if err := rows.Close(); err != nil {
		return nil, nil, nil, nil, err
	}
	dependencies := make(map[string]map[string]bool)
	for _, node := range nodes {
		if node.origin != "local" {
			continue
		}
		for _, reference := range []sql.NullString{node.parent, node.explicit} {
			if !reference.Valid {
				continue
			}
			parentTransaction := nodeTransactions[reference.String]
			if parentTransaction != "" && parentTransaction != node.transaction {
				if dependencies[node.transaction] == nil {
					dependencies[node.transaction] = make(map[string]bool)
				}
				dependencies[node.transaction][parentTransaction] = true
			}
		}
	}
	return nodes, nodeTransactions, transactionFirst, dependencies, nil
}

func (db *DB) appendConflictForKey(ctx context.Context, tx *sql.Tx, pushID ID, encodedKey string, rejected map[string]bool) (bool, error) {
	current, err := db.scanEntry(tx.QueryRowContext(ctx, nodeSelect+` WHERE key_id=? AND type IN ('modify','delete','conflict') ORDER BY sequence DESC LIMIT 1`, encodedKey))
	if err != nil {
		return false, err
	}
	cursor := current
	var from, to Entry
	var base *Entry
	for {
		encodedTransaction := ""
		if cursor.TransactionID != nil {
			encodedTransaction, _ = encodeID(*cursor.TransactionID)
		}
		if encodedTransaction == "" || !rejected[encodedTransaction] {
			copy := cursor
			base = &copy
			break
		}
		if !to.NodeID.valid() {
			to = cursor
		}
		from = cursor
		if cursor.ParentNodeID == nil {
			break
		}
		encodedParent, _ := encodeID(*cursor.ParentNodeID)
		cursor, err = db.scanEntry(tx.QueryRowContext(ctx, nodeSelect+" WHERE node_id=?", encodedParent))
		if err != nil {
			return false, err
		}
	}
	if !from.NodeID.valid() {
		return false, nil
	}
	nodeID, err := db.allocateID(ctx, tx)
	if err != nil {
		return false, err
	}
	encodedNode, _ := encodeID(nodeID)
	encodedPush, _ := encodeID(pushID)
	encodedParent, _ := encodeID(to.NodeID)
	encodedFrom, _ := encodeID(from.NodeID)
	var visible any
	if base != nil {
		visible, _ = encodeID(base.NodeID)
	}
	if _, err := tx.ExecContext(ctx, `
        INSERT INTO log(type,node_id,key_id,key_name,parent_node_id,version,push_id,
            conflict_from_node_id,conflict_to_node_id,conflict_from_version,conflict_to_version,visible_node_id)
        VALUES('conflict',?,?,?,?,?,?,?,?,?,?,?)
    `, encodedNode, encodedKey, current.KeyName, encodedParent, to.Version+1, encodedPush,
		encodedFrom, encodedParent, from.Version, to.Version, visible); err != nil {
		return false, err
	}
	return true, nil
}

func (db *DB) decodePushResult(ctx context.Context, q queryer, pushID ID, payloadJSON string) (PushResult, error) {
	var payload pushedPayload
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		return PushResult{}, err
	}
	result := PushResult{PushID: pushID, CascadedConflicts: payload.Cascades}
	for _, item := range payload.Results {
		result.Results = append(result.Results, TransactionResult{TransactionID: item.TransactionID, Decision: item.Decision})
	}
	encodedPush, _ := encodeID(pushID)
	if err := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM log WHERE type='conflict' AND push_id=?`, encodedPush).Scan(&result.ConflictNodeCount); err != nil {
		return PushResult{}, err
	}
	return result, nil
}
