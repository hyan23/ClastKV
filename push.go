package clastkv

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
)

// Push prepares an immutable batch, performs the remote request without a
// database transaction, and atomically records the result. An unfinished
// prepared batch is reused on retry.
func (db *DB) Push(ctx context.Context, service PushService) (PushResult, error) {
	if db == nil || db.sql == nil {
		return PushResult{}, ErrClosed
	}
	if service == nil {
		return PushResult{}, fmt.Errorf("clastkv: nil push service")
	}
	request, err := db.preparePush(ctx)
	if err != nil {
		return PushResult{}, err
	}

	// Deliberately outside any SQLite transaction: local writes can continue
	// while the service processes this immutable prepared request.
	response, err := service.Push(ctx, request)
	if err != nil {
		return PushResult{}, err
	}
	ordered, err := validatePushResponse(request, response)
	if err != nil {
		return PushResult{}, err
	}
	return db.finalizePush(ctx, request.PushID, ordered)
}

func (db *DB) preparePush(ctx context.Context) (request PushRequest, err error) {
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: begin push preparation: %w", err)
	}
	defer rollbackOnError(tx, &err)

	var pushSeq int64
	err = tx.QueryRowContext(ctx, "SELECT id FROM kv_pushes WHERE status = 'prepared' ORDER BY id LIMIT 1").Scan(&pushSeq)
	if errors.Is(err, sql.ErrNoRows) {
		inserted, insertErr := tx.ExecContext(ctx, "INSERT INTO kv_pushes(status) VALUES ('prepared')")
		if insertErr != nil {
			return PushRequest{}, fmt.Errorf("clastkv: create push: %w", insertErr)
		}
		pushSeq, err = inserted.LastInsertId()
		if err != nil {
			return PushRequest{}, fmt.Errorf("clastkv: read push id: %w", err)
		}
		inserted, err = tx.ExecContext(ctx, "INSERT INTO kv_events(event_type, push_id) VALUES ('prepare_push', ?)", pushSeq)
		if err != nil {
			return PushRequest{}, fmt.Errorf("clastkv: append prepare push event: %w", err)
		}
		prepareEvent, lastErr := inserted.LastInsertId()
		if lastErr != nil {
			return PushRequest{}, fmt.Errorf("clastkv: read prepare event id: %w", lastErr)
		}
		if _, err = tx.ExecContext(ctx, "UPDATE kv_pushes SET prepare_event_id = ? WHERE id = ?", prepareEvent, pushSeq); err != nil {
			return PushRequest{}, fmt.Errorf("clastkv: link prepare event: %w", err)
		}

		rows, queryErr := tx.QueryContext(ctx, `
            SELECT t.id
            FROM kv_transactions t
            JOIN kv_events e ON e.transaction_id = t.id
            WHERE t.status = 'unpushed' AND e.id < ?
            GROUP BY t.id
            ORDER BY MIN(e.id)
        `, prepareEvent)
		if queryErr != nil {
			return PushRequest{}, fmt.Errorf("clastkv: select push transactions: %w", queryErr)
		}
		var transactionIDs []int64
		for rows.Next() {
			var transactionID int64
			if scanErr := rows.Scan(&transactionID); scanErr != nil {
				rows.Close()
				return PushRequest{}, fmt.Errorf("clastkv: read push transaction: %w", scanErr)
			}
			transactionIDs = append(transactionIDs, transactionID)
		}
		if rowsErr := rows.Close(); rowsErr != nil {
			return PushRequest{}, fmt.Errorf("clastkv: select push transactions: %w", rowsErr)
		}
		for ordinal, transactionID := range transactionIDs {
			if _, err = tx.ExecContext(ctx, `
                INSERT INTO kv_push_items(push_id, transaction_id, ordinal) VALUES (?, ?, ?)
            `, pushSeq, transactionID, ordinal); err != nil {
				return PushRequest{}, fmt.Errorf("clastkv: add push transaction: %w", err)
			}
			if _, err = tx.ExecContext(ctx, "UPDATE kv_transactions SET status = 'prepared' WHERE id = ?", transactionID); err != nil {
				return PushRequest{}, fmt.Errorf("clastkv: prepare transaction: %w", err)
			}
		}
	} else if err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: find prepared push: %w", err)
	}

	if err = tx.Commit(); err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: commit push preparation: %w", err)
	}
	return db.loadPushRequest(ctx, pushSeq)
}

func (db *DB) loadPushRequest(ctx context.Context, pushSeq int64) (PushRequest, error) {
	request := PushRequest{PushID: db.id(pushSeq), ClientID: db.clientID}
	rows, err := db.sql.QueryContext(ctx, `
        SELECT transaction_id FROM kv_push_items WHERE push_id = ? ORDER BY ordinal
    `, pushSeq)
	if err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: load push items: %w", err)
	}
	var transactionIDs []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return PushRequest{}, fmt.Errorf("clastkv: load push item: %w", err)
		}
		transactionIDs = append(transactionIDs, id)
	}
	if err := rows.Close(); err != nil {
		return PushRequest{}, fmt.Errorf("clastkv: load push items: %w", err)
	}

	request.Transactions = make([]PushTransaction, 0, len(transactionIDs))
	for _, transactionID := range transactionIDs {
		pushTransaction := PushTransaction{ID: db.id(transactionID)}
		nodeRows, err := db.sql.QueryContext(ctx, `
            SELECT n.id, k.id, k.name, n.parent_node_id, n.version, n.value, n.node_type,
                   n.transaction_id, n.conflict_from_node_id, n.conflict_to_node_id,
                   n.conflict_from_version, n.conflict_to_version
            FROM kv_nodes n JOIN kv_keys k ON k.id = n.key_id
            WHERE n.transaction_id = ? ORDER BY n.event_id
        `, transactionID)
		if err != nil {
			return PushRequest{}, fmt.Errorf("clastkv: load transaction nodes: %w", err)
		}
		for nodeRows.Next() {
			entry, scanErr := db.scanEntry(nodeRows)
			if scanErr != nil {
				nodeRows.Close()
				return PushRequest{}, scanErr
			}
			pushTransaction.Entries = append(pushTransaction.Entries, entry)
		}
		if err := nodeRows.Close(); err != nil {
			return PushRequest{}, fmt.Errorf("clastkv: load transaction nodes: %w", err)
		}
		request.Transactions = append(request.Transactions, pushTransaction)
	}
	return request, nil
}

func validatePushResponse(request PushRequest, response PushResponse) ([]TransactionResult, error) {
	if response.PushID != request.PushID {
		return nil, fmt.Errorf("%w: response push id %s, want %s", ErrInvalidPushResult, response.PushID, request.PushID)
	}
	if len(response.Results) != len(request.Transactions) {
		return nil, fmt.Errorf("%w: got %d transaction results, want %d", ErrInvalidPushResult, len(response.Results), len(request.Transactions))
	}
	results := make(map[ID]Decision, len(response.Results))
	for _, result := range response.Results {
		if result.Decision != DecisionAccept && result.Decision != DecisionConflict {
			return nil, fmt.Errorf("%w: transaction %s has decision %q", ErrInvalidPushResult, result.TransactionID, result.Decision)
		}
		if _, duplicate := results[result.TransactionID]; duplicate {
			return nil, fmt.Errorf("%w: duplicate transaction %s", ErrInvalidPushResult, result.TransactionID)
		}
		results[result.TransactionID] = result.Decision
	}
	ordered := make([]TransactionResult, 0, len(request.Transactions))
	for _, transaction := range request.Transactions {
		decision, ok := results[transaction.ID]
		if !ok {
			return nil, fmt.Errorf("%w: missing transaction %s", ErrInvalidPushResult, transaction.ID)
		}
		ordered = append(ordered, TransactionResult{TransactionID: transaction.ID, Decision: decision})
	}
	return ordered, nil
}

func (db *DB) finalizePush(ctx context.Context, pushID ID, results []TransactionResult) (result PushResult, err error) {
	pushSeq, err := db.requireLocalID(pushID)
	if err != nil {
		return PushResult{}, fmt.Errorf("%w: push id", ErrInvalidPushResult)
	}
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return PushResult{}, fmt.Errorf("clastkv: begin push finalization: %w", err)
	}
	defer rollbackOnError(tx, &err)

	// Acquire SQLite's write lock before inspecting mutable transaction state.
	if _, err = tx.ExecContext(ctx, "UPDATE kv_pushes SET status = status WHERE id = ?", pushSeq); err != nil {
		return PushResult{}, fmt.Errorf("clastkv: lock push: %w", err)
	}
	var pushStatus string
	if err = tx.QueryRowContext(ctx, "SELECT status FROM kv_pushes WHERE id = ?", pushSeq).Scan(&pushStatus); err != nil {
		return PushResult{}, fmt.Errorf("clastkv: read push state: %w", err)
	}
	if pushStatus == "pushed" {
		if err = tx.Rollback(); err != nil {
			return PushResult{}, err
		}
		return db.loadPushResult(ctx, pushSeq)
	}

	rejected := make(map[int64]bool)
	result.PushID = pushID
	result.Results = append([]TransactionResult(nil), results...)
	for _, item := range results {
		transactionSeq, idErr := db.requireLocalID(item.TransactionID)
		if idErr != nil {
			return PushResult{}, fmt.Errorf("%w: transaction id %s", ErrInvalidPushResult, item.TransactionID)
		}
		var exists int
		if err = tx.QueryRowContext(ctx, `
            SELECT 1 FROM kv_push_items WHERE push_id = ? AND transaction_id = ?
        `, pushSeq, transactionSeq).Scan(&exists); err != nil {
			return PushResult{}, fmt.Errorf("%w: transaction %s not in push", ErrInvalidPushResult, item.TransactionID)
		}
		status := "accepted"
		if item.Decision == DecisionConflict {
			status = "conflict"
			rejected[transactionSeq] = true
		}
		if _, err = tx.ExecContext(ctx, `
            UPDATE kv_push_items SET decision = ? WHERE push_id = ? AND transaction_id = ?
        `, item.Decision, pushSeq, transactionSeq); err != nil {
			return PushResult{}, fmt.Errorf("clastkv: store decision: %w", err)
		}
		if _, err = tx.ExecContext(ctx, `
            UPDATE kv_transactions SET status = ?, resolution_push_id = ? WHERE id = ?
        `, status, pushSeq, transactionSeq); err != nil {
			return PushResult{}, fmt.Errorf("clastkv: store transaction result: %w", err)
		}
	}

	for {
		rows, queryErr := tx.QueryContext(ctx, `
            SELECT DISTINCT child.id
            FROM kv_transactions child
            JOIN kv_transaction_dependencies d ON d.transaction_id = child.id
            JOIN kv_transactions parent ON parent.id = d.depends_on_transaction_id
            WHERE child.status IN ('unpushed', 'prepared')
              AND parent.status IN ('conflict', 'cascade_conflict')
            ORDER BY child.id
        `)
		if queryErr != nil {
			return PushResult{}, fmt.Errorf("clastkv: find cascade conflicts: %w", queryErr)
		}
		var cascades []int64
		for rows.Next() {
			var transactionSeq int64
			if scanErr := rows.Scan(&transactionSeq); scanErr != nil {
				rows.Close()
				return PushResult{}, fmt.Errorf("clastkv: read cascade conflict: %w", scanErr)
			}
			cascades = append(cascades, transactionSeq)
		}
		if closeErr := rows.Close(); closeErr != nil {
			return PushResult{}, fmt.Errorf("clastkv: find cascade conflicts: %w", closeErr)
		}
		if len(cascades) == 0 {
			break
		}
		for _, transactionSeq := range cascades {
			if _, err = tx.ExecContext(ctx, `
                UPDATE kv_transactions SET status = 'cascade_conflict', resolution_push_id = ? WHERE id = ?
            `, pushSeq, transactionSeq); err != nil {
				return PushResult{}, fmt.Errorf("clastkv: mark cascade conflict: %w", err)
			}
			if !rejected[transactionSeq] {
				rejected[transactionSeq] = true
				result.CascadedConflicts = append(result.CascadedConflicts, db.id(transactionSeq))
			}
		}
	}

	keySet := make(map[int64]bool)
	for transactionSeq := range rejected {
		rows, queryErr := tx.QueryContext(ctx, "SELECT DISTINCT key_id FROM kv_nodes WHERE transaction_id = ?", transactionSeq)
		if queryErr != nil {
			return PushResult{}, fmt.Errorf("clastkv: find conflicted keys: %w", queryErr)
		}
		for rows.Next() {
			var keySeq int64
			if scanErr := rows.Scan(&keySeq); scanErr != nil {
				rows.Close()
				return PushResult{}, fmt.Errorf("clastkv: read conflicted key: %w", scanErr)
			}
			keySet[keySeq] = true
		}
		if closeErr := rows.Close(); closeErr != nil {
			return PushResult{}, fmt.Errorf("clastkv: find conflicted keys: %w", closeErr)
		}
	}
	// Prevent transient duplicate-active-name violations while restoring an old
	// key and invalidating a same-name recreation in the same finalization.
	for keySeq := range keySet {
		if _, err = tx.ExecContext(ctx, "UPDATE kv_keys SET active = 0 WHERE id = ?", keySeq); err != nil {
			return PushResult{}, fmt.Errorf("clastkv: suspend conflicted key: %w", err)
		}
	}
	for keySeq := range keySet {
		created, appendErr := db.appendConflictForKey(ctx, tx, pushSeq, keySeq, rejected)
		if appendErr != nil {
			return PushResult{}, appendErr
		}
		if created {
			result.ConflictNodeCount++
		}
	}

	inserted, err := tx.ExecContext(ctx, "INSERT INTO kv_events(event_type, push_id) VALUES ('pushed', ?)", pushSeq)
	if err != nil {
		return PushResult{}, fmt.Errorf("clastkv: append pushed event: %w", err)
	}
	pushedEvent, err := inserted.LastInsertId()
	if err != nil {
		return PushResult{}, fmt.Errorf("clastkv: read pushed event id: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `
        UPDATE kv_pushes SET status = 'pushed', pushed_event_id = ? WHERE id = ?
    `, pushedEvent, pushSeq); err != nil {
		return PushResult{}, fmt.Errorf("clastkv: finish push: %w", err)
	}
	if err = tx.Commit(); err != nil {
		return PushResult{}, fmt.Errorf("clastkv: commit push finalization: %w", err)
	}
	sort.Slice(result.CascadedConflicts, func(i, j int) bool {
		return result.CascadedConflicts[i].Sequence < result.CascadedConflicts[j].Sequence
	})
	return result, nil
}

func (db *DB) appendConflictForKey(ctx context.Context, tx *sql.Tx, pushSeq, keySeq int64, rejected map[int64]bool) (bool, error) {
	var name string
	var current sql.NullInt64
	if err := tx.QueryRowContext(ctx, "SELECT name, current_node_id FROM kv_keys WHERE id = ?", keySeq).Scan(&name, &current); err != nil {
		return false, fmt.Errorf("clastkv: read conflicted key: %w", err)
	}
	if !current.Valid {
		return false, nil
	}

	tailSeq := current.Int64
	cursor := tailSeq
	var fromSeq, toSeq, fromVersion, toVersion int64
	var base sql.NullInt64
	for {
		var parent, transaction sql.NullInt64
		var version int64
		if err := tx.QueryRowContext(ctx, `
            SELECT parent_node_id, version, transaction_id FROM kv_nodes WHERE id = ?
        `, cursor).Scan(&parent, &version, &transaction); err != nil {
			return false, fmt.Errorf("clastkv: walk conflict branch: %w", err)
		}
		if !transaction.Valid || !rejected[transaction.Int64] {
			base = sql.NullInt64{Int64: cursor, Valid: true}
			break
		}
		if toSeq == 0 {
			toSeq, toVersion = cursor, version
		}
		fromSeq, fromVersion = cursor, version
		if !parent.Valid {
			base = sql.NullInt64{}
			break
		}
		cursor = parent.Int64
	}
	if fromSeq == 0 {
		// The rejected transaction belongs to an older, non-current branch.
		return false, nil
	}

	inserted, err := tx.ExecContext(ctx, `
        INSERT INTO kv_nodes(
            key_id, parent_node_id, version, node_type, push_id,
            conflict_from_node_id, conflict_to_node_id, conflict_from_version, conflict_to_version
        ) VALUES (?, ?, ?, 'conflict', ?, ?, ?, ?, ?)
    `, keySeq, toSeq, toVersion+1, pushSeq, fromSeq, toSeq, fromVersion, toVersion)
	if err != nil {
		return false, fmt.Errorf("clastkv: append conflict node: %w", err)
	}
	conflictSeq, err := inserted.LastInsertId()
	if err != nil {
		return false, fmt.Errorf("clastkv: read conflict node id: %w", err)
	}
	inserted, err = tx.ExecContext(ctx, `
        INSERT INTO kv_events(event_type, node_id, push_id) VALUES ('conflict', ?, ?)
    `, conflictSeq, pushSeq)
	if err != nil {
		return false, fmt.Errorf("clastkv: append conflict event: %w", err)
	}
	eventSeq, err := inserted.LastInsertId()
	if err != nil {
		return false, fmt.Errorf("clastkv: read conflict event id: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE kv_nodes SET event_id = ? WHERE id = ?", eventSeq, conflictSeq); err != nil {
		return false, fmt.Errorf("clastkv: link conflict event: %w", err)
	}

	active := 0
	if base.Valid {
		var nodeType NodeType
		if err := tx.QueryRowContext(ctx, "SELECT node_type FROM kv_nodes WHERE id = ?", base.Int64).Scan(&nodeType); err != nil {
			return false, fmt.Errorf("clastkv: read restored node: %w", err)
		}
		if nodeType == NodeModify {
			active = 1
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE kv_keys SET current_node_id = ?, active = ? WHERE id = ?", base, active, keySeq); err != nil {
		return false, fmt.Errorf("clastkv: restore visible key: %w", err)
	}
	return true, nil
}

func (db *DB) loadPushResult(ctx context.Context, pushSeq int64) (PushResult, error) {
	result := PushResult{PushID: db.id(pushSeq)}
	rows, err := db.sql.QueryContext(ctx, `
        SELECT transaction_id, decision FROM kv_push_items WHERE push_id = ? ORDER BY ordinal
    `, pushSeq)
	if err != nil {
		return PushResult{}, err
	}
	for rows.Next() {
		var transactionSeq int64
		var decision Decision
		if err := rows.Scan(&transactionSeq, &decision); err != nil {
			rows.Close()
			return PushResult{}, err
		}
		result.Results = append(result.Results, TransactionResult{TransactionID: db.id(transactionSeq), Decision: decision})
	}
	if err := rows.Close(); err != nil {
		return PushResult{}, err
	}
	rows, err = db.sql.QueryContext(ctx, `
        SELECT id FROM kv_transactions WHERE resolution_push_id = ? AND status = 'cascade_conflict' ORDER BY id
    `, pushSeq)
	if err != nil {
		return PushResult{}, err
	}
	for rows.Next() {
		var transactionSeq int64
		if err := rows.Scan(&transactionSeq); err != nil {
			rows.Close()
			return PushResult{}, err
		}
		result.CascadedConflicts = append(result.CascadedConflicts, db.id(transactionSeq))
	}
	if err := rows.Close(); err != nil {
		return PushResult{}, err
	}
	if err := db.sql.QueryRowContext(ctx, "SELECT COUNT(*) FROM kv_nodes WHERE push_id = ? AND node_type = 'conflict'", pushSeq).Scan(&result.ConflictNodeCount); err != nil {
		return PushResult{}, err
	}
	return result, nil
}
