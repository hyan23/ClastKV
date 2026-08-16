package clastkv

import (
	"context"
	"database/sql"
	"fmt"
)

// Compact prunes the log atomically while preserving every unpushed node, the
// latest push boundary, and each conflict branch back through its nearest
// accepted base node.
func (db *DB) Compact(ctx context.Context) (result CompactResult, err error) {
	if db == nil || db.sql == nil {
		return CompactResult{}, ErrClosed
	}
	tx, err := db.sql.BeginTx(ctx, nil)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: begin compaction: %w", err)
	}
	defer rollbackOnError(tx, &err)
	if _, err = tx.ExecContext(ctx, "CREATE TEMP TABLE IF NOT EXISTS kv_keep_nodes(id INTEGER PRIMARY KEY)"); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: create compaction set: %w", err)
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM kv_keep_nodes"); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: clear compaction set: %w", err)
	}

	// Traverse only until the first accepted node. That node becomes a retained
	// branch root; older history is no longer needed for push or conflict recovery.
	if _, err = tx.ExecContext(ctx, `
        INSERT OR IGNORE INTO kv_keep_nodes(id)
        WITH RECURSIVE required(id, walk_parent) AS (
            SELECT n.id,
                   CASE
                     WHEN n.node_type = 'conflict' THEN 1
                     WHEN t.status IN ('unpushed', 'prepared') THEN 1
                     ELSE 0
                   END
            FROM kv_nodes n
            LEFT JOIN kv_transactions t ON t.id = n.transaction_id
            WHERE n.node_type = 'conflict'
               OR t.status IN ('unpushed', 'prepared')
               OR n.id IN (SELECT current_node_id FROM kv_keys WHERE active = 1)

            UNION

            SELECT parent.id,
                   CASE WHEN parent_tx.status = 'accepted' THEN 0 ELSE 1 END
            FROM required child
            JOIN kv_nodes node ON node.id = child.id
            JOIN kv_nodes parent ON parent.id = node.parent_node_id
            LEFT JOIN kv_transactions parent_tx ON parent_tx.id = parent.transaction_id
            WHERE child.walk_parent = 1
        )
        SELECT DISTINCT id FROM required
    `); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: calculate retained nodes: %w", err)
	}

	// Retained base nodes become roots when their older parent is pruned. Parent
	// links among retained conflict and unpushed ranges remain unchanged.
	if _, err = tx.ExecContext(ctx, `
        UPDATE kv_nodes SET parent_node_id = NULL
        WHERE id IN (SELECT id FROM kv_keep_nodes)
          AND parent_node_id NOT IN (SELECT id FROM kv_keep_nodes)
    `); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: detach retained roots: %w", err)
	}
	// Unretained nodes may reference one another; detach them so a bulk delete is
	// independent of SQLite's row deletion order.
	if _, err = tx.ExecContext(ctx, `
        UPDATE kv_nodes SET parent_node_id = NULL
        WHERE id NOT IN (SELECT id FROM kv_keep_nodes)
    `); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: detach pruned nodes: %w", err)
	}

	removed, err := tx.ExecContext(ctx, "DELETE FROM kv_nodes WHERE id NOT IN (SELECT id FROM kv_keep_nodes)")
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune nodes: %w", err)
	}
	result.Nodes, _ = removed.RowsAffected()

	var preparedEvent, latestPushedEvent sql.NullInt64
	if err = tx.QueryRowContext(ctx, `
        SELECT prepare_event_id FROM kv_pushes WHERE status = 'prepared' ORDER BY id DESC LIMIT 1
    `).Scan(&preparedEvent); err != nil && err != sql.ErrNoRows {
		return CompactResult{}, fmt.Errorf("clastkv: find prepare marker: %w", err)
	}
	if err = tx.QueryRowContext(ctx, `
        SELECT pushed_event_id FROM kv_pushes WHERE status = 'pushed' ORDER BY id DESC LIMIT 1
    `).Scan(&latestPushedEvent); err != nil && err != sql.ErrNoRows {
		return CompactResult{}, fmt.Errorf("clastkv: find pushed marker: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `
        DELETE FROM kv_events
        WHERE node_id IS NULL
          AND id != COALESCE(?, -1)
          AND id != COALESCE(?, -1)
    `, preparedEvent, latestPushedEvent); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune push markers: %w", err)
	}

	// Only the latest pushed result and unresolved prepare result need their item
	// lists. Older pushes referenced by conflict nodes retain just their identity.
	if _, err = tx.ExecContext(ctx, `
        DELETE FROM kv_push_items
        WHERE push_id NOT IN (SELECT id FROM kv_pushes WHERE status = 'prepared')
          AND push_id != COALESCE((SELECT id FROM kv_pushes WHERE status = 'pushed' ORDER BY id DESC LIMIT 1), -1)
    `); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune push results: %w", err)
	}

	removed, err = tx.ExecContext(ctx, `
        DELETE FROM kv_pushes
        WHERE status = 'pushed'
          AND id != COALESCE((SELECT id FROM kv_pushes WHERE status = 'pushed' ORDER BY id DESC LIMIT 1), -1)
          AND NOT EXISTS (SELECT 1 FROM kv_nodes WHERE kv_nodes.push_id = kv_pushes.id)
    `)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune pushes: %w", err)
	}
	result.Pushes, _ = removed.RowsAffected()

	removed, err = tx.ExecContext(ctx, `
        DELETE FROM kv_transactions
        WHERE status NOT IN ('unpushed', 'prepared')
          AND NOT EXISTS (SELECT 1 FROM kv_nodes WHERE kv_nodes.transaction_id = kv_transactions.id)
          AND NOT EXISTS (SELECT 1 FROM kv_push_items WHERE kv_push_items.transaction_id = kv_transactions.id)
    `)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune transactions: %w", err)
	}
	result.Transactions, _ = removed.RowsAffected()

	removed, err = tx.ExecContext(ctx, `
        DELETE FROM kv_keys
        WHERE active = 0 AND NOT EXISTS (SELECT 1 FROM kv_nodes WHERE kv_nodes.key_id = kv_keys.id)
    `)
	if err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: prune keys: %w", err)
	}
	result.Keys, _ = removed.RowsAffected()
	if _, err = tx.ExecContext(ctx, "DROP TABLE kv_keep_nodes"); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: drop compaction set: %w", err)
	}
	if err = tx.Commit(); err != nil {
		return CompactResult{}, fmt.Errorf("clastkv: commit compaction: %w", err)
	}
	return result, nil
}
