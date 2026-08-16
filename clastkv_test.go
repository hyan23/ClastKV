package clastkv

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

const testClientID = "client-a"

func openTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "clastkv.db"), testClientID)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})
	return db
}

func TestClientIDAndGeneratedIDs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.db")
	db, err := Open(path, "tokyo-client")
	if err != nil {
		t.Fatal(err)
	}
	entry, err := db.Create(context.Background(), "key", "value")
	if err != nil {
		t.Fatal(err)
	}
	if entry.KeyID.ClientID != "tokyo-client" || entry.NodeID.ClientID != "tokyo-client" || entry.TransactionID == nil || entry.TransactionID.ClientID != "tokyo-client" {
		t.Fatalf("generated IDs do not contain client id: %+v", entry)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(path, "different-client"); !errors.Is(err, ErrClientIDMismatch) {
		t.Fatalf("Open() error = %v, want ErrClientIDMismatch", err)
	}
	db, err = Open(path, "tokyo-client")
	if err != nil {
		t.Fatalf("reopen error = %v", err)
	}
	defer db.Close()
	got, err := db.Get(context.Background(), "key")
	if err != nil || got.KeyID != entry.KeyID {
		t.Fatalf("reopened Get() = %+v, %v", got, err)
	}
}

func TestLocalOrderedTransactionAndRollback(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	created, err := db.Create(ctx, "counter", "0")
	if err != nil {
		t.Fatal(err)
	}

	commit, err := db.Write(ctx,
		Operation{Type: OperationSet, KeyID: created.KeyID, ExpectedVersion: 0, Value: "1"},
		Operation{Type: OperationSet, KeyID: created.KeyID, ExpectedVersion: 1, Value: "2"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(commit.Entries) != 2 || commit.Entries[0].Version != 1 || commit.Entries[1].Version != 2 {
		t.Fatalf("ordered commit = %+v", commit)
	}
	for _, entry := range commit.Entries {
		if entry.TransactionID == nil || *entry.TransactionID != commit.TransactionID {
			t.Fatalf("entry transaction ID = %+v, want %s", entry.TransactionID, commit.TransactionID)
		}
	}

	_, err = db.Write(ctx,
		Operation{Type: OperationCreate, Name: "rollback", Value: "temporary"},
		Operation{Type: OperationSet, KeyID: created.KeyID, ExpectedVersion: 99, Value: "bad"},
	)
	if !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("Write() error = %v, want ErrVersionConflict", err)
	}
	if _, err := db.Get(ctx, "rollback"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("rolled back key error = %v", err)
	}
}

func TestPushAcceptsWholeTransactions(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	commit, err := db.Write(ctx,
		Operation{Type: OperationCreate, Name: "a", Value: "one"},
		Operation{Type: OperationCreate, Name: "b", Value: "two"},
	)
	if err != nil {
		t.Fatal(err)
	}
	server := NewMockServer()
	var request PushRequest
	server.SetOnPush(func(got PushRequest) { request = got })
	result, err := db.Push(ctx, server)
	if err != nil {
		t.Fatal(err)
	}
	if len(request.Transactions) != 1 || len(request.Transactions[0].Entries) != 2 {
		t.Fatalf("push split a transaction: %+v", request)
	}
	if request.Transactions[0].ID != commit.TransactionID {
		t.Fatalf("pushed transaction = %s, want %s", request.Transactions[0].ID, commit.TransactionID)
	}
	if len(result.Results) != 1 || result.Results[0].Decision != DecisionAccept {
		t.Fatalf("Push() = %+v", result)
	}

	var status string
	if err := db.sql.QueryRow("SELECT status FROM kv_transactions WHERE id = ?", commit.TransactionID.Sequence).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "accepted" {
		t.Fatalf("transaction status = %q, want accepted", status)
	}
}

func TestWriteAfterPrepareWaitsForNextPush(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	first, err := db.Create(ctx, "first", "one")
	if err != nil {
		t.Fatal(err)
	}
	server := NewMockServer()
	var later Entry
	var hookErr error
	server.SetOnPush(func(request PushRequest) {
		if len(request.Transactions) != 1 || request.Transactions[0].ID != *first.TransactionID {
			hookErr = errors.New("first push had the wrong transaction boundary")
			return
		}
		later, hookErr = db.Create(ctx, "later", "two")
	})
	if _, err := db.Push(ctx, server); err != nil {
		t.Fatal(err)
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}

	nextServer := NewMockServer()
	var nextRequest PushRequest
	nextServer.SetOnPush(func(request PushRequest) { nextRequest = request })
	if _, err := db.Push(ctx, nextServer); err != nil {
		t.Fatal(err)
	}
	if len(nextRequest.Transactions) != 1 || nextRequest.Transactions[0].ID != *later.TransactionID {
		t.Fatalf("next push = %+v, want only transaction %s", nextRequest, *later.TransactionID)
	}
}

func TestConflictRestoresAcceptedNodeAndAllowsBranch(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	base, err := db.Create(ctx, "branch", "v0")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Push(ctx, NewMockServer()); err != nil {
		t.Fatal(err)
	}

	v1, err := db.Set(ctx, base.KeyID, 0, "rejected-v1")
	if err != nil {
		t.Fatal(err)
	}
	v2, err := db.Set(ctx, base.KeyID, 1, "rejected-v2")
	if err != nil {
		t.Fatal(err)
	}
	server := NewMockServer()
	if err := server.SetDecision(*v1.TransactionID, DecisionConflict); err != nil {
		t.Fatal(err)
	}
	if err := server.SetDecision(*v2.TransactionID, DecisionConflict); err != nil {
		t.Fatal(err)
	}
	result, err := db.Push(ctx, server)
	if err != nil {
		t.Fatal(err)
	}
	if result.ConflictNodeCount != 1 {
		t.Fatalf("conflict nodes = %d, want 1", result.ConflictNodeCount)
	}
	visible, err := db.Get(ctx, "branch")
	if err != nil {
		t.Fatal(err)
	}
	if visible.NodeID != base.NodeID || visible.Value != "v0" {
		t.Fatalf("visible after conflict = %+v, want base %+v", visible, base)
	}

	newBranch, err := db.Set(ctx, base.KeyID, 0, "new-v1")
	if err != nil {
		t.Fatalf("Set() from accepted base error = %v", err)
	}
	if newBranch.Version != 1 || newBranch.ParentNodeID == nil || *newBranch.ParentNodeID != base.NodeID {
		t.Fatalf("new branch = %+v", newBranch)
	}
	history, err := db.History(ctx, base.KeyID)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 5 || history[3].Type != NodeConflict {
		t.Fatalf("branched history = %+v", history)
	}
	conflict := history[3]
	if conflict.ConflictFrom == nil || *conflict.ConflictFrom != v1.NodeID || conflict.ConflictTo == nil || *conflict.ConflictTo != v2.NodeID || *conflict.ConflictFromVer != 1 || *conflict.ConflictToVer != 2 {
		t.Fatalf("conflict range = %+v", conflict)
	}
}

func TestWriteDuringPushCascadesConflict(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	base, err := db.Create(ctx, "a", "base")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Push(ctx, NewMockServer()); err != nil {
		t.Fatal(err)
	}
	rejected, err := db.Set(ctx, base.KeyID, 0, "sent")
	if err != nil {
		t.Fatal(err)

	}
	server := NewMockServer()
	if err := server.SetDecision(*rejected.TransactionID, DecisionConflict); err != nil {
		t.Fatal(err)
	}
	var concurrent Commit
	var hookErr error
	server.SetOnPush(func(request PushRequest) {
		concurrent, hookErr = db.Write(ctx,
			Operation{Type: OperationSet, KeyID: base.KeyID, ExpectedVersion: 1, Value: "after-prepare"},
			Operation{Type: OperationCreate, Name: "b", Value: "also-cascades"},
		)
	})
	result, err := db.Push(ctx, server)
	if err != nil {
		t.Fatal(err)
	}
	if hookErr != nil {
		t.Fatalf("write during remote request failed: %v", hookErr)
	}
	if len(result.CascadedConflicts) != 1 || result.CascadedConflicts[0] != concurrent.TransactionID {
		t.Fatalf("cascade result = %+v, concurrent transaction = %s", result, concurrent.TransactionID)
	}
	visible, err := db.Get(ctx, "a")
	if err != nil || visible.NodeID != base.NodeID {
		t.Fatalf("a after cascade = %+v, %v", visible, err)
	}
	if _, err := db.Get(ctx, "b"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("fully conflicted b error = %v", err)
	}
}

func TestRejectedDeleteCascadesSameNameRecreation(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	old, err := db.Create(ctx, "same", "old")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Push(ctx, NewMockServer()); err != nil {
		t.Fatal(err)
	}
	deleted, err := db.Delete(ctx, old.KeyID, 0)
	if err != nil {
		t.Fatal(err)
	}
	server := NewMockServer()
	if err := server.SetDecision(*deleted.TransactionID, DecisionConflict); err != nil {
		t.Fatal(err)
	}
	var replacement Entry
	var hookErr error
	server.SetOnPush(func(PushRequest) { replacement, hookErr = db.Create(ctx, "same", "new") })
	result, err := db.Push(ctx, server)
	if err != nil {
		t.Fatal(err)
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	if len(result.CascadedConflicts) != 1 || result.CascadedConflicts[0] != *replacement.TransactionID {
		t.Fatalf("recreation was not cascaded: %+v", result)
	}
	visible, err := db.Get(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	if visible.KeyID != old.KeyID || visible.Value != "old" {
		t.Fatalf("visible same-name key = %+v", visible)
	}
	if _, err := db.GetByID(ctx, replacement.KeyID); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("replacement GetByID() error = %v", err)
	}
}

type loseFirstResponse struct {
	mu     sync.Mutex
	inner  PushService
	lost   bool
	pushID ID
}

func (service *loseFirstResponse) Push(ctx context.Context, request PushRequest) (PushResponse, error) {
	response, err := service.inner.Push(ctx, request)
	if err != nil {
		return PushResponse{}, err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if !service.lost {
		service.lost = true
		service.pushID = request.PushID
		return PushResponse{}, errors.New("simulated lost response")
	}
	if request.PushID != service.pushID {
		return PushResponse{}, errors.New("retry used a different push id")
	}
	return response, nil
}

func TestPushRetryReusesPreparedBatch(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	entry, err := db.Create(ctx, "retry", "value")
	if err != nil {
		t.Fatal(err)
	}
	service := &loseFirstResponse{inner: NewMockServer()}
	if _, err := db.Push(ctx, service); err == nil {
		t.Fatal("first Push() unexpectedly succeeded")
	}
	result, err := db.Push(ctx, service)
	if err != nil {
		t.Fatalf("retry Push() error = %v", err)
	}
	if result.PushID != service.pushID || len(result.Results) != 1 || result.Results[0].TransactionID != *entry.TransactionID {
		t.Fatalf("retry result = %+v", result)
	}
	var prepareCount, pushedCount int
	if err := db.sql.QueryRow("SELECT COUNT(*) FROM kv_events WHERE event_type = 'prepare_push'").Scan(&prepareCount); err != nil {
		t.Fatal(err)
	}
	if err := db.sql.QueryRow("SELECT COUNT(*) FROM kv_events WHERE event_type = 'pushed'").Scan(&pushedCount); err != nil {
		t.Fatal(err)
	}
	if prepareCount != 1 || pushedCount != 1 {
		t.Fatalf("push markers prepare=%d pushed=%d, want 1 each", prepareCount, pushedCount)
	}
}

func TestPreparedPushSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "retry-after-reopen.db")
	ctx := context.Background()
	db, err := Open(path, testClientID)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := db.Create(ctx, "durable-prepare", "value")
	if err != nil {
		t.Fatal(err)
	}
	service := &loseFirstResponse{inner: NewMockServer()}
	if _, err := db.Push(ctx, service); err == nil {
		t.Fatal("first Push() unexpectedly succeeded")
	}
	preparedID := service.pushID
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, testClientID)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	result, err := db.Push(ctx, service)
	if err != nil {
		t.Fatalf("Push() after reopen error = %v", err)
	}
	if result.PushID != preparedID || result.Results[0].TransactionID != *entry.TransactionID {
		t.Fatalf("Push() after reopen = %+v", result)
	}
}

func TestCompactPreservesConflictRangeAndUnpushedBranch(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	v0, err := db.Create(ctx, "compact", "v0")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Push(ctx, NewMockServer()); err != nil {
		t.Fatal(err)
	}
	v1, err := db.Set(ctx, v0.KeyID, 0, "v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Push(ctx, NewMockServer()); err != nil {
		t.Fatal(err)
	}
	rejected, err := db.Set(ctx, v0.KeyID, 1, "rejected")
	if err != nil {
		t.Fatal(err)
	}
	server := NewMockServer()
	if err := server.SetDecision(*rejected.TransactionID, DecisionConflict); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Push(ctx, server); err != nil {
		t.Fatal(err)
	}
	newBranch, err := db.Set(ctx, v0.KeyID, 1, "unpushed")
	if err != nil {
		t.Fatal(err)
	}

	result, err := db.Compact(ctx)
	if err != nil {
		t.Fatalf("Compact() error = %v", err)
	}
	if result.Nodes == 0 {
		t.Fatalf("Compact() removed no old nodes: %+v", result)
	}
	history, err := db.History(ctx, v0.KeyID)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 4 {
		t.Fatalf("history after compact = %+v, want accepted base, rejected node, conflict, unpushed branch", history)
	}
	if history[0].NodeID != v1.NodeID || history[1].NodeID != rejected.NodeID || history[2].Type != NodeConflict || history[3].NodeID != newBranch.NodeID {
		t.Fatalf("retained history = %+v", history)
	}
	if history[0].ParentNodeID != nil {
		t.Fatalf("retained accepted base still points to pruned node: %+v", history[0])
	}
	var pushedMarkers int
	if err := db.sql.QueryRow("SELECT COUNT(*) FROM kv_events WHERE event_type = 'pushed'").Scan(&pushedMarkers); err != nil {
		t.Fatal(err)
	}
	if pushedMarkers != 1 {
		t.Fatalf("pushed markers after compact = %d, want latest one", pushedMarkers)
	}
	rows, err := db.sql.Query("PRAGMA foreign_key_check")
	if err != nil {
		t.Fatal(err)
	}
	if rows.Next() {
		rows.Close()
		t.Fatal("foreign_key_check reported an integrity violation")
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	var integrity string
	if err := db.sql.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil {
		t.Fatal(err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check = %q", integrity)
	}
}
