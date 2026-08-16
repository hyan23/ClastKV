package clastkv

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func openTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "clastkv.db"))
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

func TestCreateAndGet(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	commit, err := db.Write(ctx, Operation{Type: OperationCreate, Name: "hello", Value: "world"})
	if err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if commit.TransactionID <= 0 || len(commit.Entries) != 1 {
		t.Fatalf("Write() commit = %+v", commit)
	}

	want := commit.Entries[0]
	if want.KeyID <= 0 || want.NodeID <= 0 || want.Version != 0 || want.Type != NodeModify {
		t.Fatalf("created entry = %+v", want)
	}
	got, err := db.Get(ctx, "hello")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != want {
		t.Fatalf("Get() = %+v, want %+v", got, want)
	}
}

func TestOrderedOperationsOnSameKey(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	created, err := db.Write(ctx, Operation{Type: OperationCreate, Name: "counter", Value: "0"})
	if err != nil {
		t.Fatal(err)
	}
	keyID := created.Entries[0].KeyID

	commit, err := db.Write(ctx,
		Operation{Type: OperationSet, KeyID: keyID, ExpectedVersion: 0, Value: "1"},
		Operation{Type: OperationSet, KeyID: keyID, ExpectedVersion: 1, Value: "2"},
	)
	if err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if len(commit.Entries) != 2 {
		t.Fatalf("entry count = %d, want 2", len(commit.Entries))
	}
	for i, entry := range commit.Entries {
		if entry.Version != int64(i+1) {
			t.Errorf("entry %d version = %d, want %d", i, entry.Version, i+1)
		}
		if entry.TransactionID != commit.TransactionID {
			t.Errorf("entry %d transaction = %d, want %d", i, entry.TransactionID, commit.TransactionID)
		}
	}

	got, err := db.Get(ctx, "counter")
	if err != nil {
		t.Fatal(err)
	}
	if got.Value != "2" || got.Version != 2 {
		t.Fatalf("Get() = %+v", got)
	}
	history, err := db.History(ctx, keyID)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 3 {
		t.Fatalf("history length = %d, want 3", len(history))
	}
}

func TestVersionConflictRollsBackWholeTransaction(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	created, err := db.Write(ctx, Operation{Type: OperationCreate, Name: "source", Value: "v0"})
	if err != nil {
		t.Fatal(err)
	}
	keyID := created.Entries[0].KeyID

	_, err = db.Write(ctx,
		Operation{Type: OperationCreate, Name: "must-rollback", Value: "temporary"},
		Operation{Type: OperationSet, KeyID: keyID, ExpectedVersion: 9, Value: "bad"},
	)
	if !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("Write() error = %v, want ErrVersionConflict", err)
	}
	if _, err := db.Get(ctx, "must-rollback"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("rolled-back key Get() error = %v, want ErrKeyNotFound", err)
	}
	got, err := db.Get(ctx, "source")
	if err != nil {
		t.Fatal(err)
	}
	if got.Version != 0 || got.Value != "v0" {
		t.Fatalf("source after rollback = %+v", got)
	}
}

func TestDeleteAndRecreateNameInOneTransaction(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	created, err := db.Write(ctx, Operation{Type: OperationCreate, Name: "reused", Value: "old"})
	if err != nil {
		t.Fatal(err)
	}
	oldID := created.Entries[0].KeyID

	commit, err := db.Write(ctx,
		Operation{Type: OperationDelete, KeyID: oldID, ExpectedVersion: 0},
		Operation{Type: OperationCreate, Name: "reused", Value: "new"},
	)
	if err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if len(commit.Entries) != 2 || commit.Entries[0].Type != NodeDelete || commit.Entries[1].Type != NodeModify {
		t.Fatalf("Write() commit = %+v", commit)
	}
	newID := commit.Entries[1].KeyID
	if newID == oldID {
		t.Fatalf("recreated key id = old id %d", oldID)
	}
	if _, err := db.Write(ctx, Operation{Type: OperationSet, KeyID: oldID, ExpectedVersion: 1, Value: "revive"}); !errors.Is(err, ErrKeyDeleted) {
		t.Fatalf("append after delete error = %v, want ErrKeyDeleted", err)
	}
	got, err := db.Get(ctx, "reused")
	if err != nil {
		t.Fatal(err)
	}
	if got.KeyID != newID || got.Value != "new" || got.Version != 0 {
		t.Fatalf("recreated Get() = %+v", got)
	}
}

func TestCompactRetainsActiveLeavesAndRemovesDeletedKeys(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	active, err := db.Write(ctx, Operation{Type: OperationCreate, Name: "active", Value: "v0"})
	if err != nil {
		t.Fatal(err)
	}
	activeID := active.Entries[0].KeyID
	if _, err := db.Write(ctx, Operation{Type: OperationSet, KeyID: activeID, ExpectedVersion: 0, Value: "v1"}); err != nil {
		t.Fatal(err)
	}

	deleted, err := db.Write(ctx, Operation{Type: OperationCreate, Name: "deleted", Value: "gone"})
	if err != nil {
		t.Fatal(err)
	}
	deletedID := deleted.Entries[0].KeyID
	if _, err := db.Write(ctx, Operation{Type: OperationDelete, KeyID: deletedID, ExpectedVersion: 0}); err != nil {
		t.Fatal(err)
	}

	result, err := db.Compact(ctx)
	if err != nil {
		t.Fatalf("Compact() error = %v", err)
	}
	if result.LogEntries != 3 || result.Keys != 1 {
		t.Fatalf("Compact() = %+v, want 3 log entries and 1 key removed", result)
	}
	history, err := db.History(ctx, activeID)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 1 || history[0].Version != 1 || history[0].Value != "v1" {
		t.Fatalf("active history after compaction = %+v", history)
	}
	if _, err := db.GetByID(ctx, deletedID); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("deleted GetByID() error = %v, want ErrKeyNotFound", err)
	}

	next, err := db.Write(ctx, Operation{Type: OperationCreate, Name: "next", Value: "value"})
	if err != nil {
		t.Fatal(err)
	}
	if next.Entries[0].KeyID <= deletedID {
		t.Fatalf("new key id = %d, want greater than pruned id %d", next.Entries[0].KeyID, deletedID)
	}
}

func TestEmptyStringValueAndPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "persistent.db")
	ctx := context.Background()
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	created, err := db.Write(ctx, Operation{Type: OperationCreate, Name: "empty", Value: ""})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	got, err := db.Get(ctx, "empty")
	if err != nil {
		t.Fatal(err)
	}
	if got != created.Entries[0] {
		t.Fatalf("reopened Get() = %+v, want %+v", got, created.Entries[0])
	}
}

func TestEmptyStringKeyName(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	created, err := db.Create(ctx, "", "empty-name")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	got, err := db.Get(ctx, "")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got != created {
		t.Fatalf("Get() = %+v, want %+v", got, created)
	}
}

func TestDuplicateActiveNameRollsBack(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	_, err := db.Write(ctx,
		Operation{Type: OperationCreate, Name: "same", Value: "one"},
		Operation{Type: OperationCreate, Name: "same", Value: "two"},
	)
	if !errors.Is(err, ErrKeyNameActive) {
		t.Fatalf("Write() error = %v, want ErrKeyNameActive", err)
	}
	if _, err := db.Get(ctx, "same"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get() error = %v, want ErrKeyNotFound", err)
	}
}
