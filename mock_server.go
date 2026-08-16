package clastkv

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
)

// MockServer is an in-memory idempotent PushService. Transactions are accepted
// by default; SetDecision configures conflicts before the first use of a push
// ID. Completed push responses are cached exactly.
type MockServer struct {
	mu        sync.Mutex
	decisions map[ID]Decision
	pushes    map[ID]mockPush
	accepted  []PulledTransaction
	seenTx    map[ID]bool
	onPush    func(PushRequest)
}

type mockPush struct {
	digest   [32]byte
	response PushResponse
}

// NewMockServer constructs an accepting mock server.
func NewMockServer() *MockServer {
	return &MockServer{decisions: make(map[ID]Decision), pushes: make(map[ID]mockPush), seenTx: make(map[ID]bool)}
}

// SetDecision sets a transaction verdict for pushes not processed yet.
func (server *MockServer) SetDecision(transactionID ID, decision Decision) error {
	if decision != DecisionAccept && decision != DecisionConflict {
		return fmt.Errorf("%w: decision %q", ErrInvalidPushResult, decision)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	server.decisions[transactionID] = decision
	return nil
}

// SetOnPush installs a test hook called without the server mutex. It can be
// used to perform local writes while the network request is in progress.
func (server *MockServer) SetOnPush(hook func(PushRequest)) {
	server.mu.Lock()
	defer server.mu.Unlock()
	server.onPush = hook
}

// Push returns one stable result for each unique push ID.
func (server *MockServer) Push(ctx context.Context, request PushRequest) (PushResponse, error) {
	if err := ctx.Err(); err != nil {
		return PushResponse{}, err
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return PushResponse{}, fmt.Errorf("clastkv mock: encode request: %w", err)
	}
	digest := sha256.Sum256(payload)

	server.mu.Lock()
	if previous, ok := server.pushes[request.PushID]; ok {
		server.mu.Unlock()
		if previous.digest != digest {
			return PushResponse{}, fmt.Errorf("%w: %s", ErrPushIDReuse, request.PushID)
		}
		return clonePushResponse(previous.response), nil
	}
	hook := server.onPush
	server.mu.Unlock()

	if hook != nil {
		hook(request)
	}
	if err := ctx.Err(); err != nil {
		return PushResponse{}, err
	}

	server.mu.Lock()
	defer server.mu.Unlock()
	// Another identical concurrent request may have completed while the hook ran.
	if previous, ok := server.pushes[request.PushID]; ok {
		if previous.digest != digest {
			return PushResponse{}, fmt.Errorf("%w: %s", ErrPushIDReuse, request.PushID)
		}
		return clonePushResponse(previous.response), nil
	}
	response := PushResponse{PushID: request.PushID, Results: make([]TransactionResult, 0, len(request.Transactions))}
	for _, transaction := range request.Transactions {
		decision := server.decisions[transaction.ID]
		if decision == "" {
			decision = DecisionAccept
		}
		response.Results = append(response.Results, TransactionResult{TransactionID: transaction.ID, Decision: decision})
		if decision == DecisionAccept && !server.seenTx[transaction.ID] {
			server.seenTx[transaction.ID] = true
			cursor := strconv.Itoa(len(server.accepted) + 1)
			server.accepted = append(server.accepted, PulledTransaction{Cursor: cursor, Transaction: clonePushTransaction(transaction)})
		}
	}
	server.pushes[request.PushID] = mockPush{digest: digest, response: clonePushResponse(response)}
	return response, nil
}

// Pull returns accepted transactions after the requested cursor.
func (server *MockServer) Pull(ctx context.Context, request PullRequest) (PullBatch, error) {
	if err := ctx.Err(); err != nil {
		return PullBatch{}, err
	}
	start := 0
	var err error
	if request.Cursor != "" {
		start, err = strconv.Atoi(request.Cursor)
		if err != nil || start < 0 {
			return PullBatch{}, fmt.Errorf("clastkv mock: invalid cursor %q", request.Cursor)
		}
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if start > len(server.accepted) {
		return PullBatch{}, fmt.Errorf("clastkv mock: cursor %q is ahead", request.Cursor)
	}
	batch := PullBatch{AfterCursor: request.Cursor}
	for _, pulled := range server.accepted[start:] {
		batch.Transactions = append(batch.Transactions, PulledTransaction{
			Cursor: pulled.Cursor, Transaction: clonePushTransaction(pulled.Transaction),
		})
	}
	return batch, nil
}

func clonePushTransaction(transaction PushTransaction) PushTransaction {
	cloned := transaction
	cloned.Entries = append([]Entry(nil), transaction.Entries...)
	return cloned
}

func clonePushResponse(response PushResponse) PushResponse {
	cloned := response
	cloned.Results = append([]TransactionResult(nil), response.Results...)
	return cloned
}
