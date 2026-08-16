package clastkv

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync"
)

// MockServer is an in-memory idempotent PushService. Transactions are accepted
// by default; SetDecision configures conflicts before the first use of a push
// ID. Completed push responses are cached exactly.
type MockServer struct {
	mu        sync.Mutex
	decisions map[ID]Decision
	pushes    map[ID]mockPush
	onPush    func(PushRequest)
}

type mockPush struct {
	digest   [32]byte
	response PushResponse
}

// NewMockServer constructs an accepting mock server.
func NewMockServer() *MockServer {
	return &MockServer{decisions: make(map[ID]Decision), pushes: make(map[ID]mockPush)}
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
	}
	server.pushes[request.PushID] = mockPush{digest: digest, response: clonePushResponse(response)}
	return response, nil
}

func clonePushResponse(response PushResponse) PushResponse {
	cloned := response
	cloned.Results = append([]TransactionResult(nil), response.Results...)
	return cloned
}
