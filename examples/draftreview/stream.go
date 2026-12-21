package draftreview

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
)

// SuggestionRequest starts one assistant generation for the current fields.
type SuggestionRequest struct {
	Current Fields `json:"current"`
}

// SuggestionEvent carries preview text or a complete candidate. Candidate is
// staged only after the stream reports clean completion.
type SuggestionEvent struct {
	Preview   string  `json:"preview,omitempty"`
	Candidate *Fields `json:"candidate,omitempty"`
}

// SuggestionRPC is the typed contract for one assistant generation.
var SuggestionRPC = rpc.Stream[SuggestionRequest, SuggestionEvent](rpc.NewRegistry(), "draft.suggestion")

// RPCDrafter adapts the typed stream to the reviewer's single-attempt Drafter
// interface. An interrupted transport returns an error and never starts a
// second generation. The caller must explicitly start a new suggestion.
type RPCDrafter struct{}

// Suggest requests one candidate and reports previews as they arrive.
func (RPCDrafter) Suggest(ctx context.Context, current Fields, emit func(string) error) (Fields, error) {
	var candidate Fields
	hasCandidate := false
	callbackErr := make(chan error, 1)
	var mu sync.Mutex
	done := make(chan rpc.StreamResult, 1)
	cancel := SuggestionRPC.SubscribeWith(ctx, SuggestionRequest{Current: current}, func(event SuggestionEvent) {
		if event.Candidate != nil {
			mu.Lock()
			candidate = *event.Candidate
			hasCandidate = true
			mu.Unlock()
			return
		}
		if err := emit(event.Preview); err != nil {
			select {
			case callbackErr <- err:
			default:
			}
			return
		}
	}, nil, rpc.SingleAttempt(), rpc.OnDone(func(result rpc.StreamResult) { done <- result }))
	defer cancel()
	select {
	case result := <-done:
		select {
		case err := <-callbackErr:
			return Fields{}, err
		default:
		}
		mu.Lock()
		defer mu.Unlock()
		if result.Outcome != rpc.StreamCompleted {
			if result.Err != nil {
				return Fields{}, fmt.Errorf("suggestion stream %s: %w", result.Outcome, result.Err)
			}
			return Fields{}, fmt.Errorf("suggestion stream %s", result.Outcome)
		}
		if !hasCandidate {
			return Fields{}, errors.New("suggestion stream completed without a candidate")
		}
		return candidate, nil
	case err := <-callbackErr:
		cancel()
		return Fields{}, err
	case <-ctx.Done():
		cancel()
		return Fields{}, ctx.Err()
	}
}
