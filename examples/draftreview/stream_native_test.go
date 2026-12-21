//go:build !js || !wasm

package draftreview

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/draft"
)

func TestRPCDrafterDoesNotRestartInterruptedGeneration(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if r.URL.Path != "/_fw/rpc/"+SuggestionRPC.Name() {
			t.Errorf("path = %q, want suggestion stream", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "id: 1\ndata: {\"preview\":\"partial\"}\n\n")
		w.(http.Flusher).Flush()
		// Return before the terminal end event to simulate a mid-generation loss.
	}))
	t.Cleanup(server.Close)
	ctx := rpc.WithBaseURL(t.Context(), server.URL)
	e := New(ctx, Fields{Title: "Original", Body: "Body"})
	run, err := StartSuggestion(ctx, e, RPCDrafter{}, func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 4, MaxBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	if got := <-run.Events(); got != "partial" {
		t.Fatalf("preview = %q, want partial", got)
	}
	if err := run.Wait(); err == nil || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("Wait() error = %v, want truncated stream error", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("generation requests = %d, want one", attempts.Load())
	}
	if _, ok := e.Suggestion(); ok {
		t.Fatal("interrupted generation staged a candidate")
	}
}

func TestRPCDrafterStagesOnlyAfterCleanEnd(t *testing.T) {
	candidate := Fields{Title: "Complete", Body: "Reviewed"}
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		preview, _ := json.Marshal(SuggestionEvent{Preview: "working"})
		final, _ := json.Marshal(SuggestionEvent{Candidate: &candidate})
		_, _ = fmt.Fprintf(w, "id: 1\ndata: %s\n\nid: 2\ndata: %s\n\nevent: end\ndata: {}\n\n", preview, final)
		w.(http.Flusher).Flush()
	}))
	t.Cleanup(server.Close)
	ctx := rpc.WithBaseURL(t.Context(), server.URL)
	e := New(ctx, Fields{Title: "Original", Body: "Body"})
	run, err := StartSuggestion(ctx, e, RPCDrafter{}, func(context.Context, Fields) error { return nil }, draft.Limits{MaxChunks: 4, MaxBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	if got := <-run.Events(); got != "working" {
		t.Fatalf("preview = %q, want working", got)
	}
	if err := run.Wait(); err != nil {
		t.Fatalf("Wait() error = %v, want clean completion", err)
	}
	if got, ok := e.Suggestion(); !ok || got.Diff.After != candidate {
		t.Fatalf("staged suggestion = %+v, %t; want %+v", got, ok, candidate)
	}
	if attempts.Load() != 1 {
		t.Fatalf("generation requests = %d, want one", attempts.Load())
	}
}
