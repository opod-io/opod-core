package router

import (
	"context"
	"testing"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"
)

// waitingEngine sends one token and then nothing until its caller leaves, when
// it closes with no end — what a driver does.
type waitingEngine struct{ stubEngine }

func (waitingEngine) Chat(ctx context.Context, _ engines.ChatRequest) (<-chan engines.StreamEvent, error) {
	out := make(chan engines.StreamEvent, 1)
	out <- engines.StreamEvent{Delta: "x"}
	go func() { <-ctx.Done(); close(out) }()
	return out, nil
}

// An answer its caller abandoned is not a sample: it looked like a fast one.
func TestACancelledAnswerIsNoLatencySample(t *testing.T) {
	r, _ := drainRouter(t, store.Node{ID: "a", State: store.NodeStateReady})
	r.remotes["a"] = &waitingEngine{}
	ctx, cancel := context.WithCancel(context.Background())
	s, err := r.Chat(ctx, engines.ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	<-s
	cancel()
	for range s { // the relay closes this only after it has recorded, or not
	}
	r.latency.mu.RLock()
	defer r.latency.mu.RUnlock()
	if len(r.latency.samples) != 0 {
		t.Fatal("a cancelled answer was recorded as a latency sample")
	}
}

// An empty 200 — headers, then a clean end — is a start that gave nothing: the
// sibling answers.
func TestAWorkerThatEndsWithNothingCostsNoRequest(t *testing.T) {
	r := twoWorkers(t, newSSEWorker(t), newSSEWorker(t, delta("hello from w1"), "data: [DONE]\n\n"))
	s, err := r.Chat(context.Background(), engines.ChatRequest{Model: "m", Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	if text, evErr := drainAnswer(t, s); evErr != nil || text != "hello from w1" {
		t.Fatalf("got %q, %v", text, evErr)
	}
}
