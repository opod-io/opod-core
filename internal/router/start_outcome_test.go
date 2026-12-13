package router

// What a start says about its worker (PLAN T10.26, T10.29, T10.30):
//   - a stream that closes with no event is no answer, so a sibling is asked;
//   - a caller that leaves before the first event ends the routing, and says
//     nothing about the worker;
//   - an error that is the REQUEST's (an engine 400) is no strike against the
//     worker, where an engine 500 still is;
//   - only an answer that ended whole is a latency sample.

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
)

// scriptedEngine is a worker whose Chat is the given function.
type scriptedEngine struct {
	engines.Engine
	chat  func(ctx context.Context) <-chan engines.StreamEvent
	calls atomic.Int32
}

func (e *scriptedEngine) Name() string     { return "scripted" }
func (e *scriptedEngine) Endpoint() string { return "scripted://w0" }
func (e *scriptedEngine) Chat(ctx context.Context, _ engines.ChatRequest) (<-chan engines.StreamEvent, error) {
	e.calls.Add(1)
	return e.chat(ctx), nil
}

func TestAStreamThatClosesWithNoEventIsServedByASibling(t *testing.T) {
	empty := &scriptedEngine{chat: func(context.Context) <-chan engines.StreamEvent {
		ch := make(chan engines.StreamEvent)
		close(ch)
		return ch
	}}
	healthy := newSSEWorker(t, delta("hello from w1"), "data: [DONE]\n\n")
	r := workersOf(t, empty, healthy)

	stream, err := r.Chat(context.Background(), engines.ChatRequest{Model: "m", Stream: true})
	if err != nil {
		t.Fatalf("the request failed although w1 serves the model: %v", err)
	}
	if text, evErr := drainAnswer(t, stream); evErr != nil || text != "hello from w1" {
		t.Fatalf("an empty stream is no answer: want w1's, got %q (err %v)", text, evErr)
	}
	if empty.calls.Load() != 1 || healthy.calls.Load() != 1 {
		t.Fatalf("want one attempt on each worker, got w0=%d w1=%d", empty.calls.Load(), healthy.calls.Load())
	}
}

func TestACallerThatLeavesBeforeTheFirstEventEndsTheRouting(t *testing.T) {
	silent := &scriptedEngine{chat: func(ctx context.Context) <-chan engines.StreamEvent {
		ch := make(chan engines.StreamEvent)
		go func() { <-ctx.Done(); close(ch) }()
		return ch
	}}
	healthy := newSSEWorker(t, delta("hello from w1"), "data: [DONE]\n\n")
	r := workersOf(t, silent, healthy)
	r.SetPlacementCooldown(1, time.Minute) // one strike would park w0

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	stream, err := r.Chat(ctx, engines.ChatRequest{Model: "m", Stream: true})
	if !errors.Is(err, context.DeadlineExceeded) || stream != nil {
		t.Fatalf("want the caller's own context error and no stream, got %v (stream %v)", err, stream != nil)
	}
	if healthy.calls.Load() != 0 {
		t.Fatalf("a caller that left was routed on to w1 (%d calls)", healthy.calls.Load())
	}
	if !r.CooldownUntil("w0").IsZero() {
		t.Fatal("a caller that left is not a strike against the worker")
	}
}

func TestARequestsOwnErrorIsNoStrikeAgainstTheWorker(t *testing.T) {
	const tooLong = `{"error":{"message":"This model's maximum context length is 2048 tokens","type":"BadRequestError"}}`
	for _, tc := range []struct {
		status int
		parked bool
	}{
		{http.StatusBadRequest, false},         // the request's: a healthy worker stays in rotation
		{http.StatusInternalServerError, true}, // the worker's: the breaker still counts it
	} {
		w := newPlainWorker(t, tc.status, "application/json", tooLong)
		healthy := newSSEWorker(t, delta("hello from w1"), "data: [DONE]\n\n")
		r := workersOf(t, engines.MustNew("vllm", w.srv.URL, ""), healthy)
		r.SetPlacementCooldown(2, time.Minute)
		for i := 0; i < 3; i++ {
			if stream, err := r.Chat(context.Background(), engines.ChatRequest{Model: "m", Stream: true}); err == nil {
				drainAnswer(t, stream)
			}
		}
		if parked := !r.CooldownUntil("w0").IsZero(); parked != tc.parked {
			t.Fatalf("engine %d three times: parked=%v, want %v", tc.status, parked, tc.parked)
		}
	}
}

func TestOnlyAnAnswerThatEndedWholeIsALatencySample(t *testing.T) {
	for _, tc := range []struct {
		name   string
		finish bool
		sample bool
	}{
		{"broken after its first event", false, false},
		{"whole", true, true},
	} {
		w0 := newSSEHead(t, []string{delta("half an answer")}, tc.finish)
		r := workersOf(t, w0.engine(), newSSEWorker(t, "data: [DONE]\n\n"))
		r.SetLatencyConfig(LatencyConfig{})
		stream, err := r.Chat(context.Background(), engines.ChatRequest{Model: "m", Stream: true})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		drainAnswer(t, stream)
		if got := latencySamples(r, "m") > 0; got != tc.sample {
			t.Fatalf("%s: latency sample recorded=%v, want %v", tc.name, got, tc.sample)
		}
	}
}

// latencySamples is how many latency samples the router holds for model (p95
// reads none below five, so it cannot tell one from zero).
func latencySamples(r *Router, model string) int {
	r.latency.mu.RLock()
	defer r.latency.mu.RUnlock()
	if rb := r.latency.samples[model]; rb != nil {
		return len(rb.snapshot())
	}
	return 0
}
