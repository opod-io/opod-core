package router

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"
)

// leavingEngine fails its first call and, before that failure is retried, its
// worker leaves rotation the way leave says.
type leavingEngine struct {
	stubEngine
	leave func()
}

func (e *leavingEngine) fail(model string) error {
	e.calls = append(e.calls, model)
	if len(e.calls) == 1 {
		e.leave()
	}
	return errors.New("500 busy")
}

func (e *leavingEngine) Chat(_ context.Context, req engines.ChatRequest) (<-chan engines.StreamEvent, error) {
	return nil, e.fail(req.Model)
}

func (e *leavingEngine) Embed(_ context.Context, req engines.EmbedRequest) (engines.EmbedResponse, error) {
	return engines.EmbedResponse{}, e.fail(req.Model)
}

// A retry goes to a worker that still serves the model (PLAN T10.39). While the
// request waits, nothing is in flight on the worker that failed it, so a move
// or a drain sees that worker idle and lets the model go.
func TestARetryLeavesAWorkerTheModelLeft(t *testing.T) {
	ctx := WithOverrides(context.Background(), Overrides{NumRetries: 2, RetryBackoffMS: 1})
	call := map[string]func(*Router) error{
		"chat": func(r *Router) error {
			s, err := r.Chat(ctx, engines.ChatRequest{Model: "m"})
			if err != nil {
				return err
			}
			for range s {
			}
			return nil
		},
		"embeddings": func(r *Router) error {
			_, err := r.Embed(ctx, engines.EmbedRequest{Model: "m", Inputs: []string{"x"}})
			return err
		},
	}
	leave := map[string]func(store.Store) error{
		"the model was moved off it": func(st store.Store) error {
			return st.Placements().SetStatus(context.Background(), "a", "m", store.PlacementDraining)
		},
		"the node was drained": func(st store.Store) error {
			return st.Nodes().Upsert(context.Background(), store.Node{ID: "a", Address: "192.0.2.1:8081", State: store.NodeStateDraining, LastHeartbeat: time.Now()})
		},
		"it stayed": func(store.Store) error { return nil },
	}
	for op, do := range call {
		for why, how := range leave {
			t.Run(op+"/"+why, func(t *testing.T) {
				r, st := drainRouter(t, store.Node{ID: "a", State: store.NodeStateReady}, store.Node{ID: "b", State: store.NodeStateReady})
				a, b := &leavingEngine{stubEngine: stubEngine{name: "a"}}, &stubEngine{name: "b"}
				a.leave = func() {
					if err := how(st); err != nil {
						t.Error(err)
					}
				}
				r.remotes["a"], r.remotes["b"] = a, b
				r.inflight["b"] = 50 // load order alone picks a first
				err := do(r)
				wantA, wantB := 1, 1
				if why == "it stayed" { // an engine's own error stays with its worker, as before
					wantA, wantB = 3, 0
				}
				if (err == nil) != (wantB == 1) || len(a.calls) != wantA || len(b.calls) != wantB {
					t.Fatalf("err %v, a asked %d times (want %d), b %d (want %d)", err, len(a.calls), wantA, len(b.calls), wantB)
				}
				if n := r.InflightByModel()["a|m"]; n != 0 {
					t.Fatalf("%d still counted in flight on a", n)
				}
			})
		}
	}
}

// The retry that finds its worker gone is spent on the next worker: the caller
// asked for N more tries of this model, not N for each worker it reaches. A
// new count there gave three tries for one retry, and a second wait.
func TestARetryOnAnotherWorkerIsCounted(t *testing.T) {
	ctx := WithOverrides(context.Background(), Overrides{NumRetries: 2, RetryBackoffMS: 1})
	for op, do := range map[string]func(*Router) error{
		"chat": func(r *Router) error { _, err := r.Chat(ctx, engines.ChatRequest{Model: "m"}); return err },
		"embeddings": func(r *Router) error {
			_, err := r.Embed(ctx, engines.EmbedRequest{Model: "m", Inputs: []string{"x"}})
			return err
		},
	} {
		t.Run(op, func(t *testing.T) {
			r, st := drainRouter(t, store.Node{ID: "a", State: store.NodeStateReady}, store.Node{ID: "b", State: store.NodeStateReady})
			a, b := &leavingEngine{stubEngine: stubEngine{name: "a"}}, &leavingEngine{stubEngine: stubEngine{name: "b"}, leave: func() {}}
			a.leave = func() {
				if err := st.Placements().SetStatus(context.Background(), "a", "m", store.PlacementDraining); err != nil {
					t.Error(err)
				}
			}
			r.remotes["a"], r.remotes["b"] = a, b
			r.inflight["b"] = 50 // load order alone picks a first
			if err := do(r); err == nil || len(a.calls) != 1 || len(b.calls) != 2 {
				t.Fatalf("err %v, a asked %d times (want 1), b %d (want 2)", err, len(a.calls), len(b.calls))
			}
		})
	}
}
