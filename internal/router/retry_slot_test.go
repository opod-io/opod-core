package router

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"
)

// slotEngine fails every call and logs it, so a test reads in what order the
// tries and the slot's moves happened.
type slotEngine struct {
	stubEngine
	log *[]string
	err error
}

func (e *slotEngine) Chat(context.Context, engines.ChatRequest) (<-chan engines.StreamEvent, error) {
	*e.log = append(*e.log, "try "+e.name)
	return nil, e.err
}

func (e *slotEngine) Embed(context.Context, engines.EmbedRequest) (engines.EmbedResponse, error) {
	*e.log = append(*e.log, "try "+e.name)
	return engines.EmbedResponse{}, e.err
}

// A request holds its slot only while a try of it may be running (PLAN
// T10.45): it is given back before every wait and taken again before the next
// try, a retry without a wait keeps it, and a request that gets none is sent to
// no worker of the model — not even another one — and hears its last try.
func TestARequestHoldsNoSlotWhileItWaitsToRetry(t *testing.T) {
	refused, gone := errors.New("500 busy"), &engines.UnreachableError{Err: errors.New("dial")}
	cases := map[string]struct {
		err       error
		backoffMS int
		slots     int // how many times take succeeds
		fallbacks []string
		want      []string
	}{
		"a slot for every retry": {refused, 1, 9, nil, []string{"try a", "give", "take", "try a", "give", "take", "try a"}},
		"no wait, slot kept":     {refused, 0, 9, nil, []string{"try a", "try a", "try a"}},
		"no slot comes":          {refused, 1, 0, nil, []string{"try a", "give", "take"}},
		"no slot, worker unreachable": {gone, 1, 0, nil,
			[]string{"try a", "give", "take"}},
		"a fallback model needs no slot of this one": {refused, 1, 0, []string{"m2"},
			[]string{"try a", "give", "take", "try c", "give", "try c", "give", "try c"}},
	}
	for name, c := range cases {
		for _, op := range []string{"chat", "embeddings"} {
			t.Run(name+"/"+op, func(t *testing.T) {
				r, st := drainRouter(t, store.Node{ID: "a", State: store.NodeStateReady}, store.Node{ID: "b", State: store.NodeStateReady})
				bg := context.Background()
				if err := st.Nodes().Upsert(bg, store.Node{ID: "c", Address: "192.0.2.1:8081", State: store.NodeStateReady, LastHeartbeat: time.Now()}); err != nil {
					t.Fatal(err)
				}
				if err := st.Placements().Upsert(bg, store.Placement{NodeID: "c", ModelID: "m2", Status: "ready", LastSeen: time.Now()}); err != nil {
					t.Fatal(err)
				}
				var log []string
				for _, id := range []string{"a", "b", "c"} {
					r.remotes[id] = &slotEngine{stubEngine: stubEngine{name: id}, log: &log, err: c.err}
				}
				r.inflight["b"] = 50 // load order alone picks a first
				left := c.slots
				ctx := WithSlot(WithOverrides(bg, Overrides{NumRetries: 2, RetryBackoffMS: c.backoffMS, Fallbacks: c.fallbacks}),
					func() { log = append(log, "give") },
					func(context.Context) bool { log = append(log, "take"); left--; return left >= 0 })
				var err error
				if op == "chat" {
					_, err = r.Chat(ctx, engines.ChatRequest{Model: "m"})
				} else {
					_, err = r.Embed(ctx, engines.EmbedRequest{Model: "m", Inputs: []string{"x"}})
				}
				if !errors.Is(err, c.err) {
					t.Errorf("the caller must hear its last try, got %v", err)
				}
				if !slices.Equal(log, c.want) {
					t.Errorf("order:\n got %v\nwant %v", log, c.want)
				}
			})
		}
	}
}

// A caller that leaves during the wait asks for no slot.
func TestACallerGoneInTheWaitTakesNoSlot(t *testing.T) {
	r, _ := drainRouter(t, store.Node{ID: "a", State: store.NodeStateReady})
	var log []string
	r.remotes["a"] = &slotEngine{stubEngine: stubEngine{name: "a"}, log: &log, err: errors.New("500 busy")}
	ctx, cancel := context.WithCancel(WithOverrides(context.Background(), Overrides{NumRetries: 1, RetryBackoffMS: 5000}))
	ctx = WithSlot(ctx, func() { log = append(log, "give"); cancel() }, func(context.Context) bool { log = append(log, "take"); return true })
	if _, err := r.Chat(ctx, engines.ChatRequest{Model: "m"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if !slices.Equal(log, []string{"try a", "give"}) {
		t.Fatalf("got %v", log)
	}
}

// A retry leaves a gang that went out of rotation while the request waited, as
// it leaves a worker: a drained part, a lost head and a removed gang all count.
// The model id holds a colon, as Ollama's do.
func TestARetryLeavesAGangThatLeftRotation(t *testing.T) {
	bg := context.Background()
	const model = "llama3.2:1b"
	leave := map[string]func(store.Store) error{
		"a part's node was drained": func(st store.Store) error {
			return st.Nodes().Upsert(bg, store.Node{ID: "n2", Address: "192.0.2.1:8081", State: store.NodeStateDraining, LastHeartbeat: time.Now()})
		},
		"its coordinator is not ready": func(st store.Store) error {
			sh, err := st.Shards().GetByModel(bg, model)
			if err != nil {
				return err
			}
			for _, s := range sh {
				if s.GangID == "g0" && s.Role == "coordinator" {
					_, err = st.Shards().UpdateStatusIf(bg, s, "ready", "starting")
				}
			}
			return err
		},
		"it stayed": func(store.Store) error { return nil },
	}
	for why, how := range leave {
		t.Run(why, func(t *testing.T) {
			r, st := gangRouter(t, model, map[string][2]string{"g0": {"n1", "n2"}, "g1": {"n3", "n4"}},
				store.Node{ID: "n1"}, store.Node{ID: "n2"}, store.Node{ID: "n3"}, store.Node{ID: "n4"})
			g0, g1 := &leavingEngine{stubEngine: stubEngine{name: "g0"}}, &stubEngine{name: "g1"}
			g0.leave = func() {
				if err := how(st); err != nil {
					t.Error(err)
				}
			}
			r.remotes[gangKey(model, "g0")], r.remotes[gangKey(model, "g1")] = g0, g1
			r.inflight[gangKey(model, "g1")] = 50 // load order alone picks g0 first
			ctx := WithOverrides(bg, Overrides{NumRetries: 2, RetryBackoffMS: 1})
			_, err := r.Chat(ctx, engines.ChatRequest{Model: model})
			want0, want1 := 1, 1
			if why == "it stayed" {
				want0, want1 = 3, 0
			}
			if (err == nil) != (want1 == 1) || len(g0.calls) != want0 || len(g1.calls) != want1 {
				t.Fatalf("err %v, g0 asked %d times (want %d), g1 %d (want %d)", err, len(g0.calls), want0, len(g1.calls), want1)
			}
		})
	}
}
