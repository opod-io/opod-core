package leader

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// A heartbeat that changes nothing leaves the pools' counts alone, and each
// thing a heartbeat can change about what its worker serves does not (T28.23).
func TestOnlyAHeartbeatThatChangesCapacitySignalsIt(t *testing.T) {
	ctx := context.Background()
	srv := slottedLeader(t, 4, PolicyAdmission{})
	req := HeartbeatRequest{ID: "w1", LoadedModels: []string{"m"}, Slots: 4}
	signals := func() bool {
		t.Helper()
		before := srv.admission.gate.gen.Load()
		if err := srv.HeartbeatNode(ctx, req, Caller{Admin: true}); err != nil {
			t.Fatal(err)
		}
		return srv.admission.gate.gen.Load() != before
	}
	kv := func(n int64) *int64 { return &n }
	for _, step := range []struct {
		name string
		set  func()
	}{
		{"more slots", func() { req.Slots = 8 }},
		{"a KV pool", func() { req.Load = &engines.EngineLoad{KVCapacityTokens: kv(4096)} }},
		{"another KV pool", func() { req.Load = &engines.EngineLoad{KVCapacityTokens: kv(8192)} }},
		{"asleep", func() { req.Sleeping = true }},
		{"awake", func() { req.Sleeping = false }},
		{"a second model", func() { req.LoadedModels = []string{"m", "n"} }},
		{"unloaded", func() { req.LoadedModels = []string{} }},
		{"loaded again", func() { req.LoadedModels = []string{"m"} }},
		{"engine stopped", func() { req.Engine = &nodeapi.EngineState{State: nodeapi.EngineStopped} }},
		{"engine serving", func() { req.Engine = &nodeapi.EngineState{State: nodeapi.EngineServing} }},
		{"back after a silence", func() {
			if err := srv.store.Nodes().Heartbeat(ctx, "w1", time.Now().Add(-time.Hour), ""); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		if signals() {
			t.Fatalf("before %q: a heartbeat that changed nothing signalled a change", step.name)
		}
		step.set()
		if !signals() {
			t.Errorf("%s: not signalled, so the pool keeps a count that is wrong", step.name)
		}
	}
}

// Every worker is asked within one interval however large the fleet, on a
// connection that is kept, and a worker that goes leaves nothing behind.
func TestALargeFleetIsPulledOnKeptConnections(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const n = 150 // past the 100 connections Go's default client keeps
	srv := slottedLeader(t, 0, PolicyAdmission{})
	var pulls, dials atomic.Int64
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		pulls.Add(1)
		_, _ = w.Write([]byte(`{"kv_used_pct":7}`))
	})
	for i := range n {
		w := httptest.NewUnstartedServer(h)
		w.Config.ConnState = countNew(&dials)
		w.Start()
		defer w.Close()
		if err := srv.store.Nodes().Upsert(ctx, store.Node{ID: nodeName(i), Hostname: nodeName(i), State: "ready", Address: w.URL, LastHeartbeat: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	_ = srv.store.Nodes().Delete(ctx, "w1")
	srv.StartLoadPuller(ctx)
	eventually(t, "every worker sampled", func() bool { return len(srv.loadSampleAges(time.Now())) == n })
	eventually(t, "five rounds", func() bool { return pulls.Load() >= 5*n })
	if d := dials.Load(); d > n+n/10 {
		t.Errorf("%d connections for %d pulls of %d workers", d, pulls.Load(), n)
	}
	cancel()
	srv.pull.forget(nodeName(0))
	if _, held := srv.loadSampleAges(time.Now())[nodeName(0)]; held {
		t.Error("a forgotten worker's sample is kept")
	}
}

func countNew(n *atomic.Int64) func(net.Conn, http.ConnState) {
	return func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			n.Add(1)
		}
	}
}

func nodeName(i int) string { return fmt.Sprintf("n%03d", i) }
