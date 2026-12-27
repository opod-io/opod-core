package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/store"
)

// A gateway must keep serving when the leader is unreachable — that is the
// point of splitting the front from the brain — but it must not ADOPT a worker
// it learned from a list it can no longer refresh. That worker may have been
// drained, moved or destroyed since, and a door that adds one sends requests
// somewhere the brain has stopped accounting for.
func TestAStaleRegistryKeepsWorkersAndAddsNone(t *testing.T) {
	ctx := context.Background()
	var body atomic.Value
	var fail atomic.Bool
	body.Store(`[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","state":"ready","heartbeat_age_seconds":1}]`)
	var shards atomic.Value
	shards.Store(`[]`)
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "leader down", http.StatusServiceUnavailable)
			return
		}
		if r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// Path-aware, because the mirror reads two surfaces: the registry and
		// the gangs. A handler that answered the registry to every path let
		// the node list decode as a shard list — every field zero but the id —
		// and the door invented gang parts nobody had.
		if r.URL.Path == "/admin/v1/shards" {
			fmt.Fprint(w, shards.Load().(string))
			return
		}
		fmt.Fprint(w, body.Load().(string))
	}))
	defer leader.Close()

	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := NewMirror(leader.URL, "tok", st)
	clock := time.Now()
	m.now = func() time.Time { return clock }

	// First sync: a door with no list must be allowed to populate. "Stale" is
	// about a list that went cold, not about not having one yet.
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	nodes, _ := st.Nodes().List(ctx)
	if len(nodes) != 1 || nodes[0].ID != "n_a" {
		t.Fatalf("the first sync populates: %+v", nodes)
	}
	if fresh, _, _ := m.Fresh(); !fresh {
		t.Error("a list just fetched is fresh")
	}

	// The leader now reports a second worker, and the door is still fresh:
	// adopt it.
	body.Store(`[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","state":"ready","heartbeat_age_seconds":1},
	             {"ID":"n_b","Hostname":"b","Address":"10.0.0.2:8081","state":"ready","heartbeat_age_seconds":1}]`)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if nodes, _ = st.Nodes().List(ctx); len(nodes) != 2 {
		t.Fatalf("a fresh door adopts a new worker: %+v", nodes)
	}

	// The leader goes away. The list goes stale.
	fail.Store(true)
	clock = clock.Add(RegistryTTL + time.Second)
	if err := m.Sync(ctx); err == nil {
		t.Error("a failed sync must report the failure")
	}
	if fresh, age, lastErr := m.Fresh(); fresh || age < RegistryTTL || lastErr == "" {
		t.Errorf("the door must know its list is stale and why: fresh=%v age=%v err=%q", fresh, age, lastErr)
	}
	// …and it still has both workers: serving beats refusing.
	if nodes, _ = st.Nodes().List(ctx); len(nodes) != 2 {
		t.Errorf("a stale door keeps the workers it knows: %+v", nodes)
	}

	// The leader answers again but the door is stale at the moment of the read
	// (its last success is older than the TTL), and the answer names a THIRD
	// worker. It must not be adopted on this pass.
	fail.Store(false)
	body.Store(`[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","state":"ready","heartbeat_age_seconds":1},
	             {"ID":"n_b","Hostname":"b","Address":"10.0.0.2:8081","state":"ready","heartbeat_age_seconds":1},
	             {"ID":"n_c","Hostname":"c","Address":"10.0.0.3:8081","state":"ready","heartbeat_age_seconds":1}]`)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	nodes, _ = st.Nodes().List(ctx)
	for _, n := range nodes {
		if n.ID == "n_c" {
			t.Error("a worker learned from a stale list must not be adopted on the pass that was stale")
		}
	}
	// The pass succeeded, so the door is fresh again and the NEXT pass adopts it.
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if nodes, _ = st.Nodes().List(ctx); len(nodes) != 3 {
		t.Errorf("once fresh again, the third worker is adopted: %+v", nodes)
	}
}

// The leader's DERIVED state is what a door must obey: a node the brain calls
// lost or engine-silent is out of rotation, whatever its stored row says. Both
// keys are on the wire and only one can be decoded, so this pins which.
func TestTheMirrorTakesTheLeadersDerivedState(t *testing.T) {
	ctx := context.Background()
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin/v1/shards" {
			fmt.Fprint(w, `[]`)
			return
		}
		// Stored "ready", derived "engine-silent": the brain has taken it out.
		fmt.Fprint(w, `[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","State":"ready","state":"engine-silent","heartbeat_age_seconds":2}]`)
	}))
	defer leader.Close()
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := NewMirror(leader.URL, "tok", st)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	nodes, _ := st.Nodes().List(ctx)
	if len(nodes) != 1 || nodes[0].State != "engine-silent" {
		t.Fatalf("the derived state is what routing obeys: %+v", nodes)
	}
}

// The worker's registered capabilities reach the door: the router reads its
// engine (whether to send cache_salt), role, revision and KV tier from them.
// Without them a door sent vLLM no salt — callers shared a prefix cache that
// cacheIsolation keeps apart — and its block chain never matched the index
// (PLAN T28.17).
func TestTheMirrorCarriesTheWorkersCapabilities(t *testing.T) {
	ctx := context.Background()
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin/v1/shards" {
			fmt.Fprint(w, `[]`)
			return
		}
		fmt.Fprint(w, `[{"ID":"n_a","Address":"10.0.0.1:8081","state":"ready","HardwareJSON":"{\"Engine\":\"vllm\",\"KVTier\":\"peer\"}"}]`)
	}))
	defer leader.Close()
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := NewMirror(leader.URL, "tok", st).Sync(ctx); err != nil {
		t.Fatal(err)
	}
	n, _ := st.Nodes().Get(ctx, "n_a")
	if n == nil || n.HardwareJSON != `{"Engine":"vllm","KVTier":"peer"}` {
		t.Fatalf("the door must hold the worker's capabilities as the leader stored them: %+v", n)
	}
}

// A door routes BY placement and, for a sharded endpoint, by shard row: the
// machines alone are a list it cannot send one request to. Both follow the
// leader exactly — what it stops listing leaves the door's view, because a
// door still holding a placement the worker dropped fails every request it
// sends there, and a coordinator address that moved is worse than none.
func TestTheMirrorCarriesPlacementsAndGangs(t *testing.T) {
	ctx := context.Background()
	var nodes, shards atomic.Value
	nodes.Store(`[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","state":"ready","heartbeat_age_seconds":1,
	               "WorkerToken":"sk-orc-worker-a",
	               "placements":[{"NodeID":"n_a","ModelID":"qwen","Status":"ready"},{"NodeID":"n_a","ModelID":"llama","Status":"ready"}]}]`)
	shards.Store(`[{"ID":"sh_1","ModelID":"big","GangID":"g1","Role":"coordinator","NodeID":"n_a","Address":"10.0.0.1:9000","Status":"ready"},
	               {"ID":"sh_2","ModelID":"big","GangID":"g1","Role":"rpc","NodeID":"n_a","Address":"10.0.0.1:9001","Status":"ready"}]`)
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin/v1/shards" {
			fmt.Fprint(w, shards.Load().(string))
			return
		}
		fmt.Fprint(w, nodes.Load().(string))
	}))
	defer leader.Close()
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := NewMirror(leader.URL, "tok", st)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	ps, _ := st.Placements().GetByNode(ctx, "n_a")
	if len(ps) != 2 {
		t.Fatalf("both resident models mirrored: %+v", ps)
	}
	// The credential the worker minted at join: the leader keeps it on the row
	// so it can call that worker back, and a door dispatches to the same
	// workers. Without it the worker answered 401 and the door turned every
	// dispatched request into a 502 — the first request a door ever dispatched,
	// on the cell.
	if n, _ := st.Nodes().Get(ctx, "n_a"); n == nil || n.WorkerToken != "sk-orc-worker-a" {
		t.Fatalf("the worker's own token is mirrored, or a door cannot dial it: %+v", n)
	}
	if got, _ := st.Placements().GetByModel(ctx, "qwen"); len(got) != 1 {
		t.Fatalf("a door must be able to find a holder by model: %+v", got)
	}
	shs, _ := st.Shards().List(ctx)
	if len(shs) != 2 {
		t.Fatalf("a gang's parts mirrored: %+v", shs)
	}
	coord, err := st.Shards().Get(ctx, "sh_1")
	if err != nil || coord == nil || coord.Address != "10.0.0.1:9000" || coord.Gang() != "g1" {
		t.Fatalf("the coordinator's address and gang are what the door streams to: %+v (%v)", coord, err)
	}

	// The worker unloads one model and the gang loses a part. Both must leave.
	nodes.Store(`[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","state":"ready","heartbeat_age_seconds":1,
	               "placements":[{"NodeID":"n_a","ModelID":"qwen","Status":"ready"}]}]`)
	shards.Store(`[{"ID":"sh_1","ModelID":"big","GangID":"g1","Role":"coordinator","NodeID":"n_a","Address":"10.0.0.1:9100","Status":"ready"}]`)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.Placements().GetByModel(ctx, "llama"); len(got) != 0 {
		t.Errorf("a model the leader no longer lists on the worker must leave the door's view: %+v", got)
	}
	if shs, _ = st.Shards().List(ctx); len(shs) != 1 {
		t.Errorf("a part the leader dropped must leave: %+v", shs)
	}
	coord, _ = st.Shards().Get(ctx, "sh_1")
	if coord == nil || coord.Address != "10.0.0.1:9100" {
		t.Errorf("a coordinator that moved is followed, not kept: %+v", coord)
	}
}

// T25.10 · a worker the leader stops listing leaves the door on the next fresh
// sync — its row, its placements, and (OnForget) what the door holds in memory
// — and a STALE list removes nothing, as it adds nothing.
func TestAWorkerTheLeaderNoLongerListsLeavesTheDoor(t *testing.T) {
	ctx := context.Background()
	var body atomic.Value
	var fail atomic.Bool
	two := `[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","state":"ready","heartbeat_age_seconds":1,"placements":[{"NodeID":"n_a","ModelID":"m","Status":"ready"}]},
	         {"ID":"n_b","Hostname":"b","Address":"10.0.0.2:8081","state":"ready","heartbeat_age_seconds":1,"placements":[{"NodeID":"n_b","ModelID":"m","Status":"ready"}]}]`
	one := `[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","state":"ready","heartbeat_age_seconds":1,"placements":[{"NodeID":"n_a","ModelID":"m","Status":"ready"}]}]`
	body.Store(two)
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "leader down", http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/admin/v1/shards" {
			fmt.Fprint(w, `[]`)
			return
		}
		fmt.Fprint(w, body.Load().(string))
	}))
	defer leader.Close()
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := NewMirror(leader.URL, "tok", st)
	clock := time.Now()
	m.now = func() time.Time { return clock }
	var forgot []string
	m.OnForget = func(id string) { forgot = append(forgot, id) }
	ids := func() []string {
		nodes, _ := st.Nodes().List(ctx)
		out := []string{}
		for _, n := range nodes {
			out = append(out, n.ID)
		}
		return out
	}
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := ids(); len(got) != 2 {
		t.Fatalf("the first sync populates both: %v", got)
	}
	if ps, _ := st.Placements().GetByNode(ctx, "n_b"); len(ps) != 1 {
		t.Fatalf("the fixture did not mirror n_b's placement (%+v); the test would prove nothing", ps)
	}

	// The list goes stale, and the answer that ends it no longer names n_b:
	// a stale pass removes nothing.
	fail.Store(true)
	clock = clock.Add(RegistryTTL + time.Second)
	_ = m.Sync(ctx)
	fail.Store(false)
	body.Store(one)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := ids(); len(got) != 2 || len(forgot) != 0 {
		t.Fatalf("a stale pass dropped a worker: %v, forgot %v", got, forgot)
	}

	// The door is fresh again: the next pass drops n_b everywhere.
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := ids(); len(got) != 1 || got[0] != "n_a" {
		t.Fatalf("a fresh list that no longer names n_b: %v", got)
	}
	if ps, _ := st.Placements().GetByNode(ctx, "n_b"); len(ps) != 0 {
		t.Errorf("n_b's placements stayed: %+v", ps)
	}
	if len(forgot) != 1 || forgot[0] != "n_b" {
		t.Errorf("OnForget heard %v, want [n_b]", forgot)
	}
	if m.known["n_b"] {
		t.Error("the door still counts n_b as known")
	}
}

// A restarted managed leader knows no workers until they heartbeat again, and
// says so (X-Opod-Registry: rebuilding). A door must keep routing on what it
// knew: a list from a rebuilding leader adds and updates, and removes neither
// a worker nor a model a worker holds. Reading it as the whole truth dropped
// every worker after each leader restart (T32.48: 16 of 60 requests 503).
func TestARebuildingLeadersListRemovesNothing(t *testing.T) {
	ctx := context.Background()
	var body atomic.Value
	var rebuilding atomic.Bool
	two := `[{"ID":"n_a","Hostname":"a","Address":"10.0.0.1:8081","state":"ready","heartbeat_age_seconds":1,"placements":[{"NodeID":"n_a","ModelID":"m","Status":"ready"}]},
	         {"ID":"n_b","Hostname":"b","Address":"10.0.0.2:8081","state":"ready","heartbeat_age_seconds":1,"placements":[{"NodeID":"n_b","ModelID":"m","Status":"ready"}]}]`
	shards := `[{"ID":"s1","ModelID":"g","GangID":"g1","NodeID":"n_a","Role":"coordinator","Address":"10.0.0.1:9000","Status":"ready"}]`
	body.Store(two)
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rebuilding.Load() {
			w.Header().Set(RegistryHeader, RegistryRebuilding)
		}
		if r.URL.Path == "/admin/v1/shards" {
			if rebuilding.Load() {
				fmt.Fprint(w, `[]`)
				return
			}
			fmt.Fprint(w, shards)
			return
		}
		fmt.Fprint(w, body.Load().(string))
	}))
	defer leader.Close()
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := NewMirror(leader.URL, "tok", st)
	var forgot []string
	m.OnForget = func(id string) { forgot = append(forgot, id) }
	count := func() (nodes, placements, shardRows int) {
		ns, _ := st.Nodes().List(ctx)
		for _, n := range ns {
			ps, _ := st.Placements().GetByNode(ctx, n.ID)
			placements += len(ps)
		}
		sh, _ := st.Shards().List(ctx)
		return len(ns), placements, len(sh)
	}
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if n, p, s := count(); n != 2 || p != 2 || s != 1 {
		t.Fatalf("the fixture did not mirror 2 workers, 2 placements and 1 gang part (%d, %d, %d); the test would prove nothing", n, p, s)
	}

	// The leader restarts: rebuilding, it lists nobody, then n_a without its model yet.
	rebuilding.Store(true)
	body.Store(`[]`)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if n, p, s := count(); n != 2 || p != 2 || s != 1 || len(forgot) != 0 {
		t.Fatalf("an empty list from a rebuilding leader removed something: %d workers, %d placements, %d gang parts, forgot %v", n, p, s, forgot)
	}
	body.Store(`[{"ID":"n_a","Hostname":"a","Address":"10.0.0.9:8081","state":"ready","heartbeat_age_seconds":0}]`)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if ps, _ := st.Placements().GetByNode(ctx, "n_a"); len(ps) != 1 || ps[0].ModelID != "m" {
		t.Fatalf("a re-registered worker listed before its first heartbeat lost the model it holds: %+v", ps)
	}
	if nodes, _ := st.Nodes().List(ctx); func() string {
		for _, n := range nodes {
			if n.ID == "n_a" {
				return n.Address
			}
		}
		return ""
	}() != "10.0.0.9:8081" {
		t.Fatal("a rebuilding list must still UPDATE what it names (n_a's new address)")
	}

	// Rebuilt: the list is whole again and n_b is really gone.
	rebuilding.Store(false)
	body.Store(`[{"ID":"n_a","Hostname":"a","Address":"10.0.0.9:8081","state":"ready","heartbeat_age_seconds":1,"placements":[{"NodeID":"n_a","ModelID":"m","Status":"ready"}]}]`)
	if err := m.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _, _ := count(); n != 1 || len(forgot) != 1 || forgot[0] != "n_b" {
		t.Fatalf("once rebuilt, a worker the leader no longer lists must leave: %d workers, forgot %v", n, forgot)
	}
}

// T28.16: Kick refreshes the list now, not at the next tick; kicks within a
// second merge into one refresh.
func TestAKickRefreshesTheMirrorAtOnce(t *testing.T) {
	var syncs atomic.Int64
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin/v1/shards" {
			fmt.Fprint(w, `[]`)
			return
		}
		syncs.Add(1)
		fmt.Fprint(w, `[]`)
	}))
	defer leader.Close()
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := NewMirror(leader.URL, "tok", st)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go m.Run(ctx, time.Hour)
	wait := func(n int64) {
		for i := 0; i < 100 && syncs.Load() < n; i++ {
			time.Sleep(20 * time.Millisecond)
		}
	}
	wait(1) // Run's first refresh
	time.Sleep(kickEvery + 50*time.Millisecond)
	m.Kick()
	wait(2)
	if syncs.Load() != 2 {
		t.Fatalf("a kick did not refresh: %d syncs", syncs.Load())
	}
	m.Kick()
	m.Kick()
	time.Sleep(300 * time.Millisecond)
	if syncs.Load() != 2 {
		t.Fatalf("kicks within a second must merge: %d syncs", syncs.Load())
	}
}

// A door goes on routing while it copies the leader's list, so no read may see
// a gang with a part missing: without its head a healthy gang takes nothing,
// and the request picked in that moment fails.
func TestAGangIsWholeWhileTheDoorRefreshes(t *testing.T) {
	ctx := context.Background()
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/v1/shards" {
			fmt.Fprint(w, `[{"ID":"n_a","Address":"10.0.0.1:8081","state":"ready"}]`)
			return
		}
		fmt.Fprint(w, `[{"ID":"sh_1","ModelID":"big","GangID":"g0","Role":"coordinator","NodeID":"n_a","Address":"10.0.0.1:9000","Status":"ready"},
			{"ID":"sh_2","ModelID":"big","GangID":"g0","Role":"rpc","NodeID":"n_a","Address":"10.0.0.1:9001","Status":"ready"}]`)
	}))
	defer leader.Close()
	for _, dsn := range []string{":memory:", filepath.Join(t.TempDir(), "state.db")} {
		st, err := store.OpenSQLite(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		m := NewMirror(leader.URL, "tok", st)
		if err := m.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			var err error
			for i := 0; i < 200 && err == nil; i++ {
				err = m.Sync(ctx)
			}
			done <- err
		}()
		for reads, broken := 0, 0; ; reads++ {
			parts, err := st.Shards().GetByModel(ctx, "big")
			if err != nil {
				t.Fatal(err)
			}
			if len(parts) != 2 {
				broken++
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				if broken > 0 {
					t.Errorf("%s: %d of %d reads found the gang with a part missing", dsn, broken, reads+1)
				}
			default:
				continue
			}
			break
		}
	}
}
