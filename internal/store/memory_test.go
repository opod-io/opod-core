package store

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"
)

// The memory tables and the SQLite ones answer alike: the same random writes go
// to both, and after each one every read is compared. A rule changed in one
// (what an upsert keeps, which marks a heartbeat carries, what counts as the
// same incarnation) fails here until the other has it.
func TestMemoryTablesAnswerAsSQLite(t *testing.T) {
	ctx := context.Background()
	mem, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	file, err := OpenSQLite(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, ok := mem.(*memoryStore); !ok {
		t.Fatalf("an in-memory store is %T, want the memory tables", mem)
	}
	if _, ok := file.(*sqliteStore); !ok {
		t.Fatalf("a store in a file is %T: another process writes that file, so it must stay in SQLite", file)
	}

	seed := uint64(time.Now().UnixNano())
	rnd := rand.New(rand.NewPCG(seed, 0))
	of := func(prefix string, n int) string { return fmt.Sprintf("%s%d", prefix, rnd.IntN(n)) }
	pick := func(s ...string) string { return s[rnd.IntN(len(s))] }
	clock := time.Unix(1_700_000_000, 0)
	at := func() time.Time { // later each time, with a fraction no column keeps
		clock = clock.Add(time.Second)
		return clock.Add(300 * time.Millisecond)
	}
	maybe := func(v time.Time) time.Time {
		if rnd.IntN(2) == 0 {
			return time.Time{}
		}
		return v
	}
	shard := func(id string) Shard {
		return Shard{ID: id, ModelID: of("m", 3), GangID: pick("", "g0", "g1"), Role: pick("rpc", "coordinator"), NodeID: of("n", 5),
			Address: of("a", 3), ProcessID: of("p", 2), Status: pick("starting", "ready"), CreatedAt: at(), LastSeen: at()}
	}
	// Each step is one write; what it returns is compared as well.
	steps := []func() func(Store) any{
		func() func(Store) any {
			k := APIKey{ID: of("k", 6), Hash: of("h", 8), Name: of("name", 3), Scope: pick("admin", "user"), UserID: of("u", 2), CreatedAt: at(), ExpiresAt: maybe(at())}
			return func(s Store) any { return s.APIKeys().Create(ctx, k) != nil }
		},
		func() func(Store) any {
			k := APIKey{ID: of("k", 6), Hash: of("h", 8), Name: of("name", 3), Scope: pick("admin", "user"), ExpiresAt: maybe(at())}
			return func(s Store) any { return s.APIKeys().Update(ctx, k) != nil }
		},
		func() func(Store) any {
			id, exp := of("k", 6), maybe(at())
			return func(s Store) any { return s.APIKeys().UpdateExpiresAt(ctx, id, exp) != nil }
		},
		func() func(Store) any {
			id := of("k", 6)
			return func(s Store) any { return s.APIKeys().Revoke(ctx, id) != nil }
		},
		func() func(Store) any {
			id := of("n", 5)
			n := Node{ID: id, Hostname: "host-" + id, OS: "linux", RAMGB: rnd.IntN(64), Address: of("a", 3), WorkerToken: pick("", "t1", "t2"),
				BoundKeyID: pick("", "k1", "k2"), HardwareJSON: pick("{}", ""), LastHeartbeat: at(), State: pick(NodeStateJoining, NodeStateReady), BootID: pick("", "b1", "b2"), EngineSilentSince: maybe(at())}
			return func(s Store) any { return s.Nodes().Upsert(ctx, n) }
		},
		func() func(Store) any {
			id, boot, now := of("n", 5), pick("", "b1", "b3"), at()
			return func(s Store) any { return s.Nodes().Heartbeat(ctx, id, now, boot) }
		},
		func() func(Store) any {
			id, state := of("n", 5), pick(NodeStateDraining, NodeStateReady)
			return func(s Store) any { ok, err := s.Nodes().SetState(ctx, id, state); return []any{ok, err} }
		},
		func() func(Store) any {
			id, rep, now := of("n", 5), rnd.IntN(2) == 0, at()
			return func(s Store) any { return s.Nodes().NoteEngineReport(ctx, id, rep, now) }
		},
		func() func(Store) any {
			id := of("n", 5)
			return func(s Store) any { return s.Nodes().Delete(ctx, id) }
		},
		func() func(Store) any {
			p := Placement{NodeID: of("n", 5), ModelID: of("m", 3), Status: pick("ready", "loading"), LastSeen: at(), Cold: rnd.IntN(2) == 0}
			return func(s Store) any { return s.Placements().Upsert(ctx, p) }
		},
		func() func(Store) any {
			id := of("n", 5)
			var ps []Placement
			for range rnd.IntN(4) {
				ps = append(ps, Placement{NodeID: id, ModelID: of("m", 3), Status: pick("ready", "sleeping"), LastSeen: at(), Cold: rnd.IntN(2) == 0})
			}
			return func(s Store) any { return s.Placements().ReplaceForNode(ctx, id, ps) }
		},
		func() func(Store) any {
			id, m, status := of("n", 5), of("m", 3), pick("ready", PlacementDraining, PlacementReleased)
			return func(s Store) any { return s.Placements().SetStatus(ctx, id, m, status) != nil }
		},
		func() func(Store) any {
			return func(s Store) any {
				n, err := s.Placements().ResetStatus(ctx, PlacementDraining, "ready")
				return []any{n, err}
			}
		},
		func() func(Store) any {
			id, m := of("n", 5), of("m", 3)
			return func(s Store) any { return s.Placements().Delete(ctx, id, m) }
		},
		func() func(Store) any {
			sh := shard(of("s", 9))
			return func(s Store) any { return s.Shards().Create(ctx, sh) != nil }
		},
		func() func(Store) any {
			var rows []Shard
			for i := range rnd.IntN(6) {
				rows = append(rows, shard(fmt.Sprintf("s%d", i)))
			}
			return func(s Store) any { return s.Shards().ReplaceAll(ctx, rows) }
		},
		func() func(Store) any {
			rows := []Shard{shard("s0"), shard("s0")}
			return func(s Store) any { return s.Shards().UpdateStatus(ctx, rows[0].ID, "failed") }
		},
		func() func(Store) any {
			i, stale, from := rnd.IntN(9), rnd.IntN(3) == 0, pick("starting", "ready")
			return func(s Store) any { // the row as read, or an older incarnation of it
				all, _ := s.Shards().List(ctx)
				if len(all) == 0 {
					return nil
				}
				r := all[i%len(all)]
				if stale {
					r.ProcessID += "-old"
				}
				ok, err := s.Shards().UpdateStatusIf(ctx, r, from, "stopped")
				return []any{ok, err}
			}
		},
		func() func(Store) any {
			i := rnd.IntN(9)
			return func(s Store) any {
				all, _ := s.Shards().List(ctx)
				if len(all) < 2 {
					return nil
				}
				old := all[0]
				old.Address += "-old"
				gone, err := s.Shards().DeleteRows(ctx, []Shard{old, all[1+i%(len(all)-1)]})
				return []any{len(gone), err}
			}
		},
		func() func(Store) any {
			m, g, id, which := of("m", 3), pick("", "g1"), of("s", 9), rnd.IntN(3)
			return func(s Store) any {
				switch which {
				case 0:
					return s.Shards().Delete(ctx, id)
				case 1:
					return s.Shards().DeleteByGang(ctx, m, g)
				}
				return s.Shards().DeleteByModel(ctx, m)
			}
		},
	}
	for i := range 800 {
		k := rnd.IntN(len(steps))
		do := steps[k]()
		if a, b := do(mem), do(file); !reflect.DeepEqual(a, b) {
			t.Fatalf("seed %d, write %d (kind %d): memory answered %v, SQLite %v", seed, i, k, a, b)
		}
		if a, b := everything(t, mem), everything(t, file); !reflect.DeepEqual(a, b) {
			for j := range a {
				if !reflect.DeepEqual(a[j], b[j]) {
					t.Fatalf("seed %d, after write %d (kind %d), read %d:\nmemory %+v\nSQLite %+v", seed, i, k, j, a[j], b[j])
				}
			}
		}
	}
}

// everything is what every read of the four tables answers. Times a write
// takes from its own clock (a status change) are left out, as is the order of
// the reads that promise none.
func everything(t *testing.T, s Store) []any {
	t.Helper()
	ctx := context.Background()
	var out []any
	add := func(v any, err error) {
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	shards := func(rows []Shard, err error) {
		for i := range rows {
			rows[i].LastSeen = time.Time{}
		}
		add(append([]Shard{}, rows...), err)
	}
	placements := func(rows []Placement, err error) {
		for i := range rows {
			rows[i].LastSeen = time.Time{}
		}
		slices.SortFunc(rows, func(a, b Placement) int {
			return cmp.Or(cmp.Compare(a.NodeID, b.NodeID), cmp.Compare(a.ModelID, b.ModelID))
		})
		add(append([]Placement{}, rows...), err)
	}
	keys, err := s.APIKeys().List(ctx)
	add(append([]APIKey{}, keys...), err)
	for i := range 8 {
		k, err := s.APIKeys().GetByHash(ctx, fmt.Sprintf("h%d", i))
		add(k, err)
		k, err = s.APIKeys().GetByID(ctx, fmt.Sprintf("k%d", i))
		add(k, err)
	}
	nodes, err := s.Nodes().List(ctx)
	add(append([]Node{}, nodes...), err)
	for i := range 5 {
		n, err := s.Nodes().Get(ctx, fmt.Sprintf("n%d", i))
		add(n, err)
		placements(s.Placements().GetByNode(ctx, fmt.Sprintf("n%d", i)))
	}
	placements(s.Placements().All(ctx))
	shards(s.Shards().List(ctx))
	for i := range 5 {
		rows, err := s.Shards().GetByNode(ctx, fmt.Sprintf("n%d", i))
		slices.SortFunc(rows, func(a, b Shard) int { return cmp.Compare(a.ID, b.ID) })
		shards(rows, err)
	}
	for i := range 3 {
		m := fmt.Sprintf("m%d", i)
		placements(s.Placements().GetByModel(ctx, m))
		holders, err := s.Placements().Holders(ctx, m)
		rows := map[string]Node{}
		for _, h := range holders {
			rows[h.NodeID] = Node{ID: "no such node"}
			if n := h.Node(); n != nil {
				rows[h.NodeID] = *n
			}
		}
		add(rows, err)
		shards(s.Shards().GetByModel(ctx, m))
		shards(s.Shards().GetByGang(ctx, m, ""))
		shards(s.Shards().GetByGang(ctx, m, "g1"))
		gangs, err := s.Shards().GangsOf(ctx, m)
		add(append([]string{}, gangs...), err)
	}
	return out
}

// Equal workers are picked in the order the store returns them, so a heartbeat
// must send its worker to the back in both stores. With a fixed order one
// worker would get every request of an idle fleet.
func TestAHeartbeatSendsItsWorkerToTheBack(t *testing.T) {
	ctx := context.Background()
	for _, dsn := range []string{":memory:", filepath.Join(t.TempDir(), "state.db")} {
		st, err := OpenSQLite(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		for _, id := range []string{"a", "b", "c", "a"} {
			if err := st.Placements().ReplaceForNode(ctx, id, []Placement{{NodeID: id, ModelID: "m", Status: "ready"}}); err != nil {
				t.Fatal(err)
			}
		}
		ps, err := st.Placements().GetByModel(ctx, "m")
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		for _, p := range ps {
			got += p.NodeID
		}
		if got != "bca" {
			t.Errorf("%s: order %q, want bca", dsn, got)
		}
	}
}

// A caller owns what a read gave it: the pick filters its placements in place,
// and a heartbeat edits the node it read. Run with -race.
func TestMemoryRowsAreCopies(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_ = st.APIKeys().Create(ctx, APIKey{ID: "k", Hash: "h"})
	_ = st.Nodes().Upsert(ctx, Node{ID: "n", State: NodeStateReady})
	_ = st.Placements().Upsert(ctx, Placement{NodeID: "n", ModelID: "m", Status: "ready"})
	_ = st.Shards().Create(ctx, Shard{ID: "s", ModelID: "m", Status: "ready"})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 200 {
				k, _ := st.APIKeys().GetByHash(ctx, "h")
				n, _ := st.Nodes().Get(ctx, "n")
				ps, _ := st.Placements().GetByModel(ctx, "m")
				sh, _ := st.Shards().GetByModel(ctx, "m")
				if hs, _ := st.Placements().Holders(ctx, "m"); len(hs) != 1 || hs[0].Node() == nil {
					t.Error("a heartbeat hid its worker from a reader")
					return
				}
				if k.Name != "" || n.Hostname != "" || len(ps) != 1 || ps[0].NodeID != "n" || sh[0].Address != "" {
					t.Error("a reader saw another reader's edit")
					return
				}
				k.Name, n.Hostname, ps[0].NodeID, sh[0].Address = "x", "x", "x", "x"
				_ = st.Nodes().Heartbeat(ctx, "n", time.Now(), "")
				_ = st.Placements().ReplaceForNode(ctx, "n", []Placement{{NodeID: "n", ModelID: "m", Status: "ready"}})
				_ = st.Shards().UpdateStatus(ctx, "s", "ready")
				_ = st.APIKeys().UpdateExpiresAt(ctx, "k", time.Now())
			}
		})
	}
	wg.Wait()
}

// The list a pick walks is kept between requests, so what takes a worker out
// must show in a list ALREADY handed out, or in the next one: a drain, a new
// address, a node that went, one that came back under its id.
func TestAHeldWorkerListShowsEveryChange(t *testing.T) {
	ctx := context.Background()
	st, err := OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	list := func() []Holder {
		hs, err := st.Placements().Holders(ctx, "m")
		if err != nil {
			t.Fatal(err)
		}
		return hs
	}
	up := func(addr string) {
		if err := st.Nodes().Upsert(ctx, Node{ID: "w", Address: addr, State: NodeStateReady}); err != nil {
			t.Fatal(err)
		}
	}
	_ = st.Placements().Upsert(ctx, Placement{NodeID: "w", ModelID: "m", Status: "ready"})
	if hs := list(); len(hs) != 1 || hs[0].Node() != nil {
		t.Fatalf("a placement whose node is not known yet: %v", hs)
	}
	up("a:1") // the node comes after its placement
	held := list()
	if n := held[0].Node(); n == nil || n.Address != "a:1" {
		t.Fatalf("the node came: %+v", n)
	}
	_, _ = st.Nodes().SetState(ctx, "w", NodeStateDraining)
	if n := held[0].Node(); !n.Draining() {
		t.Fatal("a drain does not show in a list already handed out")
	}
	up("b:2")
	if n := held[0].Node(); n.Address != "b:2" {
		t.Fatalf("a new address does not show: %s", n.Address)
	}
	_ = st.Nodes().Delete(ctx, "w")
	if held[0].Node() != nil || list()[0].Node() != nil {
		t.Fatal("a removed node is still there")
	}
	up("c:3") // back under its id
	if n := list()[0].Node(); n == nil || n.Address != "c:3" {
		t.Fatalf("a node that came back: %+v", n)
	}
	_ = st.Placements().SetStatus(ctx, "w", "m", PlacementDraining)
	if hs := list(); len(hs) != 0 {
		t.Fatalf("a draining placement is still routable: %v", hs)
	}
	_, _ = st.Placements().ResetStatus(ctx, PlacementDraining, "ready")
	if hs := list(); len(hs) != 1 {
		t.Fatal("a placement set ready again is not routable")
	}
	_ = st.Placements().ReplaceForNode(ctx, "w", nil)
	if hs := list(); len(hs) != 0 {
		t.Fatalf("an unloaded model is still routable: %v", hs)
	}
}
