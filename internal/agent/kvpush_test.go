package agent

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/opod-io/opod-core/internal/kvevents"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// storeFrame feeds the translator one engine event storing two blocks.
func storeFrame(t *testing.T, tr *kvevents.Translator, first uint64) {
	t.Helper()
	tok := make([]any, 32)
	for i := range tok {
		tok[i] = int(first) + i
	}
	b, _ := msgpack.Marshal([]any{1790000020.0, []any{map[string]any{"type": "BlockStored",
		"block_hashes": []any{first, first + 1}, "parent_block_hash": nil, "token_ids": tok, "block_size": int8(16)}}, int8(0)})
	if err := tr.Frame(0, b); err != nil {
		t.Fatal(err)
	}
}

// kvLeader records what arrives on the heartbeat and on the batch route.
type kvLeader struct {
	mu        sync.Mutex
	route     bool // serves PathKVBlocks
	conflicts int  // answer the next n batches 409
	beatFails int  // answer the next n heartbeats 404 (a leader that restarted)
	batches   []*nodeapi.KVBlocks
	beats     []*nodeapi.KVBlocks
}

func (f *kvLeader) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.URL.Path {
	case nodeapi.PathKVBlocks:
		if !f.route {
			http.NotFound(w, r)
			return
		}
		var rep nodeapi.KVBlocksReport
		_ = json.NewDecoder(r.Body).Decode(&rep)
		if rep.KVBlocks == nil {
			return // the probe
		}
		f.batches = append(f.batches, rep.KVBlocks)
		if f.conflicts > 0 {
			f.conflicts--
			http.Error(w, `{"error":"send a full statement"}`, http.StatusConflict)
		}
	case nodeapi.PathHeartbeat:
		var hb struct {
			KVBlocks *nodeapi.KVBlocks `json:"kv_blocks"`
		}
		_ = json.NewDecoder(r.Body).Decode(&hb)
		f.beats = append(f.beats, hb.KVBlocks)
		if f.beatFails > 0 {
			f.beatFails--
			http.Error(w, `{"error":"unknown node — register first"}`, http.StatusNotFound)
		}
	}
}

func (f *kvLeader) got() (batches, beats []*nodeapi.KVBlocks) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*nodeapi.KVBlocks(nil), f.batches...), append([]*nodeapi.KVBlocks(nil), f.beats...)
}

func pushAgent(url string, c *http.Client, tr *kvevents.Translator) *Agent {
	return &Agent{NodeID: "n1", LeaderURL: url, Token: "sk", Aliases: &Aliases{}, Blocks: tr,
		HTTP: c, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ADR-130 §1: with a leader that takes the route, a batch leaves on its own
// call within about kvPushEvery, and the heartbeat carries none.
func TestBatchesGoOnTheirOwnCallAndLeaveTheHeartbeat(t *testing.T) {
	fl := &kvLeader{route: true}
	ts := httptest.NewServer(fl)
	defer ts.Close()
	tr := kvevents.NewTranslator()
	a := pushAgent(ts.URL, ts.Client(), tr)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go a.pushBlocks(ctx)
	eventually(t, "the probe", a.blocksPushed.Load)

	start := time.Now()
	storeFrame(t, tr, 41)
	eventually(t, "the batch on its own call", func() bool { b, _ := fl.got(); return len(b) == 1 })
	if took := time.Since(start); took > time.Second {
		t.Fatalf("the batch took %s; it should leave within about %s", took, kvPushEvery)
	}
	if _, err := a.Heartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if _, beats := fl.got(); len(beats) != 1 || beats[0] != nil {
		t.Fatalf("the heartbeat must carry no batch while the route takes them: %+v", beats)
	}
}

// A leader without the route (an older core) keeps getting batches on the
// heartbeat, exactly as before.
func TestALeaderWithoutTheRouteGetsBatchesOnTheHeartbeat(t *testing.T) {
	fl := &kvLeader{route: false}
	ts := httptest.NewServer(fl)
	defer ts.Close()
	tr := kvevents.NewTranslator()
	a := pushAgent(ts.URL, ts.Client(), tr)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go a.pushBlocks(ctx)
	time.Sleep(3 * kvPushEvery) // the probe has been answered 404
	if a.blocksPushed.Load() {
		t.Fatal("a 404 to the probe keeps batches on the heartbeat")
	}
	storeFrame(t, tr, 41)
	if _, err := a.Heartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if _, beats := fl.got(); len(beats) != 1 || beats[0] == nil || len(beats[0].Stored) != 2 {
		t.Fatalf("the heartbeat carries the batch: %+v", beats)
	}
}

// A 409 (the leader holds no whole set: it restarted, or a batch was lost)
// makes the next batch a full statement.
func TestA409MakesTheNextBatchAFullStatement(t *testing.T) {
	fl := &kvLeader{route: true, conflicts: 1}
	ts := httptest.NewServer(fl)
	defer ts.Close()
	tr := kvevents.NewTranslator()
	a := pushAgent(ts.URL, ts.Client(), tr)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go a.pushBlocks(ctx)
	eventually(t, "the probe", a.blocksPushed.Load)
	storeFrame(t, tr, 41)
	eventually(t, "the restatement", func() bool { b, _ := fl.got(); return len(b) == 2 })
	b, _ := fl.got()
	if b[0].Cleared || !b[1].Cleared || len(b[1].Stored) != 2 {
		t.Fatalf("after the 409 the batch restates everything held, Cleared first: %+v then %+v", b[0], b[1])
	}
}

// A leader that restarted knows nothing of this worker. An IDLE worker sends
// no batch that would earn the 409, so its failed heartbeat must make the next
// batch on its own call a full statement — or its cached blocks stay missing
// from the new leader's index until its cache happens to change.
func TestAnIdleWorkerRestatesItsBlocksAfterAFailedHeartbeat(t *testing.T) {
	fl := &kvLeader{route: true}
	ts := httptest.NewServer(fl)
	defer ts.Close()
	tr := kvevents.NewTranslator()
	a := pushAgent(ts.URL, ts.Client(), tr)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go a.pushBlocks(ctx)
	eventually(t, "the probe", a.blocksPushed.Load)
	storeFrame(t, tr, 41)
	eventually(t, "the first batch", func() bool { b, _ := fl.got(); return len(b) == 1 })

	fl.mu.Lock()
	fl.beatFails = 1
	fl.mu.Unlock()
	if _, err := a.Heartbeat(ctx); err == nil {
		t.Fatal("the heartbeat must fail (404)")
	}
	eventually(t, "the restatement", func() bool { b, _ := fl.got(); return len(b) == 2 })
	b, _ := fl.got()
	if !b[1].Cleared || len(b[1].Stored) != 2 {
		t.Fatalf("after a failed heartbeat the idle worker restates its blocks: %+v", b[1])
	}
}
