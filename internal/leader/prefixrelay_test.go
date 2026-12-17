package leader

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

func kvPost(t *testing.T, srv *Server, rep nodeapi.KVBlocksReport) int {
	t.Helper()
	b, _ := json.Marshal(rep)
	rec := httptest.NewRecorder()
	srv.kvBlocksNode(rec, httptest.NewRequest(http.MethodPost, nodeapi.PathKVBlocks, bytes.NewReader(b)))
	return rec.Code
}

// ADR-130 §1/§4: the batch route takes only batches that continue a whole
// set. A worker the leader holds nothing for — a new one, or any after the
// leader restarted — and a batch after a gap get 409, so the worker's next
// batch states everything. It never answers 404: the worker reads that as a
// leader without the route.
func TestTheKVBlocksRouteTakesOnlyWholeSets(t *testing.T) {
	srv := slottedLeader(t, 4, PolicyAdmission{})
	chainOf := []string{"h1", "h2", "h3"}
	for _, c := range []struct {
		name string
		rep  nodeapi.KVBlocksReport
		want int
	}{
		{"an unknown worker", nodeapi.KVBlocksReport{ID: "nobody", KVBlocks: &nodeapi.KVBlocks{Seq: 1}}, http.StatusConflict},
		{"the probe", nodeapi.KVBlocksReport{ID: "w1"}, http.StatusOK},
		{"a first batch that is not a full statement", nodeapi.KVBlocksReport{ID: "w1", KVBlocks: &nodeapi.KVBlocks{Seq: 1, BlockSize: 16, Stored: chainOf[:1]}}, http.StatusConflict},
		{"a full statement", nodeapi.KVBlocksReport{ID: "w1", KVBlocks: &nodeapi.KVBlocks{Seq: 2, BlockSize: 16, Cleared: true, Stored: chainOf[:2]}}, http.StatusOK},
		{"the next batch", nodeapi.KVBlocksReport{ID: "w1", KVBlocks: &nodeapi.KVBlocks{Seq: 3, BlockSize: 16, Stored: chainOf[2:]}}, http.StatusOK},
	} {
		if got := kvPost(t, srv, c.rep); got != c.want {
			t.Fatalf("%s: got %d, want %d", c.name, got, c.want)
		}
	}
	if n := srv.prefix.leading("w1", chainOf); n != 3 {
		t.Fatalf("w1 holds the 3 blocks it stated, the index says %d", n)
	}
	// A gap (batch 4 never arrived): refused, and the partial set is dropped.
	if got := kvPost(t, srv, nodeapi.KVBlocksReport{ID: "w1", KVBlocks: &nodeapi.KVBlocks{Seq: 5, Stored: []string{"h4"}}}); got != http.StatusConflict {
		t.Fatalf("a batch after a gap: got %d, want 409", got)
	}
	if n := srv.prefix.leading("w1", chainOf); n != 0 {
		t.Fatalf("after a gap the index holds nothing for w1 until a full statement, has %d", n)
	}
	// Another process under the id waits for its heartbeat.
	if err := srv.store.Nodes().Heartbeat(context.Background(), "w1", time.Now(), "boot-a"); err != nil {
		t.Fatal(err)
	}
	if got := kvPost(t, srv, nodeapi.KVBlocksReport{ID: "w1", BootID: "boot-b", KVBlocks: &nodeapi.KVBlocks{Seq: 1, Cleared: true}}); got != http.StatusConflict {
		t.Fatalf("a batch from another process: got %d, want 409", got)
	}
}

// ADR-130 §2: a reader that is up to date gets only what changed; one from
// another leader process, or with no cursor, gets a full copy — a reset, then
// one cleared batch per node holding every block — and a forget is relayed.
func TestTheRelayResumesOrSendsAFullCopy(t *testing.T) {
	p := newPrefixIndex()
	p.apply("n1", &nodeapi.KVBlocks{Seq: 1, BlockSize: 16, Cleared: true, Stored: []string{"a", "b"}})
	recs, cursor, _ := p.relayFrom("")
	if len(recs) != 2 || !recs[0].Reset || recs[1].Node != "n1" || !recs[1].KVBlocks.Cleared || len(recs[1].KVBlocks.Stored) != 2 {
		t.Fatalf("no cursor: a full copy, got %+v", recs)
	}
	if recs, _, _ := p.relayFrom(cursor); len(recs) != 0 {
		t.Fatalf("up to date: nothing to send, got %+v", recs)
	}
	p.apply("n1", &nodeapi.KVBlocks{Seq: 2, BlockSize: 16, Stored: []string{"c"}, Removed: []string{"a"}})
	recs, cursor, _ = p.relayFrom(cursor)
	if len(recs) != 1 || recs[0].KVBlocks == nil || recs[0].KVBlocks.Seq != 2 {
		t.Fatalf("resumed: only the one new batch, got %+v", recs)
	}
	p.forget("n1")
	recs, _, _ = p.relayFrom(cursor)
	if len(recs) != 1 || !recs[0].Forget || recs[0].Node != "n1" {
		t.Fatalf("a forgotten node is relayed as a forget record, got %+v", recs)
	}
	if recs, _, _ := p.relayFrom("another-leader.7"); len(recs) == 0 || !recs[0].Reset {
		t.Fatalf("a cursor from another leader process: a full copy, got %+v", recs)
	}
}

// ADR-130 §5 (Hadi 2026-12-16: "we don't want memory leak"): the relay log
// keeps at most relayLogMax records, relayLogHashes hashes and relayLogAge of
// history, whatever the workers send; a reader behind it gets a full copy.
func TestTheRelayLogStaysWithinItsBounds(t *testing.T) {
	l := newRelayLog()
	now := time.Now()
	for i := range relayLogMax + 500 {
		l.append("n", &nodeapi.KVBlocks{Seq: int64(i + 1), Stored: []string{"h"}}, now)
	}
	if len(l.entries) != relayLogMax {
		t.Fatalf("records: %d, want the cap %d", len(l.entries), relayLogMax)
	}
	if l.resume(l.cursor(1)) != -1 {
		t.Fatal("a reader older than the log keeps must take a full copy")
	}
	big := make([]string, relayLogHashes/4+1)
	for range 5 {
		l.append("n", &nodeapi.KVBlocks{Stored: big}, now)
	}
	if l.hashes > relayLogHashes {
		t.Fatalf("hashes held: %d, past the cap %d", l.hashes, relayLogHashes)
	}
	l.append("n", nil, now.Add(relayLogAge+time.Second))
	if len(l.entries) != 1 {
		t.Fatalf("everything older than %s goes: %d records left, want 1", relayLogAge, len(l.entries))
	}
}

func relayTestServer(t *testing.T) *Server {
	t.Helper()
	cfg := config.Default()
	cfg.Listen = ":0"
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return NewServer(cfg, st, &deadEngine{&stubLeaderEngine{}}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ADR-130 end to end over HTTP: a door following its leader's relay holds the
// same blocks as the leader, a node and its gang head alike; it follows a
// forget; and after relayStale of silence it empties its copy rather than
// route on one that may be wrong.
func TestADoorFollowsItsLeadersIndex(t *testing.T) {
	leader := relayTestServer(t)
	ts := httptest.NewServer(http.HandlerFunc(leader.prefixRelay))
	defer ts.Close()

	door := relayTestServer(t)
	door.prefix.relay = nil
	f := &relayFollower{leaderURL: ts.URL, token: "admin", http: ts.Client()}
	door.relayFollow = f
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Held before the door connects: it arrives in the full copy.
	leader.prefix.apply("w1", &nodeapi.KVBlocks{Seq: 1, BlockSize: 16, Cleared: true, Stored: []string{"a", "b"}})
	go door.followRelay(ctx, f)
	waitFor(t, "the full copy", func() bool { return door.prefix.leading("w1", []string{"a", "b"}) == 2 })

	// Changed after: relayed as it happens, a gang head (any reporting node) too.
	leader.prefix.apply("w1", &nodeapi.KVBlocks{Seq: 2, BlockSize: 16, Stored: []string{"c"}})
	leader.prefix.apply("head-g0", &nodeapi.KVBlocks{Seq: 1, BlockSize: 16, Cleared: true, Stored: []string{"x"}})
	waitFor(t, "the live changes", func() bool {
		return door.prefix.leading("w1", []string{"a", "b", "c"}) == 3 && door.prefix.leading("head-g0", []string{"x"}) == 1
	})
	leader.prefix.forget("w1")
	waitFor(t, "the forget", func() bool { return door.prefix.leading("w1", []string{"a"}) == 0 })
	if age := door.relayAge(time.Now()); age == nil || *age > 5 {
		t.Fatalf("the door says how old its copy is: %v", age)
	}

	// The leader goes silent: the copy is emptied after relayStale, not before.
	if door.expireRelay(f, time.Now()) {
		t.Fatal("a door that just heard its leader keeps its copy")
	}
	if !door.expireRelay(f, time.Now().Add(relayStale+time.Second)) || door.prefix.holdsAny() {
		t.Fatal("after relayStale of silence the door empties its copy")
	}
	if _, cursor := f.state(); cursor != "" {
		t.Fatalf("an emptied copy reconnects for a full one, cursor %q", cursor)
	}
}

// A door keeps no relay of its own and answers the route with 404 — what a
// door's follower and a manager read as "this process relays nothing".
func TestADoorRelaysNothing(t *testing.T) {
	door := relayTestServer(t)
	door.prefix.relay = nil
	rec := httptest.NewRecorder()
	door.prefixRelay(rec, httptest.NewRequest(http.MethodGet, "/admin/v1/prefix-blocks", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("got %d", rec.Code)
	}
	door.prefix.apply("w1", &nodeapi.KVBlocks{Seq: 1, Cleared: true, Stored: []string{"a"}})
	if door.prefix.relay != nil {
		t.Fatal("applying on a door records nothing")
	}
}
