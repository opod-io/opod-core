package leader

// The leader relays the prefix-cache block index to its front doors (feature
// "prefix_index_relay", ADR-130).
//
// Workers report their blocks to the leader only, so a door's index stayed
// empty and it routed without it: on the design-partner cell (2026-12-16) a
// workload whose documents did not fit one cache kept 73–74 % of its prompt in
// cache through the doors against 88–93 % through the leader alone. The leader
// now keeps a bounded log of every change it applied and streams it to each
// door, which feeds it to the same prefixIndex.apply. A door that is behind
// the log, or meets a leader that restarted, gets a full copy first.
//
// Bounds (ADR-130 rule 5): the log keeps the last relayLogAge and at most
// relayLogMax records and relayLogHashes hashes, oldest out first; a reader
// that falls behind is sent a full copy rather than kept in memory.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/opod-io/opod-core/pkg/nodeapi"
)

const (
	relayLogAge       = 60 * time.Second
	relayLogMax       = 16_384
	relayLogHashes    = 262_144 // ≈ 20 MB of hashes at most, whatever the batch sizes
	relayKeepalive    = 10 * time.Second
	relayWriteTimeout = 15 * time.Second
)

// relayRecord is one line of the relay stream. Exactly one of Reset, Forget
// or KVBlocks is set, or none (a keepalive that carries the cursor).
type relayRecord struct {
	Cursor   string            `json:"cursor,omitempty"`
	Reset    bool              `json:"reset,omitempty"`  // forget every node; a full copy follows
	Node     string            `json:"node,omitempty"`   // the reporting node (a worker, or a gang's head)
	Forget   bool              `json:"forget,omitempty"` // drop everything held for Node
	KVBlocks *nodeapi.KVBlocks `json:"kv_blocks,omitempty"`
}

type relayEntry struct {
	n      int64
	at     time.Time
	node   string
	kb     *nodeapi.KVBlocks // nil = forget
	hashes int
}

// relayLog is the leader's record of what it applied, for its doors. Its
// methods are called with prefixIndex.mu held for writing (append) or reading
// (since), so an entry and the index state it produced are one step.
type relayLog struct {
	epoch   string // this leader process; a cursor from another one is a full copy
	next    int64  // the n the next entry takes
	entries []relayEntry
	hashes  int
	wake    chan struct{} // closed and replaced on every append
}

func newRelayLog() *relayLog {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return &relayLog{epoch: hex.EncodeToString(b[:]), next: 1, wake: make(chan struct{})}
}

func kbHashes(kb *nodeapi.KVBlocks) int {
	if kb == nil {
		return 0
	}
	return len(kb.Stored) + len(kb.Removed) + len(kb.CPUStored) + len(kb.CPURemoved)
}

func (l *relayLog) append(node string, kb *nodeapi.KVBlocks, now time.Time) {
	e := relayEntry{n: l.next, at: now, node: node, kb: kb, hashes: kbHashes(kb)}
	l.next++
	l.entries = append(l.entries, e)
	l.hashes += e.hashes
	l.trim(now)
	close(l.wake)
	l.wake = make(chan struct{})
}

// trim drops the oldest entries past any bound.
func (l *relayLog) trim(now time.Time) {
	drop := 0
	for drop < len(l.entries) {
		e := l.entries[drop]
		if len(l.entries)-drop <= relayLogMax && l.hashes <= relayLogHashes && now.Sub(e.at) <= relayLogAge {
			break
		}
		l.hashes -= e.hashes
		drop++
	}
	if drop > 0 {
		// Copy rather than reslice, so the dropped entries' batches are freed.
		l.entries = append([]relayEntry(nil), l.entries[drop:]...)
	}
}

// cursor names the position after entry n.
func (l *relayLog) cursor(n int64) string { return l.epoch + "." + strconv.FormatInt(n, 10) }

// resume is the entry index after cursor, or -1 when the reader must take a
// full copy: another leader process, or older than the log keeps.
func (l *relayLog) resume(cursor string) int {
	epoch, ns, ok := strings.Cut(cursor, ".")
	if !ok || epoch != l.epoch {
		return -1
	}
	n, err := strconv.ParseInt(ns, 10, 64)
	if err != nil || n >= l.next {
		return -1
	}
	if n == l.next-1 {
		return len(l.entries) // up to date
	}
	if len(l.entries) == 0 || n < l.entries[0].n-1 {
		return -1 // the entries after it were dropped
	}
	return int(n - l.entries[0].n + 1)
}

// snapshotLocked is the full copy: a reset, then per node one cleared batch
// with every block it holds, oldest first. Caller holds p.mu.
func (p *prefixIndex) snapshotLocked() []relayRecord {
	out := []relayRecord{{Reset: true}}
	for id, w := range p.workers {
		kb := &nodeapi.KVBlocks{Seq: w.seq, BlockSize: w.blockSize, Cleared: true}
		for e := w.order.Front(); e != nil; e = e.Next() {
			kb.Stored = append(kb.Stored, e.Value.(string))
		}
		for e := w.cpuOrder.Front(); e != nil; e = e.Next() {
			kb.CPUStored = append(kb.CPUStored, e.Value.(string))
		}
		out = append(out, relayRecord{Node: id, KVBlocks: kb})
	}
	return out
}

// relayFrom is what a reader at cursor must be sent now — a full copy when it
// cannot resume — the cursor after it, and the channel that is closed when
// there is more.
func (p *prefixIndex) relayFrom(cursor string) (recs []relayRecord, next string, wake <-chan struct{}) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	l := p.relay
	from := l.resume(cursor)
	if from < 0 {
		recs = p.snapshotLocked()
		return recs, l.cursor(l.next - 1), l.wake
	}
	for _, e := range l.entries[from:] {
		r := relayRecord{Cursor: l.cursor(e.n), Node: e.node}
		if e.kb == nil {
			r.Forget = true
		} else {
			r.KVBlocks = e.kb
		}
		recs = append(recs, r)
	}
	return recs, l.cursor(l.next - 1), l.wake
}

// prefixRelay streams the relay as newline-delimited JSON (GET
// /admin/v1/prefix-blocks?since=<cursor>, admin scope). It ends when this
// process begins to stop, the caller leaves or a write stalls for relayWriteTimeout; a keepalive goes out
// every relayKeepalive so a dead connection is found.
func (s *Server) prefixRelay(w http.ResponseWriter, r *http.Request) {
	if s.prefix.relay == nil {
		writeJSONError(w, http.StatusNotFound, "this process relays no prefix index (a front door)")
		return
	}
	if s.stop.stopping() {
		// Its successor holds the index now: the caller comes back to that one.
		writeJSONError(w, http.StatusServiceUnavailable, "this leader is stopping")
		return
	}
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	enc := json.NewEncoder(w)
	send := func(recs []relayRecord) error {
		if err := rc.SetWriteDeadline(time.Now().Add(relayWriteTimeout)); err != nil && err != http.ErrNotSupported {
			return err
		}
		for i := range recs {
			if err := enc.Encode(&recs[i]); err != nil {
				return err
			}
		}
		return rc.Flush()
	}
	cursor := r.URL.Query().Get("since")
	keep := time.NewTimer(relayKeepalive)
	defer keep.Stop()
	for {
		recs, next, wake := s.prefix.relayFrom(cursor)
		if len(recs) > 0 {
			// A full copy's records carry no cursor: the line after them does.
			recs = append(recs, relayRecord{Cursor: next})
		}
		if err := send(recs); err != nil {
			return
		}
		cursor = next
		select {
		case <-r.Context().Done():
			return
		case <-s.stop.begun:
			return
		case <-wake:
		case <-keep.C:
			if err := send([]relayRecord{{Cursor: cursor}}); err != nil {
				return
			}
			keep.Reset(relayKeepalive)
		}
	}
}

// ---- the door's side ----

const (
	relayStale      = 30 * time.Second // ADR-130 rule 4: heard nothing this long, route without the index
	relayRetryMin   = time.Second
	relayRetryMax   = 2 * time.Second // a replaced leader is found within seconds, and one door asking costs nothing
	relayAbsentWait = time.Minute     // a leader without the route is asked again after this
)

// relayFollower is a door's subscription to its leader's relay.
type relayFollower struct {
	leaderURL, token string
	http             *http.Client

	mu     sync.Mutex
	heard  time.Time // the last line read; zero = never
	cursor string
}

func (f *relayFollower) noteHeard(cursor string, now time.Time) {
	f.mu.Lock()
	f.heard = now
	if cursor != "" {
		f.cursor = cursor
	}
	f.mu.Unlock()
}

func (f *relayFollower) state() (heard time.Time, cursor string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.heard, f.cursor
}

// followRelay keeps a door's index a copy of the leader's until ctx ends:
// stream, apply, reconnect from the last cursor; and empty the copy when the
// leader has been silent for relayStale.
func (s *Server) followRelay(ctx context.Context, f *relayFollower) {
	go s.watchRelay(ctx, f)
	wait := relayRetryMin
	for ctx.Err() == nil {
		code, err := s.readRelay(ctx, f)
		switch {
		case ctx.Err() != nil:
			return
		case code == http.StatusNotFound || code == http.StatusMethodNotAllowed:
			s.log.Info("the leader relays no prefix index; this door routes without it", "leader", f.leaderURL)
			wait = relayAbsentWait
		case code == http.StatusOK:
			// A stream that ran and ended (it always ends with an error, an EOF
			// at best): the leader is being replaced, come back at once.
			wait = relayRetryMin
			s.log.Debug("prefix index relay ended; reconnecting", "err", err)
		default:
			s.log.Debug("prefix index relay not reached; retrying", "code", code, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if wait < relayRetryMax {
			wait = min(wait*2, relayRetryMax)
		}
	}
}

// readRelay is one connection: the HTTP status it got, and why it ended.
func (s *Server) readRelay(ctx context.Context, f *relayFollower) (int, error) {
	_, cursor := f.state()
	// A connection that delivers nothing for relayStale is dead even if TCP
	// has not said so (the leader sends a keepalive every relayKeepalive).
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	idle := time.AfterFunc(relayStale, cancel)
	defer idle.Stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.leaderURL+"/admin/v1/prefix-blocks?since="+cursor, nil)
	if err != nil {
		return 0, fmt.Errorf("prefix relay request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := f.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("prefix relay: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, fmt.Errorf("prefix relay: %s", resp.Status)
	}
	dec := json.NewDecoder(resp.Body)
	for {
		var rec relayRecord
		if err := dec.Decode(&rec); err != nil {
			return resp.StatusCode, fmt.Errorf("prefix relay read: %w", err)
		}
		switch {
		case rec.Reset:
			s.prefix.clear()
		case rec.Forget:
			s.prefix.forget(rec.Node)
		case rec.KVBlocks != nil:
			s.prefix.apply(rec.Node, rec.KVBlocks)
		}
		f.noteHeard(rec.Cursor, time.Now())
		idle.Reset(relayStale)
	}
}

// watchRelay empties the door's copy once the leader has been silent for
// relayStale (a wrong index routes worse than none); the next full copy fills
// it again.
func (s *Server) watchRelay(ctx context.Context, f *relayFollower) {
	t := time.NewTicker(relayStale / 6)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			s.expireRelay(f, now)
		}
	}
}

// expireRelay empties the copy when the leader has been silent past
// relayStale; true when it did.
func (s *Server) expireRelay(f *relayFollower, now time.Time) bool {
	heard, _ := f.state()
	if heard.IsZero() || now.Sub(heard) <= relayStale || !s.prefix.holdsAny() {
		return false
	}
	s.prefix.clear()
	f.mu.Lock()
	f.cursor = "" // the copy is gone: the next connection takes a full one
	f.mu.Unlock()
	s.log.Warn("no word from the leader's prefix index relay; this door routes without the index until it returns",
		"silent_for", now.Sub(heard).Round(time.Second))
	return true
}

// relayAge is how long ago a door last heard the relay; nil when it never did
// or this process is the leader.
func (s *Server) relayAge(now time.Time) *float64 {
	if s.relayFollow == nil {
		return nil
	}
	heard, _ := s.relayFollow.state()
	if heard.IsZero() {
		return nil
	}
	age := now.Sub(heard).Seconds()
	return &age
}
