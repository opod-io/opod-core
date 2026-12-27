package router

// One ranking for every place a request can go (PLAN T28.8, design (B)).
//
// A request goes to a worker, or to a gang (one copy of a model split across
// several workers, served through its head). Both are candidates of the same
// pick, and both pass the same order:
//
//  1. load: in flight + the engine's queue + what was sent after its sample +
//     kvWeight × KV use + tokenWeight × uncached prompt tokens still in
//     prefill / 1000 (tokenweight.go) + the slow factor of a worker slower
//     than its siblings (slow.go), minus the block credit (the leading blocks
//     of this prompt its engine holds, prefixblocks.go). A saturated candidate — its
//     slots all in flight, or its KV at the saturation line — sorts after
//     every candidate with headroom. Equal candidates keep their order, or
//     take turns (gangs, so a second gang carries requests too).
//  2. the prefix pin (load.go), read only when no candidate holds any of the
//     prompt's blocks: it is a guess, and the block index is not.
//  3. the conversation's pin — a verified route token, else the session or
//     sticky pin (sticky.go, session.go) — applied last, so it wins.
//
// The invariant: a pin never lands a request on a saturated candidate
// (ADR-109 §4). It is judged from the candidate's own rank — for a gang that
// is its head's sample and the gang's slots, never a lookup of the gang key
// as if it were a worker.
//
// What a candidate is counted under (key) and whose signals it is read by
// (signal, blocks) are separate, because they differ for a gang: its requests
// are counted under the gang key, and its load and its blocks are those of
// its head worker. For a worker all three are its node id.

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opod-io/opod-core/internal/metrics"
)

// candidate is one place the pick may send a request.
type candidate struct {
	key    string // in flight, slots, sends and pins are counted under it: a node id, or gangKey
	signal string // the node whose pulled load sample is read; "" = none (scored on in-flight alone)
	blocks string // the node whose KV block index is read; "" = none
	peer   bool   // its engine keeps a peer KV tier (prefixblocks.go)
}

// workerCandidate is a worker as a candidate: every signal is its own.
func workerCandidate(nodeID string, peer bool) candidate {
	return candidate{key: nodeID, signal: nodeID, blocks: nodeID, peer: peer}
}

// candRank is one candidate's place in the order: saturated after every
// unsaturated candidate, then by score, lowest first. Caller holds r.mu (read).
func (r *Router) candRank(c candidate) (saturated bool, score float64) {
	// Requests in flight, and — with routing.tokenWeight — the uncached prompt
	// tokens of those still in prefill (tokenweight.go).
	score = float64(r.inflight[c.key]) + r.prefillScoreLocked(c.key)
	if r.slotsFull(c.key) {
		return true, score // every slot busy: a request here waits in the engine's queue (ADR-091)
	}
	if r.loadSource == nil || c.signal == "" {
		return false, score
	}
	sig, ok := r.loadSource(c.signal)
	if !ok {
		return false, score
	}
	score += float64(sig.QueueDepth)
	if !sig.SampledAt.IsZero() {
		// Sent after the sample: not in its queue figure yet (ADR-109), so a
		// burst between two pulls spreads instead of herding on one candidate.
		score += float64(r.sentSinceLocked(c.key, sig.SampledAt))
	}
	if r.kvWeight > 0 {
		score += r.kvWeight * sig.KVUsedPct / 100
	}
	saturated = r.kvSaturationPct > 0 && sig.KVUsedPct >= float64(r.kvSaturationPct)
	return saturated, score
}

// pickBuffers is what one pick writes per candidate, kept for the next: over
// thousands of workers it is hundreds of KB a request, and the garbage
// collector cost as much as the walk.
type pickBuffers struct {
	cands []candidate
	rank  []candidateRank
	hits  []blockHit
}

var pickBufferPool = sync.Pool{New: func() any { return new(pickBuffers) }}

// sized is buf with n zero elements, grown only when it is too small.
func sized[T any](buf []T, n int) []T {
	buf = slices.Grow(buf[:0], n)[:n]
	clear(buf)
	return buf
}

// candidateRank is a candidate's computed place, kept for the pin guard.
type candidateRank struct {
	saturated bool
	score     float64
}

// before: a goes ahead of b.
func (a candidateRank) before(b candidateRank) bool {
	if a.saturated != b.saturated {
		return !a.saturated
	}
	return a.score < b.score
}

// rankCandidates picks one of cands for this request (steps 1–3 above): it
// returns its index, and the conversation pin it consulted ("" = none). turn,
// when not nil, makes the candidates tied for first take turns rather than the
// first in input order winning. cands must not be empty. Takes r.mu itself; the
// caller must not hold it.
func (r *Router) rankCandidates(ctx context.Context, model string, cands []candidate, turn *atomic.Uint64) (int, string) {
	buf := pickBufferPool.Get().(*pickBuffers)
	defer pickBufferPool.Put(buf)
	buf.rank = sized(buf.rank, len(cands))
	rank := buf.rank
	warm := false // some candidate holds blocks of this prompt, or can fetch them from a peer
	chain, now := prefixBlocksFrom(ctx), time.Now()
	var per []string // the debug line below, one entry per candidate
	r.mu.RLock()
	// Blocks the candidates' engines actually hold for this prompt, their own
	// and — with a peer tier — a sibling's: a warm cache outweighs a little
	// load, a peer-warm one less of it.
	hits := r.blockCredits(ctx, cands, &buf.hits)
	var sent map[string]int // what this router just sent each of them (ADR-130 §3)
	if hits != nil {
		sent = r.sentLeadingLocked(chain, now)
	}
	debug := hits != nil && r.log != nil && r.log.Enabled(ctx, slog.LevelDebug)
	for i, c := range cands {
		sat, sc := r.candRank(c)
		var hit blockHit
		if hits != nil {
			hit = r.withSentLocked(hits[i], sent[c.key])
		}
		if hit.kind != "" {
			warm = true
		}
		// A worker slower than its siblings (slow.go) ranks as that many more
		// requests in flight: a penalty, never saturation.
		rank[i] = candidateRank{sat, sc - hit.credit + r.slowPenaltyLocked(model, c.key)}
		if debug {
			per = append(per, fmt.Sprintf("%s:card=%d,sent=%d,cpu=%d,peer=%d,credit=%.2f,load=%.2f,saturated=%t",
				c.key, hits[i].blocks, hit.blocks-hits[i].blocks, hit.cpu, hit.peer, hit.credit, sc, sat))
		}
	}
	if len(per) > 0 {
		// What decided each candidate's place (debug: one line per pick that had
		// a chain): the blocks its engine reported, those this router just sent
		// it, the credit, the load, and saturation — so an operator can see why
		// a candidate that holds the prompt did or did not win.
		r.log.Debug("prefix block credits", "model", model, "chain", len(chain), "candidates", strings.Join(per, " "))
	}
	r.mu.RUnlock()

	best, tied := 0, 1
	for i := 1; i < len(rank); i++ {
		switch {
		case rank[i].before(rank[best]):
			best, tied = i, 1
		case rank[i] == rank[best]:
			tied++
		}
	}
	if turn != nil && tied > 1 {
		first := rank[best]
		for skip := int((turn.Add(1) - 1) % uint64(tied)); ; best++ {
			if rank[best] != first {
				continue
			}
			if skip == 0 {
				break
			}
			skip--
		}
	}

	// A pin is honoured only on a candidate of this pick with headroom.
	index := func(key string) int {
		return slices.IndexFunc(cands, func(c candidate) bool { return c.key == key })
	}
	usable := func(key string) bool {
		i := index(key)
		return i >= 0 && !rank[i].saturated
	}
	// 2. Prefix pin: the candidate that last served the longest part of this
	// prompt's lead likely still holds it. Consulted only when nobody reports
	// holding anything — the score above already decided from what engines hold.
	if !warm {
		if pin := r.prefixPick(ctx, model, usable); pin != "" {
			best = index(pin)
		}
	}
	// 3. The conversation's pin, last: cache locality outweighs a small load
	// difference, never a queue.
	sticky := r.stickyPick(ctx, model)
	if sticky != "" && usable(sticky) {
		best = index(sticky)
	}
	return best, sticky
}

// notePinOutcome records what the conversation's pin did on this pick, once:
// stickyPick already counted "miss" and "expired" when there was no live pin.
func notePinOutcome(ctx context.Context, sticky, chosen string) {
	switch {
	case sticky == "":
		notePin(ctx, "")
	case chosen == sticky:
		metrics.ObserveStickyOutcome("hit")
		notePin(ctx, PinHit)
	default:
		metrics.ObserveStickyOutcome("miss")
		notePin(ctx, PinMoved)
	}
}
