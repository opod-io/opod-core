package router

// What this router just sent, before any engine says it holds it (ADR-130 §3).
//
// The block index learns of a cached prompt only when the engine reports it —
// about 100 ms after the prefill on a worker that sends batches on their own
// call, a heartbeat later on one that does not. Until then a burst of one new
// prompt scored zero blocks everywhere and spread over every worker, each
// computing it again. So every router marks a request's leading blocks as
// held by the worker or gang it sent the request to, and the scorer counts a
// mark like a reported block until sentMarkTTL passes.
//
// Bounded (ADR-130 §5): a ring of the last sentMarksMax sends, overwritten
// oldest first. A mark holds the request's chain, which the chain cache
// already holds, so a mark adds a slice header, not the hashes.

import (
	"context"
	"time"
)

const (
	sentMarkTTL  = 2 * time.Second
	sentMarksMax = 4096
)

type sentMark struct {
	key    string // the candidate key the request went to (a node id, or gangKey)
	hashes []string
	at     time.Time
}

// markSent records that the request in ctx went to key. Called when the pick
// is made, before the engine answers: a burst's later requests are picked
// during the first one's prefill.
func (r *Router) markSent(ctx context.Context, key string) {
	hashes := prefixBlocksFrom(ctx)
	if len(hashes) == 0 || key == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.blockWeight <= 0 {
		return
	}
	if r.sentMarks == nil {
		r.sentMarks = make([]sentMark, 0, sentMarksMax)
	}
	m := sentMark{key: key, hashes: hashes, at: time.Now()}
	if len(r.sentMarks) < sentMarksMax {
		r.sentMarks = append(r.sentMarks, m)
	} else {
		r.sentMarks[r.sentNext] = m
	}
	r.sentNext = (r.sentNext + 1) % sentMarksMax
}

// sentLeadingLocked is, per candidate key, the longest run of hashes, from the
// chain's start, that a mark younger than sentMarkTTL sent there. It reads the
// newest marks first and stops at the first one too old: one walk for the
// whole pick, not one per candidate. Caller holds r.mu.
func (r *Router) sentLeadingLocked(hashes []string, now time.Time) map[string]int {
	if len(hashes) == 0 {
		return nil
	}
	var best map[string]int
	n := len(r.sentMarks)
	for i := 1; i <= n; i++ {
		m := &r.sentMarks[(r.sentNext-i+n)%n]
		if now.Sub(m.at) > sentMarkTTL {
			break
		}
		if len(m.hashes) == 0 || m.hashes[0] != hashes[0] {
			continue
		}
		k := min(len(hashes), len(m.hashes))
		if &m.hashes[0] != &hashes[0] { // else one cached chain: the same up to the shorter
			most := k
			for k = 1; k < most && hashes[k] == m.hashes[k]; {
				k++
			}
		}
		if best == nil {
			best = map[string]int{}
		}
		best[m.key] = max(best[m.key], k)
	}
	return best
}

// withSentLocked raises a candidate's block hit to the sent blocks this router
// just sent it, when that is more than its engine reported: the further blocks
// are counted as its own, and taken off what its CPU tier or a peer was
// credited with beyond the card. Caller holds r.mu.
func (r *Router) withSentLocked(h blockHit, sent int) blockHit {
	if sent <= h.blocks {
		return h
	}
	extra := sent - h.blocks
	h.cpu = max(0, h.cpu-extra)
	h.peer = max(0, h.peer-extra)
	h.blocks = sent
	h.credit = r.blockWeight * (float64(h.blocks) + cpuBlockShare*float64(h.cpu) + peerBlockShare*float64(h.peer))
	h.kind = hitLocal
	return h
}
