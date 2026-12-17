package router

import (
	"context"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
)

// ADR-130 §3: a request this router just sent counts as held by the worker it
// went to, before that worker's engine reports anything — so the next request
// with the same prompt lands there too, not on whichever worker is idlest —
// and stops counting after sentMarkTTL.
func TestAJustSentPromptCountsAsHeldUntilItsTTL(t *testing.T) {
	r := newLoadRouter(map[string]LoadSignal{"a": {}, "b": {}})
	r.SetPrefixBlocks(1, chain(8), heldBy(map[string]int{})) // no engine has reported anything
	ctx := r.withPrefixBlocks(context.Background(), engines.ChatRequest{Model: "m"})
	cands := []candidate{workerCandidate("a", false), workerCandidate("b", false)}
	r.inflight["b"] = 1 // b is busier: by load alone a goes first

	if order, _ := r.rankCandidates(ctx, "m", cands, nil); order[0].key != "a" {
		t.Fatalf("nothing sent yet: the idler worker goes first, got %s", order[0].key)
	}
	r.markSent(ctx, "b")
	if order, _ := r.rankCandidates(ctx, "m", cands, nil); order[0].key != "b" {
		t.Fatalf("the prompt was just sent to b: b holds its 8 blocks and goes first, got %s", order[0].key)
	}

	r.mu.Lock()
	for i := range r.sentMarks {
		r.sentMarks[i].at = time.Now().Add(-sentMarkTTL - time.Millisecond)
	}
	r.mu.Unlock()
	if order, _ := r.rankCandidates(ctx, "m", cands, nil); order[0].key != "a" {
		t.Fatalf("past the TTL the mark is gone: load decides again, got %s", order[0].key)
	}
}

// A mark is the chain's LEADING run: a different prompt that shares only its
// first blocks is credited those, not the rest.
func TestAJustSentMarkCountsOnlyTheSharedLead(t *testing.T) {
	r := newLoadRouter(map[string]LoadSignal{"a": {}})
	r.SetPrefixBlocks(1, chain(8), heldBy(map[string]int{}))
	ctx := r.withPrefixBlocks(context.Background(), engines.ChatRequest{Model: "m"})
	r.markSent(ctx, "a")
	other := []string{"a", "b", "c", "x", "y"}
	r.mu.RLock()
	got := r.sentLeadingLocked("a", other, time.Now())
	r.mu.RUnlock()
	if got != 3 {
		t.Fatalf("the two chains share 3 leading blocks, got %d", got)
	}
}

// ADR-130 §5 (Hadi 2026-12-16: "we don't want memory leak"): the marks are a
// ring of sentMarksMax, whatever the traffic.
func TestTheSentMarksStayAtTheirCap(t *testing.T) {
	r := newLoadRouter(map[string]LoadSignal{})
	r.SetPrefixBlocks(1, chain(4), heldBy(map[string]int{}))
	ctx := r.withPrefixBlocks(context.Background(), engines.ChatRequest{Model: "m"})
	for i := range sentMarksMax*2 + 7 {
		r.markSent(ctx, string(rune('a'+i%26)))
	}
	if n := len(r.sentMarks); n != sentMarksMax || cap(r.sentMarks) != sentMarksMax {
		t.Fatalf("the ring holds %d (cap %d), want exactly %d", n, cap(r.sentMarks), sentMarksMax)
	}
	// With block scoring off nothing is kept at all.
	off := newLoadRouter(map[string]LoadSignal{})
	off.markSent(ctx, "a")
	if len(off.sentMarks) != 0 {
		t.Fatal("block scoring off: no marks")
	}
}
