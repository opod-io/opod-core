package router

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"
)

// The pick is one pass over the candidates; its rule is an order (rank.go,
// steps 1–3). Over random fleets it must land where that order, written out as
// a stable sort with each pin moved to the front, lands.
func TestThePickIsTheFirstOfTheOrder(t *testing.T) {
	seed := uint64(time.Now().UnixNano())
	rnd := rand.New(rand.NewPCG(seed, 0))
	kinds := map[string]int{}
	for trial := range 3000 {
		n := 1 + rnd.IntN(6)
		loads, held, slots := map[string]LoadSignal{}, map[string]int{}, map[string]int{}
		cands := make([]candidate, n)
		r := New(nil, nil)
		for i := range cands {
			id := fmt.Sprintf("w%d", i)
			cands[i] = workerCandidate(id, rnd.IntN(3) == 0)
			r.inflight[id] = rnd.IntN(3)
			if rnd.IntN(4) > 0 {
				loads[id] = LoadSignal{QueueDepth: int64(rnd.IntN(2)), KVUsedPct: float64(rnd.IntN(3) * 48)}
			}
			if rnd.IntN(2) == 0 {
				held[id] = rnd.IntN(4)
			}
			slots[id] = 1 + rnd.IntN(3)
		}
		r.SetLoadSource(func(id string) (LoadSignal, bool) { s, ok := loads[id]; return s, ok })
		r.SetLoadAware(1, 95, true)
		r.SetSlotSource(func(id string) (int, bool) { return slots[id], true })
		r.SetStickyTTL(time.Minute)
		if rnd.IntN(2) == 0 {
			r.SetPrefixBlocks(0.5, chain(4), heldBy(held))
		}
		ctx := auth.WithTestKey(context.Background(), &store.APIKey{ID: "k"})
		ctx = r.withPrefixBlocks(ctx, engines.ChatRequest{Model: "m"})
		ctx = withPrefixKeys(ctx, []string{"p1", "p2"})
		some := func() string { return cands[rnd.IntN(n)].key }
		if rnd.IntN(3) == 0 {
			r.rememberPrefix(ctx, "m", some())
		}
		if rnd.IntN(3) == 0 {
			r.rememberSticky(ctx, "m", some())
		}
		if rnd.IntN(3) == 0 {
			r.markSent(ctx, some())
		}

		// The order, the long way.
		r.mu.RLock()
		hits := r.blockCredits(ctx, cands, new([]blockHit))
		sent := r.sentLeadingLocked(prefixBlocksFrom(ctx), time.Now())
		rank, warm := map[string]candidateRank{}, false
		for i, c := range cands {
			sat, sc := r.candRank(c)
			if hits != nil {
				h := r.withSentLocked(hits[i], sent[c.key])
				sc -= h.credit
				warm = warm || h.kind != ""
			}
			rank[c.key] = candidateRank{sat, sc}
		}
		r.mu.RUnlock()
		order := slices.Clone(cands)
		slices.SortStableFunc(order, func(a, b candidate) int {
			switch {
			case rank[a.key].before(rank[b.key]):
				return -1
			case rank[b.key].before(rank[a.key]):
				return 1
			}
			return 0
		})
		want, kind := order[0].key, "load"
		usable := func(key string) bool { rk, ok := rank[key]; return ok && !rk.saturated }
		if pin := r.prefixPick(ctx, "m", usable); !warm && pin != "" {
			want, kind = pin, "prefix pin"
		}
		if pin := r.stickyPick(ctx, "m"); pin != "" && usable(pin) {
			want, kind = pin, "conversation pin"
		}
		kinds[kind]++

		best, _ := r.rankCandidates(ctx, "m", cands, nil)
		if cands[best].key != want {
			t.Fatalf("seed %d, trial %d: picked %s, the order says %s (%s); ranks %v", seed, trial, cands[best].key, want, kind, rank)
		}
	}
	if len(kinds) != 3 {
		t.Fatalf("the trials did not reach every rule: %v", kinds)
	}
}

// Candidates tied for first take turns, and only those.
func TestATieTakesTurns(t *testing.T) {
	r := New(nil, nil)
	cands := []candidate{workerCandidate("busy", false), workerCandidate("a", false), workerCandidate("busier", false), workerCandidate("b", false), workerCandidate("c", false)}
	r.inflight["busy"], r.inflight["busier"] = 1, 2
	got := ""
	for range 6 {
		best, _ := r.rankCandidates(context.Background(), "m", cands, &r.gangTurn)
		got += cands[best].key
	}
	if got != "abcabc" {
		t.Fatalf("turns %q, want abcabc", got)
	}
}

// A worker's siblings' median, read off one sorted list, is the median of the
// others.
func TestSiblingsMedian(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		xs := make([]float64, 1+rnd.IntN(8))
		for i := range xs {
			xs[i] = float64(rnd.IntN(5))
		}
		at := rnd.IntN(len(xs))
		own, others := xs[at], slices.Delete(slices.Clone(xs), at, at+1)
		sorted := slices.Clone(xs)
		slices.Sort(sorted)
		got, ok := siblingsMedian(sorted, own)
		if ok != (len(others) > 0) || ok && got != medianOf(others) {
			t.Fatalf("%v without %v: %v %v", xs, own, got, ok)
		}
	}
}

// A model with many workers is judged on a clock, not after every answer — and
// still finds its slow worker.
func TestALargeFleetIsJudgedOnAClock(t *testing.T) {
	r := New(nil, nil)
	r.SetSlowFactor(2)
	now := time.Now()
	for i := range slowJudgeAlways + 1 {
		for range slowWindow {
			r.noteServed("m", fmt.Sprintf("w%d", i), 100*time.Millisecond, 1000, 0, now)
		}
	}
	for range slowWindow {
		r.noteServed("m", "slow", 300*time.Millisecond, 1000, 0, now)
	}
	if ws := r.SlowWorkers(); len(ws) != 0 {
		t.Fatalf("judged again at the same moment: %+v", ws)
	}
	r.noteServed("m", "w0", 100*time.Millisecond, 1000, 0, now.Add(slowJudgeEvery))
	if ws := r.SlowWorkers(); len(ws) != 1 || ws[0].Key != "slow" || ws[0].Factor != 3 {
		t.Fatalf("slow workers %+v, want slow at 3", ws)
	}
}
