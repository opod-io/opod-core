package router

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkRankEightWorkers is the per-pick cost of the shared ranking over
// eight workers with a pulled load sample each, the path every request takes
// (T28.10, T28.12: the token ledger and the slow penalty are read here).
func BenchmarkRankEightWorkers(b *testing.B) {
	r := New(nil, nil)
	sampled := time.Now()
	r.SetLoadSource(func(string) (LoadSignal, bool) {
		return LoadSignal{QueueDepth: 1, KVUsedPct: 40, SampledAt: sampled}, true
	})
	r.SetLoadAware(1, 95, false)
	cands := make([]candidate, 8)
	for i := range cands {
		cands[i] = workerCandidate(fmt.Sprintf("w%d", i), false)
		r.incInflight(cands[i].key, "m")
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.rankCandidates(ctx, "m", cands, nil)
	}
}

// BenchmarkRankThousands is the same over a large fleet that reports its
// cache blocks, with a full ring of recent sends (T28.23).
func BenchmarkRankThousands(b *testing.B) {
	r := New(nil, nil)
	sampled := time.Now()
	r.SetLoadSource(func(string) (LoadSignal, bool) {
		return LoadSignal{QueueDepth: 1, KVUsedPct: 40, SampledAt: sampled}, true
	})
	r.SetLoadAware(1, 95, true)
	r.SetSlotSource(func(string) (int, bool) { return 256, true })
	r.SetPrefixBlocks(0.1, nil, func(string, []string) int { return 0 })
	cands := make([]candidate, 2000)
	for i := range cands {
		cands[i] = workerCandidate(fmt.Sprintf("w%d", i), false)
	}
	ctx := context.WithValue(context.Background(), prefixBlocksCtx{}, make([]string, 400))
	for i := range sentMarksMax {
		r.markSent(ctx, cands[i%len(cands)].key)
	}
	for i := range r.sentMarks {
		r.sentMarks[i].at = time.Now().Add(time.Hour)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		r.rankCandidates(ctx, "m", cands, nil)
	}
}
