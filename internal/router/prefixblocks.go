package router

// Routing by the prefix cache a worker actually holds (feature
// "kv_block_events").
//
// The prefix pin in load.go remembers which worker LAST SERVED a prefix. It
// cannot know whether that worker's cache still holds the blocks — evicted
// under load, gone with a restart — and it cannot see a second worker that
// has the same prefix warm. Engines that publish cache events let the leader
// keep an index of the blocks each worker holds (leader/prefixindex.go); this
// file is where a request is scored against it.
//
//   score(worker) = load score − blockWeight × leading blocks of the request
//                   that the worker holds
//
// "Leading" because a prefix cache is a chain: block 3 is only a hit when
// blocks 1 and 2 were, so the count stops at the first block a worker lacks.
// The weight arrives in the policy snapshot like kvWeight does; 0 is off. A
// saturated worker still sorts behind every worker with headroom — a cache
// hit is not worth a queue — and when no candidate holds any of the request's
// blocks the prefix pin decides, as it did before.
//
// A worker whose engine keeps a PEER tier (feature "kv_peer_hits", ADR-089)
// can fetch blocks a sibling's tier holds instead of computing them, so a hit
// has three kinds, scored in that order:
//
//   local  the worker's own leading blocks          blockWeight each
//   peer   the further leading blocks the best
//          sibling with a peer tier holds           blockWeight × peerBlockShare each
//   none                                            nothing
//
// A peer hit is real but slower than a local one — the blocks still cross
// the network — so it is credited at a fraction, which is what lets load
// outweigh affinity: a busy worker holding the prefix no longer beats an idle
// sibling that can fetch it. Only workers that BOTH state a peer tier share
// blocks; with no peer tier among the candidates the score is exactly the
// local one, block for block.

import (
	"context"
	"encoding/json"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"
)

// KVTierPeer is the Capabilities.KVTier a worker registers when its engine's
// KV cache tier is shared with its siblings (OPOD_KV_TIER=peer).
const KVTierPeer = "peer"

// peerBlockShare is what a block fetched from a sibling's tier is worth
// against one the worker holds itself. A fixed half until a measured TTFT with
// the peer tier on and off says better: below 1 so a local hit outranks a
// peer hit at equal load, above 0 so a peer hit outranks a cold worker.
const peerBlockShare = 0.5

// cpuBlockShare is what a block in the worker's own host-memory tier is worth
// against one on its card, under routing.prefixBlockTier cpu-lower. Measured
// on vLLM (PLAN T24.56, a 1.5B model, ≈ 2 470-token prompts): a CPU-tier hit
// saved 0.94–0.96 of what a card hit saves over a miss; 0.8 keeps a margin
// until a larger model is measured.
const cpuBlockShare = 0.8

// Hit kinds (blockHit.kind).
const (
	hitLocal = "local"
	hitPeer  = "peer"
	hitCPU   = "cpu"
)

// BlockResolver answers the chain of block hashes for a request's prompt, or
// nil when it cannot (no tokenizer reachable, nothing indexed for the model).
type BlockResolver func(ctx context.Context, req engines.ChatRequest) []string

// BlockHolder answers how many LEADING hashes of the chain nodeID holds.
type BlockHolder func(nodeID string, hashes []string) int

// SetPrefixBlocks wires the block index into the picker. weight ≤ 0, or
// either function nil, turns block scoring off.
func (r *Router) SetPrefixBlocks(weight float64, resolve BlockResolver, held BlockHolder) {
	r.mu.Lock()
	if weight < 0 {
		weight = 0
	}
	r.blockWeight, r.blockResolve, r.blockHeld = weight, resolve, held
	r.mu.Unlock()
}

// SetPrefixBlockCPU credits the leading blocks a worker holds in its
// host-memory tier beyond its card's at cpuBlockShare (routing.prefixBlockTier
// cpu-lower). nil = the card alone, the default.
func (r *Router) SetPrefixBlockCPU(held BlockHolder) {
	r.mu.Lock()
	r.blockHeldCPU = held
	r.mu.Unlock()
}

// PrefixBlockCPU reports whether the CPU tier is credited (cpu-lower).
func (r *Router) PrefixBlockCPU() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.blockHeldCPU != nil
}

// PrefixBlockWeight reports the applied weight (for /admin/v1 and tests).
func (r *Router) PrefixBlockWeight() float64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.blockWeight
}

type prefixBlocksCtx struct{}

// withPrefixBlocks resolves the request's block chain once, before any pick,
// and carries it for every pick this request makes (a retry on another worker
// scores against the same chain).
func (r *Router) withPrefixBlocks(ctx context.Context, req engines.ChatRequest) context.Context {
	r.mu.RLock()
	weight, resolve := r.blockWeight, r.blockResolve
	r.mu.RUnlock()
	if weight <= 0 || resolve == nil {
		return ctx
	}
	if hashes := resolve(ctx, req); len(hashes) > 0 {
		return context.WithValue(ctx, prefixBlocksCtx{}, hashes)
	}
	return ctx
}

func prefixBlocksFrom(ctx context.Context) []string {
	h, _ := ctx.Value(prefixBlocksCtx{}).([]string)
	return h
}

// blockCredit is what the block index takes off one worker's score for this
// request, and how many blocks that was, with no sibling to fetch from: the
// local half of blockCredits. Caller holds r.mu (read).
func (r *Router) blockCredit(ctx context.Context, nodeID string) (credit float64, blocks int) {
	hits := r.blockCredits(ctx, []candidate{workerCandidate(nodeID, false)}, new([]blockHit))
	if hits == nil {
		return 0, 0
	}
	return hits[0].credit, hits[0].blocks
}

// blockHit is one candidate's credit against the request's block chain, and
// which kind of hit earned it ("" = none).
type blockHit struct {
	credit float64
	blocks int // the candidate's own leading blocks
	cpu    int // further leading blocks its own host-memory tier holds (cpu-lower)
	peer   int // further leading blocks a sibling's peer tier holds for it
	kind   string
}

// blockCredits scores every candidate against the request's chain, with the
// peer view: a candidate that states a peer tier is credited, beyond its own
// blocks, for the further leading blocks the best OTHER peer candidate holds.
// One hit per candidate, in their order, written in buf. Caller holds r.mu (read). nil when
// block scoring is off or the request has no chain.
func (r *Router) blockCredits(ctx context.Context, cands []candidate, buf *[]blockHit) []blockHit {
	if r.blockWeight <= 0 || r.blockHeld == nil {
		return nil
	}
	hashes := prefixBlocksFrom(ctx)
	if len(hashes) == 0 {
		return nil
	}
	*buf = sized(*buf, len(cands))
	out := *buf
	// The two longest chains among peer candidates: a candidate's best
	// sibling is the first unless that is itself.
	var best, second int
	bestAt := -1
	for i, c := range cands {
		if c.blocks == "" {
			continue
		}
		n := r.blockHeld(c.blocks, hashes)
		out[i].blocks = n
		if r.blockHeldCPU != nil {
			out[i].cpu = max(0, r.blockHeldCPU(c.blocks, hashes)-n)
		}
		if !c.peer {
			continue
		}
		switch {
		case n > best:
			second, best, bestAt = best, n, i
		case n > second:
			second = n
		}
	}
	for i, c := range cands {
		h := &out[i]
		if c.peer && c.blocks != "" {
			sib := best
			if i == bestAt {
				sib = second
			}
			h.peer = max(0, sib-h.blocks)
		}
		h.credit = r.blockWeight * (float64(h.blocks) + cpuBlockShare*float64(h.cpu) + peerBlockShare*float64(h.peer))
		switch {
		case h.blocks > 0:
			h.kind = hitLocal
		case h.cpu > 0:
			h.kind = hitCPU
		case h.peer > 0:
			h.kind = hitPeer
		}
	}
	return out
}

// kvTierOf reads the KV cache tier a worker registered (capabilities JSON,
// field KVTier); "" = VRAM only, or a worker that predates the field.
func kvTierOf(n *store.Node) string {
	if n == nil || n.HardwareJSON == "" {
		return ""
	}
	var caps struct {
		KVTier string `json:"KVTier"`
	}
	if json.Unmarshal([]byte(n.HardwareJSON), &caps) != nil {
		return ""
	}
	return caps.KVTier
}
