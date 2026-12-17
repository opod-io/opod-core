// Package router picks a backing engine for each inference request based on
// model placements across the cluster. It implements the engines.Engine
// interface so the rest of the codebase doesn't need to know whether a
// request is served locally or proxied to a worker.
//
// Selection policy:
//
//  1. If the local engine has the model loaded, use local (lowest latency).
//  2. Otherwise look up all worker nodes that have the model loaded.
//  3. Among those, pick the one with the fewest in-flight requests.
//  4. If no node has the model, fall through to local — the local engine
//     will return a "model not found" error which surfaces correctly.
//
// Remote engines reuse the vLLM driver (workers expose an OpenAI-compatible
// surface, just like vLLM/MLX). Engines are cached per node so we don't
// rebuild them on every request.
package router

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// tracer is package-scoped so spans created here all carry the same
// instrumentation-library name; the global TracerProvider (set in
// internal/leader/tracing.go) decides whether they're exported
// or no-op'd.
var tracer trace.Tracer = otel.Tracer("github.com/opod-io/opod-core/internal/router")

// FallbackChains carries the per-class fallback lists for a single
// primary model. Generic is the catalog's `fallback:`; the typed lists
// (ContextLength, ContentPolicy) come from `fallback_on_*:`. An empty
// typed list means "use Generic" — operators only fill the typed list
// when they want a class-specific target.
type FallbackChains struct {
	Generic       []string
	ContextLength []string
	ContentPolicy []string
}

// PickFor returns the chain that matches the given ErrorClass, falling
// back to Generic when the typed list is empty (the common case for
// most catalog entries).
func (c FallbackChains) PickFor(class ErrorClass) []string {
	switch class {
	case ClassContextLength:
		if len(c.ContextLength) > 0 {
			return c.ContextLength
		}
	case ClassContentPolicy:
		if len(c.ContentPolicy) > 0 {
			return c.ContentPolicy
		}
	}
	return c.Generic
}

// FallbackResolver returns the per-class fallback chains for a primary
// model. An empty FallbackChains value means "no fallback" — Router
// behaves exactly as it did before this hook existed. Typically backed
// by a closure over the catalog's `fallback*:` fields.
type FallbackResolver func(modelID string) FallbackChains

// Router implements engines.Engine by dispatching to either the local engine
// or a remote worker engine based on cluster placements.
type Router struct {
	// gangTurn breaks a tie between equally loaded gangs by taking turns.
	gangTurn atomic.Uint64
	// onSetAside, when set, hears each worker set aside (SetOnSetAside, T28.16).
	onSetAside atomic.Pointer[func(nodeID string)]

	local     engines.Engine
	store     store.Store
	localNode string // node id used for "local" placements (typically "local")

	// log emits structured fallback / pick events. Defaults to slog.Default()
	// when SetLogger isn't called; tests can swap in a discard logger.
	log *slog.Logger

	// heartbeatMaxAge declares how stale a worker's last heartbeat can be
	// before pick() refuses to route to it. 0 means "no check" (legacy).
	// Set via SetHeartbeatMaxAge.
	heartbeatMaxAge time.Duration

	// rev splits traffic between plan revisions (R15.17). Zero value = off.
	rev revisionRouting

	// engineDown answers "has this worker said its engine is gone?" — the
	// worker's own last word, which is the only word there is: the leader sees
	// a heartbeat and Kubernetes sees a container that is Running (T11.2).
	// Returns the reason, or "" for a worker that has said no such thing. nil
	// (the default, and every unit test) = the check is off.
	engineDown func(nodeID string) string

	// FallbackResolver is optional. When set, Chat / Embed will retry the
	// request against each fallback model in order on retriable errors
	// (anything Engine.Chat returns synchronously). Set via
	// router.SetFallbackResolver after construction.
	fallback FallbackResolver

	// localResolve maps a CATALOG model id to the LOCAL engine's native name
	// (e.g. ollama: "llama-3.2-1b" -> "llama3.2:1b"). The router routes by
	// catalog id because placements are catalog-keyed, so the native-name
	// translation must happen at DISPATCH and ONLY for the local engine —
	// remote workers receive the catalog id and resolve it against their own
	// engine. nil = identity (pass the catalog id through unchanged). Without
	// this, resolving to native BEFORE routing made pick() query placements by
	// the native name and never match a worker → fell through to local → 404.
	localResolve func(string) string

	// latency tracks per-model rolling p95 latency and (when the threshold
	// is non-zero) preempts a slow primary by trying a faster fallback
	// first. Always non-nil after New(); the threshold defaults to 0
	// (disabled — latencies are still recorded for traces / future
	// metrics, but no reordering). Also feeds `sort: latency|throughput`.
	latency *latencyStats

	// Placement cooldown ("penalty box"): a worker node that errors
	// `placementAllowedFails` times in a row is parked for
	// `placementCooldownDur` so pick() skips it instead of routing
	// fresh requests to a flaky engine. Per-node, in-memory only;
	// reset on leader restart (the next request will re-prove the
	// node). Cooldown applies only to remote workers; the local
	// engine never enters cooldown (a flaky local engine is a
	// different operational problem).
	placementAllowedFails int
	placementCooldownDur  time.Duration

	// Sticky sessions: when stickyTTL > 0 the router pins a
	// (user_id, model) tuple to the worker that served its previous
	// successful request, so multi-turn chats reuse the same node's
	// KV cache. The entry refreshes on each successful pick and
	// expires after stickyTTL of inactivity. Bypassed for requests
	// with no user_id (`auth.KeyFrom(ctx) == nil` — typically dev
	// mode without keys) and for the synthetic `auto` model id (the
	// effective resolved model may change between turns). Atomic
	// nanoseconds: a policy snapshot sets it live (feature
	// sticky_ttl_policy) while requests read it.
	stickyTTL atomic.Int64

	// Hedging: when > 1 the router can fire a single request to
	// hedgeReplicas least-loaded workers concurrently and return
	// whichever responds first. Opt-in per request (via
	// Overrides.Hedge). 0 / 1 disables. Hard-capped at MaxHedgeReplicas
	// in the setter.
	hedgeReplicas int

	mu          sync.RWMutex
	inflight    map[string]int            // node_id → live request count
	inflightDim map[string]int            // node_id + "|" + model → live request count (drain waits)
	sent        map[string][]time.Time    // node_id → when its recent requests were sent (load.go: sent since the sample)
	remotes     map[string]engines.Engine // node_id → cached remote engine
	// remoteAt is the address each cached engine was built for (T28.16): a
	// worker re-created under its pinned node id comes back at a new pod
	// address, and a client keyed by the id alone dialled the dead one for
	// good — a front door, which never sees the leader's re-register, did for
	// minutes after a roll. Created on first use.
	remoteAt    map[string]string
	cooldowns   map[string]time.Time   // node_id → time the node leaves the penalty box
	failures    map[string]int         // node_id → consecutive recent failures
	stickiness  map[string]stickyEntry // user_id|model → pinned node + expiry
	staleWarned map[string]bool        // node_id → its current stale episode was logged once
	caps        map[string]nodeCaps    // node_id → its capabilities blob parsed once (nodecaps.go)

	// stickyInserts counts rememberSticky calls so the map can be swept
	// of expired entries opportunistically (every stickySweepEvery-th
	// insert, or whenever the map outgrows stickySweepThreshold).
	// Stickiness otherwise only deletes lazily in stickyPick, which
	// never fires for one-shot users — the map would grow unboundedly.
	stickyInserts int

	// Load-aware choice (load.go, R9.4): the workers' own engine samples,
	// the policy's weights, and the prefix-affinity pins.
	loadSource      LoadSource
	slotSource      SlotSource
	kvWeight        float64
	kvSaturationPct int
	prefixAffinity  bool
	// Block scoring (prefixblocks.go, feature "kv_block_events").
	blockWeight  float64
	blockResolve BlockResolver
	blockHeld    BlockHolder
	// blockHeldCPU, when set (policy routing.prefixBlockTier cpu-lower,
	// feature kv_cpu_tier_hits), answers the leading blocks a worker holds on
	// its card OR in its host-memory tier; nil = the card alone.
	blockHeldCPU BlockHolder
	// sent is the ring of what this router just sent (sentmarks.go, ADR-130
	// §3), credited like reported blocks for sentMarkTTL.
	sentMarks     []sentMark
	sentNext      int
	prefixPins    map[string]stickyEntry // prefix hash|model → pinned node + expiry
	prefixInserts int
	// prefixDepthKiB is how deep a prompt's prefix is matched (policy
	// routing.prefixDepthKiB, load.go); 0 = DefaultPrefixDepthKiB.
	prefixDepthKiB int
	// sampling: each decode worker's model defaults, for the handoff's
	// penalty rule (pdhandoff.go).
	sampling samplingCache
	// pdFailing: prefill/decode pairs whose last transfer failed (pdhandoff.go).
	pdFailing failingPairs
	// Token-weighted in-flight (tokenweight.go, T28.10): routing.tokenWeight,
	// the block size a worker reports, and per router key the uncached prompt
	// tokens of its requests that have not yet produced a first event.
	tokenWeight float64
	blockSizeOf func(nodeID string) int
	prefill     map[string]int
	// Per-worker latency outliers (slow.go, T28.12).
	slow slowTracker
}

// stickySweepEvery and stickySweepThreshold tune the opportunistic
// expired-entry sweep in rememberSticky. The sweep is O(map) under the
// write lock, so it runs at most once per stickySweepEvery inserts —
// unless the map has already grown past stickySweepThreshold, in which
// case it runs on every insert until expiry brings it back down.
const (
	stickySweepEvery     = 256
	stickySweepThreshold = 4096
)

// stickyEntry is one row of the per-(user_id, model) pin table.
type stickyEntry struct {
	NodeID    string
	ExpiresAt time.Time
}

// New constructs a Router that wraps the local engine and consults the store
// for placements + node info.
func New(local engines.Engine, st store.Store) *Router {
	return &Router{
		local:       local,
		store:       st,
		localNode:   "local",
		log:         slog.Default(),
		inflight:    make(map[string]int),
		inflightDim: make(map[string]int),
		sent:        make(map[string][]time.Time),
		remotes:     make(map[string]engines.Engine),
		cooldowns:   make(map[string]time.Time),
		failures:    make(map[string]int),
		stickiness:  make(map[string]stickyEntry),
		staleWarned: make(map[string]bool),
		latency:     newLatencyStats(LatencyConfig{}),
		prefill:     make(map[string]int),
	}
}

// MaxHedgeReplicas caps the per-request fan-out so a misconfigured
// client can't burn 50× the engine cost in one call. Three is enough
// to cut tail latency without the cost getting silly.
const MaxHedgeReplicas = 3

// The plain Set* methods below (hedging, the placement breaker, the heartbeat
// age, the logger, the resolvers, the latency config) write fields that pick()
// reads without a lock: call them while the router is built, before it serves
// (leader.NewServer, the gateway role's setup). A setting that changes while
// serving is an atomic (SetStickyTTL, for the policy file) or takes r.mu
// (SetEngineDown); a new one of those follows that pattern (PLAN T10.32).

// SetHedgeReplicas enables request hedging. When a request opts in
// via Overrides.Hedge the router fires the call to the top-N
// least-loaded workers concurrently and returns whichever responds
// first; the losers' contexts are cancelled.
//
// n ≤ 1 disables hedging entirely. Values above MaxHedgeReplicas are
// silently clamped.
func (r *Router) SetHedgeReplicas(n int) {
	if n <= 1 {
		r.hedgeReplicas = 0
		return
	}
	if n > MaxHedgeReplicas {
		n = MaxHedgeReplicas
	}
	r.hedgeReplicas = n
}

// SetStickyTTL turns on per-(user_id, model) session stickiness with
// the given TTL. The router prefers the previously-picked worker for
// each tuple until the TTL elapses without activity, so multi-turn
// chats reuse the same node's KV cache.
//
// 0 (default) disables the feature — pick() behaves exactly as before.
// Recommended range: 60s–600s. Too low and the cache benefit
// disappears between turns; too high and load can stay lopsided after
// a session ends.
func (r *Router) SetStickyTTL(d time.Duration) {
	if d >= 0 {
		r.stickyTTL.Store(int64(d))
	}
}

// StickyTTL is the pin lifetime the router applies now.
func (r *Router) StickyTTL() time.Duration { return time.Duration(r.stickyTTL.Load()) }

// SetPlacementCooldown configures the per-node circuit-breaker. After
// `allowedFails` consecutive engine errors from the same worker, pick()
// skips the node for `cooldown` before retrying. A single success after
// cooldown expires resets the counter.
//
// Both values must be > 0 to enable the feature. Either zero (the
// default) disables it — pick() behaves exactly as before.
func (r *Router) SetPlacementCooldown(allowedFails int, cooldown time.Duration) {
	if allowedFails < 0 || cooldown < 0 {
		return
	}
	r.placementAllowedFails = allowedFails
	r.placementCooldownDur = cooldown
}

// SetLogger swaps in a structured logger for fallback + pick events.
// Defaults to slog.Default() if never called.
func (r *Router) SetLogger(l *slog.Logger) {
	if l != nil {
		r.log = l
	}
}

// SetHeartbeatMaxAge causes pick() to refuse to dispatch to a worker
// whose last heartbeat is older than `d`. 0 (default) disables the check.
// Useful for catching dead workers before the engine call timeout fires.
func (r *Router) SetHeartbeatMaxAge(d time.Duration) {
	if d >= 0 {
		r.heartbeatMaxAge = d
	}
}

// SetEngineDown installs the "this worker's engine is gone" source (T11.2).
// The leader sets it from the engine state each worker reports; nil disables
// the check, which is what a router built without a leader gets.
func (r *Router) SetEngineDown(f func(nodeID string) string) {
	r.mu.Lock()
	r.engineDown = f
	r.mu.Unlock()
}

// engineDownWhy is the reason this worker cannot take work, or "".
func (r *Router) engineDownWhy(nodeID string) string {
	r.mu.RLock()
	f := r.engineDown
	r.mu.RUnlock()
	if f == nil {
		return ""
	}
	return f(nodeID)
}

// SetFallbackResolver wires a fallback chain provider into the router.
// Callers typically pass a closure over the catalog; nil disables fallback.
// SetLocalResolver installs the catalog-id → local-engine-native-name mapping
// used at dispatch when the router picks the local engine. Set from the API
// handler's ResolveModel so the router can route by catalog id yet still hand
// the local engine a name it understands.
func (r *Router) SetLocalResolver(f func(string) string) { r.localResolve = f }

func (r *Router) SetFallbackResolver(f FallbackResolver) {
	r.fallback = f
}

// SetLatencyConfig configures latency-aware fallback (Bet #1). With a
// non-zero P95Threshold, when a primary model's recent p95 latency
// exceeds the threshold, the router walks the catalog fallback chain
// for a faster candidate to try FIRST. Original primary stays in the
// chain so a fast-but-degraded fallback isn't a permanent demotion.
func (r *Router) SetLatencyConfig(cfg LatencyConfig) {
	r.latency = newLatencyStats(cfg)
}

// resolveChain returns [primary, ...generic fallback]. Kept for the
// existing call paths (tests, latency reorder) that want a pre-built
// list. For class-aware routing the call sites use chainsFor + PickFor
// after classifying the primary's failure.
//
// When no resolver is set or the model has no fallback entry, returns
// just [primary]. The chain is bounded by its candidate list.
func (r *Router) resolveChain(model string) []string {
	chains := r.chainsFor(model)
	return buildChain(model, chains.Generic)
}

// chainsFor returns the typed fallback chains for `model`. A zero
// FallbackChains value (no resolver configured / no chain declared) is
// returned as-is.
func (r *Router) chainsFor(model string) FallbackChains {
	if r.fallback == nil {
		return FallbackChains{}
	}
	return r.fallback(model)
}

func buildChain(primary string, fb []string) []string {
	if len(fb) == 0 {
		return []string{primary}
	}
	out := make([]string, 0, len(fb)+1)
	out = append(out, primary)
	out = append(out, fb...)
	return out
}

// Name reports the underlying local engine name so /readyz and logs stay
// useful in single-node deployments.
func (r *Router) Name() string { return r.local.Name() }

// Endpoint reports the local engine endpoint.
func (r *Router) Endpoint() string { return r.local.Endpoint() }

// Health checks the local engine (workers' health is checked separately via
// the heartbeat loop).
func (r *Router) Health(ctx context.Context) error { return r.local.Health(ctx) }

// List returns the local engine's model list. (Cluster-wide listing happens
// via the placements store and the admin API.)
func (r *Router) List(ctx context.Context) ([]string, error) { return r.local.List(ctx) }

// Pull, Delete operate on the local engine. Workers are pulled-to via their
// own `opod model add` invocations.
func (r *Router) Pull(ctx context.Context, modelID string, onProgress func(string, int64, int64)) error {
	return r.local.Pull(ctx, modelID, onProgress)
}

func (r *Router) Delete(ctx context.Context, modelID string) error {
	return r.local.Delete(ctx, modelID)
}

// Unload forwards to the local engine. Cluster-wide unload (every remote
// holding a shard) isn't implemented yet — sharded models already tear
// down via the orchestrator's process-stop path on the workers.
func (r *Router) Unload(ctx context.Context, modelID string) error {
	return r.local.Unload(ctx, modelID)
}

// Embed dispatches an embedding request, with optional fallback. Tries the
// primary model first; on retriable error, walks the fallback chain in
// order. If every candidate fails, returns the PRIMARY's error since that's
// what the operator actually asked for.
//
// Per-request overrides (router.WithOverrides on the ctx) take precedence
// over the catalog chain: a non-empty Overrides.Fallbacks replaces the
// catalog chain entirely, and Overrides.NumRetries wraps each attempt in
// an exponential-backoff loop before advancing to the next candidate.
