package router

// The prefill/decode handoff (PLAN T16.9, feature pd_handoff). roles.go keeps
// generation off a prefill half; this is what puts the prefill half to work:
// for a request picked onto a DECODE worker, the leader first sends the
// prompt to a PREFILL worker of the same model as one non-streamed call with
// max_tokens 1 and kv_transfer_params {do_remote_decode: true}, then hands the
// kv_transfer_params that worker's engine answered with to the decode call,
// whose engine pulls the prompt's KV cache instead of computing it. Two plain
// calls on the OpenAI wire the leader already speaks; no engine API of ours.
//
// The decode worker is picked FIRST (pick, then its in-flight slot counted by
// the caller), and only then is the prompt prefilled: a request is never
// prefilled and parked waiting for a decoder.
//
// It never makes a request fail that would have been served unsplit. Anything
// that stands between the request and a correct split — no prefill worker
// taking requests, a repetition penalty in force (vLLM #63693: the decode
// answer differs from a complete server's), a penalty nobody can read, an
// engine whose handoff is not built, a prefill step that fails — sends the
// request to its decode worker WHOLE, which computes the prompt itself. Each
// such outcome is counted (opod_pd_handoff_total) with its reason.
//
// A split is not free: the request waits for a second engine and a KV copy. So
// the leader splits only a prompt the decode worker would have to compute at
// least splitRule.minTokens of, and only while a prefill worker has fewer than
// splitRule.maxPrefills prompts in progress (PLAN T16.14, feature
// pd_split_rule); a short, cached or badly timed prompt is served whole.
//
// A split that the decode engine served on a streamed call is timed on its
// pair (opod_pd_handoff_seconds{prefill,decode}, PLAN T28.13): the decode
// call's start to its first event, which is the KV pull plus the decode
// engine's slot wait and first token (chat.go, around the decode call). What
// the engine itself measured of the transfer arrives per worker in its load
// sample (leader/pdtransfer.go).

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/metrics"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/adminapi"
)

// prefillStep is what a vLLM prefill engine is asked for: compute the prompt,
// keep its blocks for a remote decoder, answer with where they are.
var prefillStep = json.RawMessage(`{"do_remote_decode":true,"do_remote_prefill":false,"remote_engine_id":null,"remote_block_ids":null,"remote_host":null,"remote_port":null}`)

// prefillTries is how many prefill workers one request asks before it is
// served unsplit.
const prefillTries = 2

// handoffEngines are the engines whose handoff the leader conducts: vLLM's
// NixlConnector, sequential (prefill, then decode). SGLang's runs both calls at
// once on a shared bootstrap room and is not built (PLAN T16.9).
var handoffEngines = map[string]bool{"vllm": true}

// samplingDefaultsTTL bounds how long a worker's answer is trusted. The key is
// the worker's boot id as well (a restarted worker is a new one, ADR-042), so
// this only covers a model reloaded inside one process.
const samplingDefaultsTTL = 10 * time.Minute

// samplingUnknownTTL is how long "the worker cannot say" is kept: briefly,
// because what makes it known arrives without restarting the worker — a
// rollout's prefetch writes the snapshot the worker reads (design-partner
// cell, 2026-10-26: an unknown cached for the full TTL kept a pair from
// splitting for ten minutes after its snapshot landed).
const samplingUnknownTTL = 30 * time.Second

// pairBackoff is how long a prefill/decode pair is not split onto after its
// decode step failed with the KV. A pair whose engines disagree — a prefill
// worker restarted onto its prefetched snapshot while the decode engine still
// runs the copy it pulled by name, so their NIXL compatibility hashes differ —
// fails every transfer, and without this each request would pay a prefill
// that is thrown away before it is served whole.
const pairBackoff = time.Minute

// splitRule is routing.splitMinTokens and splitMaxPrefills as applied, under
// Router.mu. The zero value means the defaults.
type splitRule struct{ minTokens, maxPrefills int }

// SetSplitRule applies routing.splitMinTokens and splitMaxPrefills; a value
// ≤ 0 is the default.
func (r *Router) SetSplitRule(minTokens, maxPrefills int) {
	r.mu.Lock()
	r.split = splitRule{minTokens, maxPrefills}
	r.mu.Unlock()
}

// splitLimits is the rule in force.
func (r *Router) splitLimits() (minTokens, maxPrefills int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	minTokens, maxPrefills = r.split.minTokens, r.split.maxPrefills
	if minTokens <= 0 {
		minTokens = adminapi.DefaultSplitMinTokens
	}
	if maxPrefills <= 0 {
		maxPrefills = adminapi.DefaultSplitMaxPrefills
	}
	return minTokens, maxPrefills
}

// tooLittleToSplit says why the prompt is not worth a prefill worker, or "":
// "short" when it is under the rule's length, "cached" when only what the
// decode worker already holds puts it there.
func (r *Router) tooLittleToSplit(ctx context.Context, decodeNode string, req engines.ChatRequest, minTokens int) string {
	if minTokens <= 1 || r.uncachedTokens(ctx, req, blocksNodeOf(ctx, decodeNode)) >= minTokens { // 1 is any length: the estimate rounds a few letters down to 0
		return ""
	}
	if r.uncachedTokens(ctx, req, "") >= minTokens {
		return "cached"
	}
	return "short"
}

// decodeRestAfter is how many different prefill workers' KV a decode worker
// may fail inside pairBackoff before no pair with it is tried: past that the
// fault is the decode worker's, and each further prefill worker would cost
// one more request a wasted prefill.
const decodeRestAfter = 2

// failingPairs remembers each pair's last failed transfer.
type failingPairs struct {
	mu sync.Mutex
	m  map[[2]string]time.Time
}

func (f *failingPairs) failed(prefill, decode string, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.m == nil {
		f.m = map[[2]string]time.Time{}
	}
	f.m[[2]string{prefill, decode}] = now
}

func (f *failingPairs) failing(prefill, decode string, now time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if at, ok := f.m[[2]string{prefill, decode}]; ok && now.Sub(at) < pairBackoff {
		return true
	}
	n := 0
	for pair, at := range f.m {
		if pair[1] == decode && now.Sub(at) < pairBackoff {
			n++
		}
	}
	return n >= decodeRestAfter
}

type samplingKey struct{ node, boot, model string }

type samplingEntry struct {
	known   bool
	penalty float64
	at      time.Time
}

// samplingCache is the leader's memory of each decode worker's model defaults.
type samplingCache struct {
	mu sync.Mutex
	m  map[samplingKey]samplingEntry
}

func (c *samplingCache) get(k samplingKey, now time.Time) (samplingEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[k]
	ttl := samplingDefaultsTTL
	if !e.known {
		ttl = samplingUnknownTTL
	}
	if !ok || now.Sub(e.at) > ttl {
		return samplingEntry{}, false
	}
	return e, true
}

func (c *samplingCache) put(k samplingKey, e samplingEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[samplingKey]samplingEntry{}
	}
	c.m[k] = e
}

// samplingDefaulter is a worker client that can ask for the served model's
// sampling defaults (openaicompat.Client.SamplingDefaults).
type samplingDefaulter interface {
	SamplingDefaults(ctx context.Context, model string) (known bool, repetitionPenalty float64, err error)
}

// prefillHandoff runs the prefill step for a request already picked onto
// decodeNode and returns the kv_transfer_params for its decode call and the
// prefill worker that computed them, or false when the request is to be
// served whole (the reason is counted).
func (r *Router) prefillHandoff(ctx context.Context, model, decodeNode string, req engines.ChatRequest) (json.RawMessage, string, bool) {
	// Most requests stop here, on one row: the scan of the model's workers below
	// is only for a pick that landed on a decode half.
	if n, err := r.store.Nodes().Get(ctx, decodeNode); err != nil || r.capsOf(n).role != "decode" {
		return nil, "", false // a complete server was picked: nothing to hand off
	}
	holders, err := r.store.Placements().Holders(ctx, model)
	if err != nil {
		return nil, "", false // no store, no roles: nothing to split by
	}
	workers := r.takingRequests(model, holders)
	at := slices.IndexFunc(workers, func(w worker) bool { return w.node.ID == decodeNode })
	if at < 0 {
		return nil, "", false // it stopped taking requests since the pick
	}
	dn := workers[at].node
	var prefill []worker
	failing := 0
	for _, w := range withoutSkipped(ctx, workers) {
		if w.caps.role == "prefill" {
			if r.pdFailing.failing(w.node.ID, decodeNode, time.Now()) {
				failing++
				continue
			}
			prefill = append(prefill, w)
		}
	}
	if len(prefill) == 0 {
		if failing > 0 {
			metrics.ObservePDHandoff("pair-failing")
			return nil, "", false
		}
		metrics.ObservePDHandoff("no-prefill")
		return nil, "", false
	}
	if !handoffEngines[r.capsOf(dn).engine] {
		metrics.ObservePDHandoff("engine")
		return nil, "", false
	}
	minTokens, maxPrefills := r.splitLimits()
	if why := r.tooLittleToSplit(ctx, decodeNode, req, minTokens); why != "" {
		metrics.ObservePDHandoff(why)
		return nil, "", false
	}
	if why := r.penaltyBlocksSplit(ctx, dn, model, req); why != "" {
		metrics.ObservePDHandoff(why)
		return nil, "", false
	}

	r.mu.RLock()
	type ranked struct {
		saturated bool
		score     float64
	}
	rank := make(map[string]ranked, len(prefill))
	for _, w := range prefill {
		sat, sc := r.loadRank(w.node.ID)
		rank[w.node.ID] = ranked{sat, sc}
	}
	prefill = slices.DeleteFunc(prefill, func(w worker) bool { return r.inflight[w.node.ID] >= maxPrefills })
	r.mu.RUnlock()
	if len(prefill) == 0 {
		metrics.ObservePDHandoff("prefill-busy")
		return nil, "", false
	}
	sort.SliceStable(prefill, func(i, j int) bool {
		a, b := rank[prefill[i].node.ID], rank[prefill[j].node.ID]
		if a.saturated != b.saturated {
			return !a.saturated
		}
		return a.score < b.score
	})

	step := req
	one := 1
	step.MaxTokens = &one
	step.Stream = false
	step.KVTransfer = prefillStep
	if _, set := req.Extra["max_completion_tokens"]; set {
		step.Extra = make(map[string]json.RawMessage, len(req.Extra))
		for k, v := range req.Extra {
			step.Extra[k] = v
		}
		step.Extra["max_completion_tokens"] = json.RawMessage("1")
	}
	for i, w := range prefill {
		if i == prefillTries {
			break
		}
		n := w.node
		eng := r.getOrCreateRemote(n.ID, n.Address, n.WorkerToken, w.caps.engine)
		once, ok := eng.(engines.OneShotChatter)
		if !ok {
			continue
		}
		r.incInflight(n.ID, model)
		// The prefill worker computes the whole uncached prompt: held for the
		// one-token step, released when it answers or fails (tokenweight.go).
		hold := r.holdPrefill(n.ID, r.dispatchTokens(ctx, n.ID, req))
		ans, err := once.ChatOnce(ctx, step)
		hold.Release()
		r.decInflight(n.ID, model)
		if err == nil && engines.HasJSON(ans.KVTransfer) {
			metrics.ObservePDHandoff("split")
			return ans.KVTransfer, n.ID, true
		}
		if r.log != nil {
			r.log.Warn("prefill step failed; trying the next prefill worker or serving whole", "model", model, "node", n.ID, "err", err, "kv_transfer_params", engines.HasJSON(ans.KVTransfer))
		}
	}
	metrics.ObservePDHandoff("prefill-failed")
	return nil, "", false
}

// penaltyBlocksSplit says why a request may not be split because of its
// repetition penalty, or "" when it may. The penalty in force is the
// request's own, else the decode worker's model default (generation_config),
// which only that worker can read. A penalty that is not exactly 1 — or one
// nobody can read — blocks the split: vLLM's decode answers differently after
// a remote prefill whenever a repetition penalty is on (vLLM #63693; PLAN
// T16.17), and an answer that differs from a complete server's is never
// served.
func (r *Router) penaltyBlocksSplit(ctx context.Context, dn *store.Node, model string, req engines.ChatRequest) string {
	if raw, set := req.Extra["repetition_penalty"]; set {
		p, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return "penalty-unknown"
		}
		if p != 1 {
			return "penalty"
		}
		return ""
	}
	key := samplingKey{node: dn.ID, boot: dn.BootID, model: model}
	e, ok := r.sampling.get(key, time.Now())
	if !ok {
		eng := r.getOrCreateRemote(dn.ID, dn.Address, dn.WorkerToken, r.capsOf(dn).engine)
		ask, can := eng.(samplingDefaulter)
		if !can {
			return "penalty-unknown"
		}
		known, penalty, err := ask.SamplingDefaults(ctx, model)
		if err != nil {
			return "penalty-unknown" // not cached: the next request asks again
		}
		e = samplingEntry{known: known, penalty: penalty, at: time.Now()}
		r.sampling.put(key, e)
	}
	switch {
	case !e.known:
		return "penalty-unknown"
	case e.penalty != 1:
		return "penalty"
	}
	return ""
}

// firstOfCall is firstEvent, stricter for the decode step of a split. An
// engine that cannot load the KV answers 200, may open the message, and only
// then says so inside the stream (vLLM 0.33: an InternalServerError event).
// Until something of the answer exists that is a step that failed, not one that
// started, and the caller of start serves the request whole. An event that
// carries nothing is passed over.
func firstOfCall(ctx context.Context, s <-chan engines.StreamEvent, call engines.ChatRequest) (*engines.StreamEvent, error) {
	for {
		ev, err := firstEvent(ctx, s)
		if err != nil || !engines.HasJSON(call.KVTransfer) {
			return ev, err
		}
		if ev.Err != nil {
			return nil, fmt.Errorf("decode step failed before its first token: %w", ev.Err)
		}
		if ev.Delta != "" || ev.Reasoning != "" || engines.HasJSON(ev.ToolCalls) || ev.Done {
			return ev, nil
		}
	}
}
