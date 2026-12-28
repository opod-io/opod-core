package leader

// Policy as a watched file (§13 item 2, v3 — P12-2): in managed mode the
// executor mounts the endpoint's policy snapshot beside the auth snapshot
// (/etc/opod-auth/policy.json, same Secret — the fallback key is a secret) and
// the leader applies it at runtime. The snapshot carries the three things
// a manager governs on the request path without being on it (ADR-001):
//
//   - routing.fallback: an OpenAI-compatible base URL (+ optional model and
//     bearer) the leader forwards to when it has NO serving capacity — the
//     honest 503 "waking" becomes a served answer from the fallback;
//   - logging.accessLog: whether the leader writes its per-request access
//     log line (noise control per endpoint);
//   - auth.maxSnapshotAgeSec: how old the AUTH snapshot may get before the
//     gateway refuses keyed traffic (ADR-085; authstale.go). 0 = fail-static;
//   - admission.holdMs / maxHeld: how long a request that finds no worker
//     slot waits for one before it is shed, and how many may wait (ADR-082,
//     ADR-091; admission.go). 0 = no wait when nothing can serve; a busy
//     endpoint's queue has no deadline then;
//   - admission.classes: one queue per request class, dispatched strictly in
//     class order and fairly per flow inside a class, each class capped at
//     its maxShare of the slots (ADR-086, ADR-091; admission_classes.go).
//     None = one class, standard, on the same gate;
//   - wake.noResumeInPlace: sleeping workers the leader's request wake must
//     not resume, because a manager gave their card away while they slept;
//     a request that finds only those is held by the admission hold instead
//     (PLAN T11.31; wakeonrequest.go);
//   - routing.cacheIsolation: whose requests may share an engine's prefix
//     cache — team, key or none (PLAN T26.8; cachesalt.go).
//
// No file → no-op: standalone `opod up` keeps its config behaviour. A bad
// file keeps the last good policy (never a half-applied one).

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opod-io/opod-core/internal/router"
	"github.com/opod-io/opod-core/pkg/adminapi"
)

const defaultPolicyPath = "/etc/opod-auth/policy.json"

// PolicySnapshot and its parts are the shared wire types (pkg/adminapi).
type (
	PolicySnapshot = adminapi.PolicySnapshot
	PolicyRouting  = adminapi.PolicyRouting
	PolicyLogging  = adminapi.PolicyLogging
	PolicyAuth     = adminapi.PolicyAuth
)

type policyFileState struct {
	mu       sync.Mutex
	present  bool
	revision string

	fallback  atomic.Pointer[PolicyRouting]
	accessLog atomic.Value // bool; unset = config default
	// maxAuthAgeSec is auth.maxSnapshotAgeSec; 0 = no bound. Read lock-free
	// by the gateway on every keyed request.
	maxAuthAgeSec atomic.Int64
	// noResume is wake.noResumeInPlace as a set: sleeping workers the
	// request wake must not resume (wakeonrequest.go). nil = none.
	noResume atomic.Pointer[map[string]bool]
}

// resumeWithheld reports whether the policy forbids resuming node in place.
func (p *policyFileState) resumeWithheld(node string) bool {
	m := p.noResume.Load()
	return m != nil && (*m)[node]
}

// fallbackRouting returns the active fallback target, or nil.
func (p *policyFileState) fallbackRouting() *PolicyRouting {
	r := p.fallback.Load()
	if r == nil || r.FallbackURL == "" {
		return nil
	}
	return r
}

// accessLogEnabled reports the per-endpoint access-log switch (default on).
func (p *policyFileState) accessLogEnabled() bool {
	v, ok := p.accessLog.Load().(bool)
	return !ok || v
}

// StartPolicyWatcher polls the policy file and applies it. Like the auth
// file it may appear after boot, so an absent file keeps the watcher
// running; OPOD_POLICY_FILE=off disables it.
func (s *Server) StartPolicyWatcher(ctx context.Context) {
	path := s.cfg.Env.PolicyFile
	if path == "" {
		path = defaultPolicyPath
	}
	if path == "off" {
		return
	}
	var lastMod time.Time
	load := func() {
		st, err := os.Stat(path)
		if err != nil || !st.ModTime().After(lastMod) {
			return
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return
		}
		var doc PolicySnapshot
		if err := json.Unmarshal(raw, &doc); err != nil {
			s.log.Warn("policy file unreadable — keeping last good policy", "path", path, "err", err)
			return
		}
		lastMod = st.ModTime()
		s.applyPolicySnapshot(&doc)
		s.applyRevisionWeights(doc.Routing.Revisions) // R15.17
	}
	load()
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				load()
			}
		}
	}()
}

// applyPolicySnapshot swaps the fallback target, the routing knobs, the
// admission gate and the access-log switch atomically (each is one pointer store); a request in
// flight finishes under the policy it started with. Idempotent.
func (s *Server) applyPolicySnapshot(doc *PolicySnapshot) {
	s.policy.mu.Lock()
	defer s.policy.mu.Unlock()
	r := doc.Routing
	r.FallbackURL = strings.TrimRight(strings.TrimSpace(r.FallbackURL), "/")
	r.FallbackURL = strings.TrimSuffix(r.FallbackURL, "/v1")
	s.policy.fallback.Store(&r)
	if s.router != nil {
		s.router.SetLoadAware(r.KVWeight, r.KVSaturationPct, r.PrefixAffinity)
		s.router.SetPrefixBlocks(r.PrefixBlockWeight, s.resolveBlocks, s.prefix.leading)
		s.router.SetPrefixDepth(r.PrefixDepthKiB)
		s.router.SetStickyTTL(s.stickyTTLFor(r.StickyTTLSeconds))
		s.loadRefreshMs.Store(int64(r.LoadRefreshMs))
		// Token-weighted in flight (T28.10): the block sizes let the estimate
		// take off the leading blocks a worker already holds.
		s.router.SetTokenWeight(r.TokenWeight, s.prefix.blockSizeOf)
		s.router.SetSplitRule(r.SplitMinTokens, r.SplitMaxPrefills) // prefill/decode, per request (T16.14)
		s.router.SetSlowFactor(r.SlowFactor)                        // per-worker latency outliers (T28.12)
		s.applySessionPolicy(r.Session)
		// Engine priority (T33.3): set per request from its class below.
		s.enginePriority.Store(strings.EqualFold(strings.TrimSpace(r.EngineScheduling), adminapi.EngineSchedulingPriority))
		if strings.EqualFold(strings.TrimSpace(r.PrefixBlockTier), adminapi.PrefixBlockTierCPULower) {
			s.router.SetPrefixBlockCPU(s.prefix.leadingAny)
		} else {
			s.router.SetPrefixBlockCPU(nil) // "" or gpu: the card alone
		}
	}
	isolation, known := s.setCacheIsolation(r.CacheIsolation)
	if !known {
		s.log.Warn("policy routing.cacheIsolation unknown — isolating per team", "value", r.CacheIsolation)
	}
	s.policy.maxAuthAgeSec.Store(int64(max(doc.Auth.MaxSnapshotAgeSec, 0)))
	marksChanged := s.applyWakeMarks(doc.Wake.NoResumeInPlace)
	s.admission.set(doc.Admission)
	if doc.Logging.AccessLog != nil {
		s.policy.accessLog.Store(*doc.Logging.AccessLog)
	} else {
		s.policy.accessLog.Store(true)
	}
	changed := !s.policy.present || s.policy.revision != doc.Revision || marksChanged
	s.policy.present = true
	s.policy.revision = doc.Revision
	if changed {
		s.log.Info("policy snapshot applied", "revision", doc.Revision,
			"fallback", r.FallbackURL != "", "accessLog", s.policy.accessLogEnabled(), "cacheIsolation", isolation,
			"stickyTtl", s.stickyTTLFor(r.StickyTTLSeconds))
		s.logEvent("policy.updated", doc.Revision, map[string]any{
			"fallback": r.FallbackURL != "", "accessLog": s.policy.accessLogEnabled()})
	}
}

// applyWakeMarks swaps in the sleeping workers the request wake must leave
// asleep (wake.noResumeInPlace) and reports whether the set changed — then it
// is recorded, so an operator reading the event stream sees why a request was
// held rather than served by an instant resume.
func (s *Server) applyWakeMarks(ids []string) bool {
	next := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id = strings.TrimSpace(id); id != "" {
			next[id] = true
		}
	}
	prev := s.policy.noResume.Load()
	if prev == nil && len(next) == 0 {
		return false
	}
	if prev != nil && maps.Equal(*prev, next) {
		return false
	}
	s.policy.noResume.Store(&next)
	marked := slices.Sorted(maps.Keys(next))
	s.log.Info("request wake: sleeping workers not to resume in place", "nodes", marked)
	s.logEvent("policy.wake_marks", strings.Join(marked, ","), map[string]any{"noResumeInPlace": marked})
	return true
}

// applyRevisionWeights hands policy.routing.revisions to the router (R15.17,
// feature routing_weights). Empty or absent turns the split off, which is every
// endpoint that is not mid-canary. (Until adminapi carried the field this
// re-parsed the raw snapshot; it is the shared type's now.)
func (s *Server) applyRevisionWeights(ws []adminapi.RevisionWeight) {
	if s.router == nil {
		return
	}
	out := make([]router.RevisionWeight, 0, len(ws))
	for _, w := range ws {
		out = append(out, router.RevisionWeight{Revision: w.Revision, Weight: w.Weight})
	}
	s.router.SetRevisionWeights(out)
}

// stickyTTLFor is the pin lifetime a policy's routing.stickyTtlSeconds asks
// for (feature sticky_ttl_policy): a positive value wins; 0 (or a negative
// one) is this leader's start value — OPOD_STICKY_SESSION_TTL_SECONDS or
// router.sticky_session_ttl_seconds — so a policy that says nothing, or
// stops saying it, changes nothing for a leader configured by hand.
func (s *Server) stickyTTLFor(policySeconds int) time.Duration {
	if policySeconds > 0 {
		return time.Duration(policySeconds) * time.Second
	}
	if s.cfg != nil && s.cfg.Router.StickySessionTTLSeconds > 0 {
		return time.Duration(s.cfg.Router.StickySessionTTLSeconds) * time.Second
	}
	return 0
}
