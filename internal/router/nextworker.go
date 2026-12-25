package router

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/store"
)

// A worker that has just gone away — its pod was moved, its machine died —
// keeps a fresh placement row until its heartbeat ages out. A GANG whose
// coordinator has gone is the same thing under its own key (skippedGang). A request picked
// for it cannot connect. The walk used to go on to the next fallback MODEL,
// so with no fallback configured the request failed although another worker
// was serving the same model: one lost request per worker move.
//
// An unreachable worker received nothing (engines.ErrUnreachable is a
// transport failure before any byte of an answer), and a worker whose stream
// broke before its first event (engines.ErrBrokeBeforeFirstEvent) sent the
// caller nothing, so asking another worker repeats nothing the caller saw.
// The failed node is set aside for this request — and, briefly, from new
// requests too (setAside: one heartbeat interval in the penalty box, whether
// or not the configured breaker is on) — and the same model is picked again.
// Each worker can be set aside once, so the
// walk ends; when none is left the pick says so and the fallback chain goes
// on as before. An answer from an engine, a refusal included, is never
// replayed elsewhere.

// pickState is what one request remembers between its picks: the workers it
// found unreachable, and the revision group it was assigned to per model. The
// second matters as much as the first: a re-pick that rolled the revision
// weights AGAIN handed the canary another chance on every retry, so while a
// removed worker lingered in the old group a 20 % canary served 36 %. A request
// is assigned to a group once; asking the next worker stays inside it (unless
// the group has no worker left — then its share goes to the rest, as always).
type pickState struct {
	mu       sync.Mutex
	skipped  map[string]bool
	revision map[string]int  // model → the revision group this request was assigned to
	gangless map[string]bool // model → a gang of it was passed over as skipped on the last pick
}

type pickStateKey struct{}

// withPickState gives the request its state. Chat and Embed call it once, before the walk.
func withPickState(ctx context.Context) context.Context {
	if _, ok := ctx.Value(pickStateKey{}).(*pickState); ok {
		return ctx
	}
	return context.WithValue(ctx, pickStateKey{}, &pickState{skipped: map[string]bool{}, revision: map[string]int{}, gangless: map[string]bool{}})
}

func pickStateOf(ctx context.Context) *pickState {
	st, _ := ctx.Value(pickStateKey{}).(*pickState)
	return st
}

// withoutSkipped drops the workers this request already found unreachable.
func withoutSkipped(ctx context.Context, workers []store.Placement) []store.Placement {
	st := pickStateOf(ctx)
	if st == nil {
		return workers
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.skipped) == 0 {
		return workers
	}
	kept := make([]store.Placement, 0, len(workers))
	for _, w := range workers {
		if !st.skipped[w.NodeID] {
			kept = append(kept, w)
		}
	}
	return kept
}

// assignedRevision is the group this request was already assigned to for the
// model (ok=false: not yet); assignRevision records the first choice.
func assignedRevision(ctx context.Context, model string) (int, bool) {
	st := pickStateOf(ctx)
	if st == nil {
		return 0, false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	rev, ok := st.revision[model]
	return rev, ok
}

func assignRevision(ctx context.Context, model string, rev int) {
	if st := pickStateOf(ctx); st != nil {
		st.mu.Lock()
		st.revision[model] = rev
		st.mu.Unlock()
	}
}

// errNoWorkerLeft is the pick's answer when every worker that takes requests
// for the model was already found unreachable by this request.
var errNoWorkerLeft = errors.New("no reachable worker left")

func noWorkerLeft(model string) error {
	return fmt.Errorf("%w for %s: every worker serving it was unreachable for this request", errNoWorkerLeft, model)
}

// tryNextWorker says whether a failed start on nodeID should be followed by
// another pick of the SAME model, and returns the context that sets the node
// aside. Only a remote worker qualifies: the local engine and a shard
// coordinator have no sibling to ask.
func (r *Router) tryNextWorker(ctx context.Context, nodeID string, err error) (context.Context, bool) {
	st := pickStateOf(ctx)
	// A gang is set aside by its key (shard:<model>:<gang>), the id the pick
	// accounts it under: a coordinator that could not be dialled — its node
	// died, a part went and llama-server with it — is the same case as a
	// worker that could not be, and a sibling gang serving the same model is
	// the same answer. Before this the walk stopped at the first gang and one
	// request in flight failed per lost part (design-partner cell, T8.7:
	// 59 of 60).
	if st == nil || !nothingAnswered(err) || nodeID == "" || nodeID == r.localNode {
		return ctx, false
	}
	skipWorker(ctx, nodeID)
	r.setAside(nodeID)
	return ctx, true
}

// skipWorker sets nodeID aside for this request only, so the next pick of the
// model chooses another worker; false when the request keeps no state.
func skipWorker(ctx context.Context, nodeID string) bool {
	st := pickStateOf(ctx)
	if st == nil {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	st.skipped[nodeID] = true
	return true
}

// stillServes says whether a worker picked earlier may still be sent a request
// for the model: its placement is ready and it takes new work. A retry asks
// it, because a move or a drain may have run while the request waited with
// nothing in flight.
//
// Ask AFTER incInflight. A move marks the placement first and reads the
// in-flight count second (scheduler.MoveModel), this counts first and reads the
// placement second, so whatever the interleaving one of the two sees the
// other: the request goes elsewhere, or the move waits for it.
//
// A gang is judged as the pick judges it (gangHead): one part drained, lost or
// torn down while the request waited takes the whole gang out of rotation.
//
// The local engine is never moved, and a store that cannot answer is no reason
// to leave a worker, so those are true. So is the penalty box: the request
// asked to retry THIS worker, and its own failure may be why it is in there.
func (r *Router) stillServes(ctx context.Context, model, nodeID string) bool {
	if r.store == nil || nodeID == "" || nodeID == r.localNode {
		return true
	}
	if isGangKey(nodeID) {
		shards, err := r.store.Shards().GetByModel(ctx, model)
		if err != nil {
			return true
		}
		id := strings.TrimPrefix(nodeID, gangKey(model, "")) // never split on ":": a model id may hold one
		_, ok := r.gangHead(ctx, store.GroupGangs(shards)[store.GangKey{Model: model, Gang: id}])
		return ok
	}
	ps, err := r.store.Placements().GetByModel(ctx, model)
	if err != nil {
		return true
	}
	if !slices.ContainsFunc(ps, func(p store.Placement) bool { return p.NodeID == nodeID }) {
		return false
	}
	n, err := r.store.Nodes().Get(ctx, nodeID)
	if err != nil {
		return true
	}
	ok, why := r.takesRequests(n, time.Now())
	return ok || why == "cooldown"
}

// nothingAnswered says whether a failed start produced no part of an answer:
// the worker could not be reached (engines.ErrUnreachable), or it answered
// and its stream broke before the first event
// (engines.ErrBrokeBeforeFirstEvent). Asking another worker repeats nothing
// the caller has seen.
func nothingAnswered(err error) bool {
	return errors.Is(err, engines.ErrUnreachable) || errors.Is(err, engines.ErrBrokeBeforeFirstEvent)
}

// skippedGang says whether this request already found the gang unreachable.
func skippedGang(ctx context.Context, key string) bool {
	st := pickStateOf(ctx)
	if st == nil {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.skipped[key]
}

// noteSkippedGang records that a routable gang of the model was passed over
// because this request had set it aside; skippedEveryGang reads it after a
// pick that found no gang, so "every gang unreachable" is told apart from
// "the model has no gang".
func noteSkippedGang(ctx context.Context, model string) {
	if st := pickStateOf(ctx); st != nil {
		st.mu.Lock()
		st.gangless[model] = true
		st.mu.Unlock()
	}
}

func skippedEveryGang(ctx context.Context, model string) bool {
	st := pickStateOf(ctx)
	if st == nil {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.gangless[model]
}
