package leader

// Heal within the plan (§13 item 3), for gangs.
//
// A leader whose plan declares a gang can form that gang itself. Until this
// existed, forming one was only ever an admin call — POST /admin/v1/shards/create
// — so a gang that lost its parts came back only if something outside the
// leader noticed and asked again.
//
// What that cost, measured on the design-partner cell (2026-09-20, the P6
// drill): the manager was scaled to zero, the autoscaler parked a
// two-part gang, and one request woke it. Kubernetes restored both pods in
// twelve seconds and both parts registered as ready workers — and the endpoint
// then answered "waking" to every request for as long as it was watched,
// because nobody was left to form the gang. The same endpoint, with the
// manager running, recovered from the same state in 95 seconds. The autoscaler
// restores the WORKLOAD; without this loop nothing restores the GANG, and the
// headline promise of an autoscaler that survives a manager outage is
// false for every sharded endpoint.
//
// The leader already had everything it needed: the plan mounted at
// /etc/opod/plan.json carries the gang's id, its parts, its parallelism. It was
// read for the model id and the revision and otherwise ignored.
//
// The rule is deliberately narrow — this loop heals, it does not place:
//
//   - it acts only on a gang the PLAN declares, never one it invents;
//   - it acts only when that gang has NO parts at all. A gang missing one part
//     is a different problem (the part comes back, or the plan is re-applied);
//     re-creating the whole gang would take down the parts still serving;
//   - it acts only when enough free workers have registered, which is exactly
//     the state an autoscaler leaves behind when it wakes a parked gang;
//   - it waits out healAfter first, so a manager that is present and
//     doing its job wins the first race and this never fights it;
//   - after a heal that FAILED it backs off that gang — 15 s, then 30 s, then
//     60 s at most — so the manager wins every race after the first too. A
//     create holds the gang's guard for as long as it runs (16–50 s for a
//     coordinator that dies at start), the ticker had the next pass queued by
//     the time it returned, and without the back-off the next heal began a
//     millisecond after the last failed: on the design-partner cell
//     (2026-10-11) every one of a manager's 21 creates after a rollout was
//     refused gang_create_in_flight. The back-off resets when a heal
//     succeeds, when the gang is present again, and when the plan changes
//     that gang's shape (a rollout or a rollback is a new question);
//   - a heal that fails says so on the event stream (shard.heal_failed, with
//     the create's error.code and its reason), not only in the log — a
//     manager that cannot form the gang itself, because this loop holds the
//     guard, reads the leader's own verdict there;
//   - it GIVES UP after healMaxAttempts failed heals of the same gang shape:
//     the last shard.heal_failed carries final:true and the loop stops trying
//     that gang until it appears, the plan changes its shape, or the manager
//     parks it and later un-parks it (a gang that leaves the plan's active set
//     is asked about afresh when it comes back; a parked gang is not formed).
//     A plan revision alone does not reset it — the autoscaler writes one for
//     every scale. A heal that failed three times on the same parts would fail
//     a fourth, and each attempt starts processes on the cards; retrying for
//     ever only kept a card busy (design-partner cell, a two-vendor gang logged
//     "Gang heal failed" seven times). What gave up is the manager's to park;
//   - it does not choose WHERE parts run. Placement stayed with whoever renders
//     the pods; by the time this loop runs, the parts are already on the nodes
//     that were approved for them;
//   - it forms the gang in the PLAN's order, with the plan's head as the
//     coordinator, when the workers state their place (OPOD_GANG_PART, feature
//     gang_part_place, PLAN T33.15). A create with no nodes and no head left
//     both to the RAM order, but a tensor_split is positional and the head
//     holds the KV cache: on the design-partner cell (2026-12-07) a heal put the
//     coordinator on an 8 GB card with a 16 GB card's share and it ran out of
//     memory. A rank the scheduler placed states the node it runs on instead
//     ("<gang>/@<node>"), which is the plan's part on that node. When the
//     workers state places, the heal waits until every part has one, and
//     leaves the gang to the manager when the order cannot be known (a
//     tensor_split over parts with no place: "<gang>/*", or a node the plan
//     puts several parts on).

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/scheduler"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// healAfter is how long a plan-declared gang must be completely absent before
// the leader forms it. Long enough that a manager doing its job is never
// raced; short enough that an outage costs one window, not the outage.
const healAfter = 45 * time.Second

// healInterval is how often the loop looks.
const healInterval = 15 * time.Second

// After a heal fails, the same gang is not tried again for healBackoffBase,
// doubling on each further failure up to healBackoffMax. The base is one
// healInterval: the pass the ticker queued while the failed create ran is
// skipped, and a manager retrying every few seconds gets the guard in between.
const (
	healBackoffBase = 15 * time.Second
	healBackoffMax  = 60 * time.Second
	// healMaxAttempts is how many failed heals of one gang shape the loop
	// makes before it gives up on it (final:true).
	healMaxAttempts = 3
)

// healBackoffAfter is the wait after the n-th consecutive failed heal of a
// gang (n ≥ 1): 15 s, 30 s, 60 s, 60 s, …
func healBackoffAfter(n int) time.Duration {
	d := healBackoffBase
	for i := 1; i < n && d < healBackoffMax; i++ {
		d *= 2
	}
	return min(d, healBackoffMax)
}

// healState is what the loop carries between passes: each gang's absence
// clock and, for a gang whose heal failed, its back-off.
type healState struct {
	absent map[string]time.Time     // gang id → first pass it was seen with no parts
	failed map[string]healBackoffAt // gang id → back-off after a failed heal
	now    func() time.Time
}

// healBackoffAt is one gang's back-off: the shape that failed, how many times
// in a row, and the earliest time it may be tried again.
type healBackoffAt struct {
	spec      planGang
	failures  int
	notBefore time.Time
}

func newHealState() *healState {
	return &healState{absent: map[string]time.Time{}, failed: map[string]healBackoffAt{}, now: time.Now}
}

// admit drops the gangs still backing off after a failed heal, and the gangs
// the loop has given up on. A gang that is present again, whose shape in the
// plan is no longer the one that failed, or that left the plan's active set
// (the manager parked it, or removed it) loses its back-off — and a given-up
// gang is asked about afresh — here.
func (h *healState) admit(specs []planGang, held map[string]int, now time.Time) []planGang {
	active := map[string]bool{}
	for _, g := range specs {
		active[gangID(g)] = true
	}
	for id := range h.failed {
		if !active[id] {
			delete(h.failed, id)
		}
	}
	out := make([]planGang, 0, len(specs))
	for _, g := range specs {
		id := gangID(g)
		if b, ok := h.failed[id]; ok {
			switch {
			case held[id] > 0 || !reflect.DeepEqual(b.spec, g):
				delete(h.failed, id)
			case b.failures >= healMaxAttempts:
				continue // given up: the plan has to change, or the gang to appear
			case now.Before(b.notBefore):
				continue
			}
		}
		out = append(out, g)
	}
	return out
}

// failedHeal records one more failed heal of the gang: which attempt it was,
// whether it was the last (final), and how long the gang waits if not.
func (h *healState) failedHeal(g planGang, now time.Time) (attempt int, final bool, wait time.Duration) {
	id := gangID(g)
	b := h.failed[id]
	if !reflect.DeepEqual(b.spec, g) {
		b = healBackoffAt{spec: g}
	}
	b.failures++
	wait = healBackoffAfter(b.failures)
	b.notBefore = now.Add(wait)
	h.failed[id] = b
	return b.failures, b.failures >= healMaxAttempts, wait
}

// healed forgets the gang: it formed.
func (h *healState) healed(id string) {
	delete(h.absent, id)
	delete(h.failed, id)
}

// gangID is the gang's id as the store records it.
func gangID(g planGang) string {
	if g.ID == "" {
		return store.DefaultGangID
	}
	return g.ID
}

// planGang is a gang the plan declares, in the terms a create needs.
type planGang struct {
	ID      string
	Parts   int
	Head    int      // the index of the part the plan makes the head (0 unless the plan names one)
	Nodes   []string // each part's node in the plan, by index ("" = not named)
	TP      int
	PP      int
	Devices int
	Flags   map[string]string // the gang's engine knobs, reaching the coordinator (T14.26)
	Expert  bool              // an expert-parallel gang (shard_expert)
}

// gangs copies out the gangs the plan declares.
func (p *planFileState) gangSpecs() []planGang {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return append([]planGang(nil), p.gangs...)
}

// StartGangHealer runs the heal-within-plan loop for gangs. No plan file means
// no plan to heal within, and the loop never starts.
func (s *Server) StartGangHealer(ctx context.Context) {
	st := newHealState()
	go func() {
		t := time.NewTicker(healInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				s.healGangs(ctx, st)
			}
		}
	}()
}

// healGangs forms any plan-declared gang that has been entirely absent for
// healAfter, has the workers to run on and is not backing off after a failed
// heal. st carries each gang's clocks between ticks.
func (s *Server) healGangs(ctx context.Context, st *healState) {
	specs := s.plan.gangSpecs()
	if len(specs) == 0 || s.orch == nil {
		return
	}
	revision, model := s.plan.get()
	if model == "" || models.FindByID(s.cat, model) == nil {
		return
	}
	shards, err := s.store.Shards().GetByModel(ctx, model)
	if err != nil {
		return // the store is the truth here; a read that failed proves nothing
	}
	held := map[string]int{} // gang id → parts on record
	for _, sh := range shards {
		held[sh.Gang()]++
	}
	workers := s.freeWorkers(ctx, shards)
	free := len(workers)
	orders := map[string]gangOrder{}
	formable := func(g planGang) bool {
		o := orderGang(g, workers)
		orders[gangID(g)] = o
		if o.wait != "" {
			s.log.Debug("heal within the plan: not forming the gang yet", "model", model, "gang", gangID(g), "why", o.wait)
		}
		return o.wait == ""
	}
	g, id, ok := pickGangToHeal(st.admit(specs, held, st.now()), held, free, st.absent, st.now(), formable)
	if !ok {
		return
	}
	order := orders[id]
	s.log.Info("healing within the plan: forming the gang the plan declares",
		"model", model, "gang", id, "parts", g.Parts, "free_workers", free, "nodes", order.nodes, "head", order.head)
	req := CreateShardsRequest{ModelID: model, Shards: g.Parts, Gang: g.ID, TP: g.TP, PP: g.PP, Devices: g.Devices, Flags: g.Flags, Expert: g.Expert,
		Nodes: order.nodes, Head: order.head}
	if err := s.CreateShards(ctx, req); err != nil {
		if errors.Is(err, scheduler.ErrCreateInFlight) {
			// Somebody is already forming it — a manager doing its job,
			// which this loop exists to stand in for, not to race.
			s.log.Info("a create is already forming this gang — leaving it to finish", "model", model, "gang", id)
			return
		}
		if ctx.Err() != nil {
			return // the leader is shutting down; that is not the gang's failure
		}
		attempt, final, wait := st.failedHeal(g, st.now())
		code, reason := shardCreateFailure(err)
		data := map[string]any{
			"gang": id, "parts": g.Parts, "by": "plan", "revision": revision,
			"code": code, "reason": reason, "attempt": attempt, "final": final,
		}
		if final {
			s.log.Warn("heal within the plan failed for the last time — giving up on this gang until the plan changes",
				"model", model, "gang", id, "code", code, "attempts", attempt, "err", err)
		} else {
			data["retry_in_s"] = int(wait / time.Second)
			s.log.Warn("heal within the plan failed — backing off before trying again",
				"model", model, "gang", id, "code", code, "attempt", attempt, "retry_in", wait, "err", err)
		}
		s.record("shard.heal_failed", model, data)
		return
	}
	st.healed(id)
	s.record("shard.healed", model, map[string]any{"gang": id, "parts": g.Parts, "by": "plan"})
}

// pickGangToHeal is the whole decision: which plan-declared gang, if any, this
// leader should form right now. absent carries each gang's absence clock and is
// updated here — a gang seen absent for the first time starts its clock and is
// not formed on that pass.
//
// At most one gang per pass, because forming one changes who is free.
// formable (nil = every gang) says whether a gang whose time has come can be
// formed now; one that cannot keeps its absence clock and is asked again.
func pickGangToHeal(specs []planGang, held map[string]int, free int, absent map[string]time.Time, now time.Time, formable func(planGang) bool) (planGang, string, bool) {
	for _, g := range specs {
		id := gangID(g)
		if held[id] > 0 {
			// Present, in whole or in PART. A gang missing one part is not
			// this loop's business: re-creating it would take down the parts
			// still serving.
			delete(absent, id)
			continue
		}
		since, seen := absent[id]
		if !seen {
			absent[id] = now
			continue
		}
		if now.Sub(since) < healAfter {
			continue // a manager that is present forms it first
		}
		if free < g.Parts {
			continue // the parts are not here yet; nothing to form a gang over
		}
		if formable != nil && !formable(g) {
			continue
		}
		return g, id, true
	}
	return planGang{}, "", false
}

// freeWorkers counts the workers that could take a part right now: alive, not
// drained, and not already holding a part of some gang. The leader itself is
// never one (D4: a managed gang's coordinator is a worker rank).
func (s *Server) freeWorkers(ctx context.Context, shards []store.Shard) []store.Node {
	nodes, err := s.store.Nodes().List(ctx)
	if err != nil {
		return nil
	}
	taken := map[string]bool{}
	for _, sh := range shards {
		taken[sh.NodeID] = true
	}
	maxAge, now := s.heartbeatMaxAge(), time.Now()
	var out []store.Node
	for _, n := range nodes {
		if n.ID == "local" || taken[n.ID] || !n.TakesNewWork(maxAge, now) {
			continue
		}
		out = append(out, n)
	}
	return out
}

// gangOrder is how a heal names a gang's parts: nodes in the order the
// manager's create would send them (the head first, then the parts by their
// place in the plan), and the head. Both empty = the workers state no place,
// and the create leaves the order to the scheduler, as it always did. wait
// says why the gang cannot be formed now.
type gangOrder struct {
	nodes []string
	head  string
	wait  string
}

// partOnNode is the index of the one part the plan puts on node, or
// GangPartAny when it puts none or several there (the node alone does not say
// which part a worker is).
func partOnNode(g planGang, node string) int {
	idx := nodeapi.GangPartAny
	for i, n := range g.Nodes {
		if n != node {
			continue
		}
		if idx != nodeapi.GangPartAny {
			return nodeapi.GangPartAny
		}
		idx = i
	}
	return idx
}

// orderGang reads the places the free workers state for g (OPOD_GANG_PART).
func orderGang(g planGang, workers []store.Node) gangOrder {
	id := gangID(g)
	placed := map[int]string{} // index in the plan's gang → node id
	var unplaced []string      // parts of g with no fixed place ("<gang>/*")
	for _, w := range workers {
		caps, err := nodeapi.DecodeHardware(w.HardwareJSON)
		if err != nil || caps.GangPart == "" {
			continue
		}
		gang, idx, node, ok := nodeapi.ParseGangPart(caps.GangPart)
		if !ok {
			continue
		}
		if node != "" {
			idx = partOnNode(g, node)
		}
		if gang == "" {
			gang = store.DefaultGangID
		}
		if gang != id {
			continue
		}
		switch {
		case idx == nodeapi.GangPartAny:
			unplaced = append(unplaced, w.ID)
		case idx >= g.Parts:
			return gangOrder{wait: fmt.Sprintf("worker %s states place %d of a %d-part gang: it was rendered for another plan", w.ID, idx, g.Parts)}
		case placed[idx] != "":
			return gangOrder{wait: fmt.Sprintf("workers %s and %s both state place %d", placed[idx], w.ID, idx)}
		default:
			placed[idx] = w.ID
		}
	}
	stated := len(placed) + len(unplaced)
	if stated == 0 {
		return gangOrder{} // no worker states a place: the manager is older than the field
	}
	if stated != g.Parts {
		return gangOrder{wait: fmt.Sprintf("%d of %d parts state their place: waiting for the rest", stated, g.Parts)}
	}
	head := placed[g.Head]
	if head == "" {
		return gangOrder{wait: fmt.Sprintf("no worker states the head's place (%d)", g.Head)}
	}
	if len(unplaced) > 0 && strings.TrimSpace(g.Flags["tensor_split"]) != "" {
		return gangOrder{wait: "the gang splits its tensors by position and some parts have no fixed place: the manager knows their order"}
	}
	nodes := []string{head}
	for i := 0; i < g.Parts; i++ {
		if n := placed[i]; n != "" && i != g.Head {
			nodes = append(nodes, n)
		}
	}
	sort.Strings(unplaced)
	nodes = append(nodes, unplaced...)
	return gangOrder{nodes: nodes, head: head}
}
