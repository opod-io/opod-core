package leader

// NodeService (E1): the node lifecycle — register, heartbeat (placements +
// load + sleep state), drain, remove — as plain methods with typed errors.
// The HTTP handlers in nodes.go only decode, call, and encode; tests can
// drive the rules without a request.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/metrics"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

var (
	// ErrNodeBoundToOtherKey: a node-scope key presented an id another key owns.
	ErrNodeBoundToOtherKey = errors.New("bound to a different key")
	// ErrUnknownNode: heartbeat / drain for an id the leader has never seen.
	ErrUnknownNode = errors.New("unknown node — register first")
	// ErrLeaderNotDrainable: the leader's own "local" row. The router serves
	// from the local engine before it looks at any worker, so a drain there
	// would be a state nothing honours.
	ErrLeaderNotDrainable = errors.New("the leader's own node cannot be drained — unload its models or stop the leader instead")
)

// RegisterRequest is the worker's registration body.
type RegisterRequest struct {
	ID           string `json:"id"`
	Hostname     string `json:"hostname"`
	OS           string `json:"os"`
	Arch         string `json:"arch"`
	RAMGB        int    `json:"ram_gb"`
	Address      string `json:"address"`
	HardwareJSON string `json:"hardware_json"`
	BootID       string `json:"boot_id"` // the worker process (R10.1); "" = a worker that predates the field
}

// HeartbeatRequest is the worker's periodic ping.
type HeartbeatRequest struct {
	ID           string              `json:"id"`
	LoadedModels []string            `json:"loaded_models"`
	Load         *engines.EngineLoad `json:"load"`     // optional engine load sample (build item 14)
	Sleeping     bool                `json:"sleeping"` // sleep tier (build item 13): the engine sleeps, its placements are not routable
	BootID       string              `json:"boot_id"`  // the worker process (R10.1)
	// ResidentModels: which of LoadedModels are in the engine's memory right
	// now, from an engine that keeps installed models and loads on request
	// (Ollama). nil = the worker did not say, and everything loaded is taken
	// as resident; an empty list = nothing is in memory.
	ResidentModels *[]string `json:"resident_models"`
	// Engine (feature "engine_liveness") is what the worker's engine PROCESS is
	// doing, as the worker sees it — the only party that can say. A pod can be
	// Running while the engine inside it crash-loops, and to everything
	// counting workers that pod is capacity. nil = an older worker, or one
	// that launched no engine of ours: no statement, never "healthy".
	Engine *nodeapi.EngineState `json:"engine"`
	// KVBlocks (feature "kv_block_events"): what changed in the engine's
	// prefix cache since the previous heartbeat, as block hashes only.
	KVBlocks *nodeapi.KVBlocks `json:"kv_blocks"`
	// Slots (feature "slot_admission", ADR-091): how many requests the
	// engine serves at once; 0 = it cannot say (ungoverned).
	Slots int `json:"slots"`
}

// Caller is who is calling: admin keys pass every binding; a node key owns
// the ids it registered first; a verified certificate is the node it names.
type Caller struct {
	Admin bool
	KeyID string
	// Cert: a verified worker certificate names the node of this request
	// (R9.6). The handlers refuse a certificate naming another id before the
	// service is called (checkNodeCertMatches), so here it means "this node".
	Cert bool
}

// boundToCertificate is the binding of a node a certificate registered. Every
// key id starts with "k_" (auth.Generate, the snapshot's k_cp_), so no key
// matches it.
const boundToCertificate = "certificate"

// mayActAs is the one identity rule of the join path (PLAN T24.33):
//   - an admin key acts as any node;
//   - a certificate acts as the node it names, whatever bound it before — it
//     is the stronger identity (ADR-073), and the auth snapshot that turns
//     certificates on can arrive after a worker's token has bound its id;
//   - a key acts as a node no one bound, or one its own key bound;
//   - a key never acts as a node a certificate bound, while this leader checks
//     certificates. With mTLS off nothing can present one, so the mark
//     protects nothing and the node's token takes it back.
func (s *Server) mayActAs(c Caller, bound string) bool {
	switch {
	case c.Admin, c.Cert, bound == "":
		return true
	case bound == boundToCertificate:
		return s.nodeMTLS().Mode == auth.MTLSOff
	}
	return c.KeyID == bound
}

// bindingOf is what a registration binds the node to.
func bindingOf(c Caller, existing *store.Node) string {
	switch {
	case c.Cert:
		return boundToCertificate
	case existing != nil && existing.BoundKeyID != "" && c.Admin:
		return existing.BoundKeyID // an admin re-register never re-owns the node
	}
	return c.KeyID
}

// errBoundTo is the refusal for a caller mayActAs turned away.
func errBoundTo(bound string) error {
	if bound == boundToCertificate {
		return fmt.Errorf("%w: it registered with a worker certificate, and only that certificate (or an admin) acts as it", ErrNodeBoundToOtherKey)
	}
	return ErrNodeBoundToOtherKey
}

// Register upserts the node row. First-use binding: the key that first
// registers a node id owns it; a node-scope key presenting a different id
// is refused, so one leaked node token cannot impersonate every node. A
// certificate binds the node to itself (mayActAs).
// bearer is the presented token, kept on the row so the leader can call the
// worker back (trusted network; HMAC signs the calls).
func (s *Server) RegisterNode(ctx context.Context, req RegisterRequest, caller Caller, bearer string) (store.Node, error) {
	existing, err := s.store.Nodes().Get(ctx, req.ID)
	if err != nil {
		return store.Node{}, err
	}
	if existing != nil && !s.mayActAs(caller, existing.BoundKeyID) {
		return store.Node{}, errBoundTo(existing.BoundKeyID)
	}
	boundKeyID := bindingOf(caller, existing)
	n := store.Node{
		ID: req.ID, Hostname: req.Hostname, OS: req.OS, Arch: req.Arch, RAMGB: req.RAMGB, Address: req.Address,
		WorkerToken: bearer, BoundKeyID: boundKeyID, HardwareJSON: req.HardwareJSON, LastHeartbeat: time.Now(), State: store.NodeStateReady,
		BootID: req.BootID,
	}
	if existing != nil && existing.Draining() {
		// A drain is the operator's word about the node id, not about one
		// process: a worker that restarts and registers again stays out of
		// rotation until it is undrained.
		n.State = store.NodeStateDraining
	}
	if err := s.store.Nodes().Upsert(ctx, n); err != nil {
		return store.Node{}, err
	}
	if existing != nil && (existing.Address != n.Address || existing.WorkerToken != n.WorkerToken) {
		// The router's client for this id was built from the previous
		// registration; a node that moved or re-keyed must be dialled where
		// it is now (router.ForgetRemote).
		s.router.ForgetRemote(n.ID)
	}
	if existing != nil {
		switch incarnation(existing.BootID, req.BootID) {
		case incarnationNew:
			// A different process behind the same node id (R10.1): every row
			// keyed to the old one is gone with it — no process-list answer
			// needed.
			s.reincarnated(ctx, n, existing.BootID)
		case incarnationUnknown:
			// A worker that predates boot ids: what was recorded as running
			// on it is checked against its own process list on the next
			// heartbeat (its agent is listening by then).
			s.reconcileNodes.Store(n.ID, whyRegisteredAgain)
		}
	}
	s.rebuild.joined(time.Now())
	s.record("node.registered", n.ID, map[string]any{"hostname": n.Hostname, "address": n.Address, "again": existing != nil, "boot_id": n.BootID})
	s.capacityChanged()
	return n, nil
}

// incarnation compares the boot id a row holds with the one a request
// carries.
type incarnationKind int

const (
	incarnationSame    incarnationKind = iota // the same process
	incarnationNew                            // both known, different: a new process
	incarnationUnknown                        // a side has no boot id (a worker from before the field): only a process-list check can tell
)

func incarnation(recorded, presented string) incarnationKind {
	switch {
	case recorded != "" && presented != "" && recorded != presented:
		return incarnationNew
	case recorded == "" || presented == "":
		return incarnationUnknown
	}
	return incarnationSame
}

// reincarnated drops what the leader recorded on a node's previous process:
// its placements now (the new process reports its own on the next
// heartbeat) and every shard group with a part on it — the part's process
// died with the old incarnation, and a row that still read "ready" would
// route a coordinator that no longer answers. The stop calls of the shard
// teardown go to the workers off the request path.
func (s *Server) reincarnated(ctx context.Context, n store.Node, previous string) {
	if err := s.store.Placements().ReplaceForNode(ctx, n.ID, nil); err != nil {
		s.log.Warn("placements of the previous incarnation not cleared", "node", n.ID, "err", err)
	}
	s.record("node.reincarnated", n.ID, map[string]any{"boot_id": n.BootID, "previous": previous})
	if s.orch == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		removed, err := s.orch.RemoveShardsOn(ctx, n.ID)
		if err != nil {
			s.log.Warn("shard rows of the previous incarnation not removed — the process-list check retries on the next heartbeat", "node", n.ID, "err", err)
			s.reconcileNodes.Store(n.ID, whyRegisteredAgain)
			return
		}
		for _, g := range removed {
			s.log.Warn("gang removed: its part died with the worker's previous incarnation", "model", g.Model, "gang", g.Gang, "node", n.ID)
			s.record("shard.stale", g.Model, map[string]any{"node": n.ID, "gang": g.Gang, "reason": "worker process changed (boot id); the recorded part is gone"})
		}
		if len(removed) > 0 {
			s.capacityChanged()
		}
	}()
}

// Why a node's shard rows are checked against its process list.
const (
	whyRegisteredAgain = "worker registered again; the recorded process is not running"
	whyPartProcessDown = "the worker reports its part's process down; the recorded process is not running"
)

// reconcileShardsOn runs the orchestrator's stale-part check for a node, off
// the heartbeat's path: one that registered again (see RegisterNode), or one
// whose heartbeat says a process of its stopped or is crash-looping
// (partProcessDown). why is what the journal says when a gang goes.
func (s *Server) reconcileShardsOn(n store.Node, why string) {
	if s.orch == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	removed, err := s.orch.ReconcileNode(ctx, n)
	if err != nil {
		s.log.Warn("stale shard check failed — will retry on the next heartbeat", "node", n.ID, "err", err)
		s.reconcileNodes.Store(n.ID, why)
		return
	}
	for _, g := range removed {
		s.log.Warn("gang removed: a part's recorded process is not running", "model", g.Model, "gang", g.Gang, "node", n.ID, "why", why)
		s.record("shard.stale", g.Model, map[string]any{"node": n.ID, "gang": g.Gang, "reason": why})
	}
	if len(removed) > 0 {
		s.capacityChanged()
	}
}

// partProcessDown: a worker's engine report that may mean a gang part's process
// will not come back — stopped for good, or crash-looping (which is also how a
// process whose supervisor ran out of restarts reads). The report does not
// decide anything: it only asks the stale-part check, which reads the worker's
// own process list and removes a gang only when its recorded part is not
// running. A part that restarted and is up again is running, and stays.
func partProcessDown(state string) bool {
	return state == nodeapi.EngineStopped || state == nodeapi.EngineCrashLooping
}

// HeartbeatNode refreshes liveness, keeps the engine's load sample, and
// reconciles the node's placements with what the worker reports loaded —
// engine-native names mapped back to catalog ids, one row per (node,
// model), status "sleeping" while the engine sleeps. Residency changes are
// recorded as model.loaded / model.unloaded.
//
// A heartbeat whose loaded_models is null carries no report and changes no
// row (below). A heartbeat reports residency, not routability: a placement the leader
// marked draining (Placements().SetStatus) stays draining for as long as the
// worker keeps reporting the model (ReplaceForNode carries the mark), and
// goes like any other row when the model leaves the report.
func (s *Server) HeartbeatNode(ctx context.Context, req HeartbeatRequest, caller Caller) error {
	n, err := s.store.Nodes().Get(ctx, req.ID)
	if err != nil {
		return err
	}
	if n == nil {
		return ErrUnknownNode
	}
	if !s.mayActAs(caller, n.BoundKeyID) {
		return errBoundTo(n.BoundKeyID)
	}
	before := s.capacityOf(ctx, req.ID)
	// A gang part whose process is down leaves its gang's rows "ready" until
	// something checks — the router stops sending to it (engineGoneWhy), but the
	// heal sees a gang that is present and never forms it again, and a manager
	// reading the rows sees a serving gang (T22.4, design-partner cell
	// 2026-10-18: a part that could not start again left its gang refusing
	// every request for good). So the report's arrival asks the stale-part
	// check, once per change of state rather than on every heartbeat.
	partDown := false
	if req.Engine != nil {
		prevSample, had := s.nodeEngine.Load(req.ID)
		same := had && prevSample.(nodeEngineSample).State == req.Engine.State
		s.nodeEngine.Store(req.ID, nodeEngineSample{EngineState: *req.Engine, at: time.Now(), repeated: same})
		changed := !same
		partDown = changed && partProcessDown(req.Engine.State)
	}
	if req.Load != nil {
		s.nodeLoad.Store(req.ID, nodeLoadSample{EngineLoad: *req.Load, at: time.Now()})
	}
	s.noteSlots(req.ID, req.Slots) // ADR-091: none = ungoverned from now on
	if incarnation(n.BootID, req.BootID) == incarnationNew {
		s.prefix.forget(req.ID) // a new process holds a new cache
	}
	s.prefix.apply(req.ID, req.KVBlocks)
	// The process behind the id changed between heartbeats (a container
	// restarted in place: same pod, same address — the case no address
	// heuristic catches). R10.1.
	previous, reincarnation := n.BootID, incarnation(n.BootID, req.BootID) == incarnationNew
	if reincarnation || (n.BootID == "" && req.BootID != "") {
		n.BootID = req.BootID // a row from before the field adopts the process it now names
	}
	// A targeted write, never the row read above: a drain (or undrain) that
	// lands between that read and this write must not be undone by it. It
	// comes before the teardown, as in RegisterNode: the teardown reads the
	// node row to tell a worker replaced since it started, and a boot id
	// written after it started read as exactly that, so its stop was skipped
	// by timing (PLAN T10.37).
	if err := s.store.Nodes().Heartbeat(ctx, n.ID, time.Now(), n.BootID); err != nil {
		return err
	}
	if reincarnation {
		s.reincarnated(ctx, *n, previous)
	}
	if v, again := s.reconcileNodes.LoadAndDelete(req.ID); again {
		why, _ := v.(string)
		if why == "" {
			why = whyRegisteredAgain
		}
		go s.reconcileShardsOn(*n, why)
	} else if partDown {
		go s.reconcileShardsOn(*n, whyPartProcessDown)
	}
	// Whatever this heartbeat changes — a lost worker alive again, an engine
	// reporting again, a placement now ready — held requests look again once
	// every row below is written (admission.go). Most change nothing, and then
	// the pools keep their counts: with one signal per heartbeat, thousands of
	// workers had every pool counted again hundreds of times a second.
	defer func() {
		if s.capacityOf(ctx, req.ID).equal(before) {
			s.recheckWaiting()
		} else {
			s.capacityChanged()
		}
	}()
	// A NULL loaded_models is "no report": the worker's engine did not answer
	// it in time, so this heartbeat says the worker is alive and nothing about
	// what it serves. The node's rows are left exactly as they are — statuses,
	// the leader's draining and released marks, cold flags — because replacing
	// them with nothing would delete the marks and the next real report would
	// recreate the rows `ready`: one slow engine tick would put a draining
	// source back in rotation. An EMPTY list still means "nothing is loaded"
	// and clears the rows. A worker whose engine never answers again does not
	// keep routable rows for ever: the row records since when
	// (EngineSilentSince) and the one live rule takes the node out of rotation
	// past its bound (store.Node.WhyNoNewWork), marks untouched.
	gangPart, coordinates := s.gangPartsOn(ctx, req.ID)
	// A node that runs a gang's part, and not its coordinator, serves nothing
	// of its own: what it answers for is the part, and the part's process is
	// judged by the engine state above (partProcessDown, reconcileShardsOn).
	// Its worker's engine report says nothing about the part. Once an SGLang
	// group forms, every rank but 0 binds a dummy health server on the engine
	// port, which answers the worker's model list with an error; the "no
	// report" that followed took the node out of rotation, and with it the
	// whole gang, 30 s after the gang began to serve (design-partner cell,
	// 2026-11-07). Such a node's report is read as "nothing loaded".
	if req.LoadedModels == nil && len(gangPart) > 0 && !coordinates {
		req.LoadedModels = []string{}
	}
	reported := req.LoadedModels != nil
	if reported != n.EngineSilentSince.IsZero() { // only a change is written
		if err := s.store.Nodes().NoteEngineReport(ctx, n.ID, reported, time.Now()); err != nil {
			s.log.Warn("engine report state not recorded", "node", n.ID, "err", err)
		}
	}
	// The journal says when the silence took the node out of rotation, once,
	// and when a report brought it back — not every slow tick.
	if !reported {
		if n.EngineSilent(s.heartbeatMaxAge(), time.Now()) {
			if _, told := s.engineSilentTold.LoadOrStore(n.ID, struct{}{}); !told {
				s.record("node.engine_silent", n.ID, map[string]any{"since": n.EngineSilentSince.UTC().Format(time.RFC3339)})
			}
		}
		return nil
	}
	if _, told := s.engineSilentTold.LoadAndDelete(n.ID); told {
		s.record("node.engine_reporting", n.ID, map[string]any{"silent_for_s": int(time.Since(n.EngineSilentSince).Seconds())})
	}
	status := "ready"
	if req.Sleeping {
		status = PlacementSleeping
	}
	var resident map[string]bool // nil = not reported
	if req.ResidentModels != nil {
		resident = make(map[string]bool, len(*req.ResidentModels))
		for _, m := range *req.ResidentModels {
			resident[s.catalogIDForNative(m)] = true
		}
	}
	placements := make([]store.Placement, 0, len(req.LoadedModels))
	seen := make(map[string]bool, len(req.LoadedModels))
	for _, m := range req.LoadedModels {
		id := s.catalogIDForNative(m)
		if seen[id] || gangPart[id] {
			continue
		}
		seen[id] = true
		// Installed and not in memory is still a routable row — the engine loads
		// it on the first request — but it holds no memory (Placement.Cold).
		placements = append(placements, store.Placement{NodeID: req.ID, ModelID: id, Status: status, LastSeen: time.Now(),
			Cold: resident != nil && !resident[id]})
	}
	prev := map[string]bool{}
	if old, err := s.store.Placements().GetByNode(ctx, req.ID); err == nil {
		for _, p := range old {
			prev[p.ModelID] = true
		}
	}
	if err := s.store.Placements().ReplaceForNode(ctx, req.ID, placements); err != nil {
		s.log.Warn("placements replace failed", "node", req.ID, "err", err)
		return nil // liveness was refreshed; the next heartbeat retries the rows
	}
	cur := map[string]bool{}
	for _, p := range placements {
		cur[p.ModelID] = true
		if !prev[p.ModelID] {
			s.record("model.loaded", p.ModelID, map[string]any{"node": req.ID})
		}
	}
	if len(cur) > 0 {
		s.servedBefore.Store(req.ID, cur) // kept through the empty reports of an engine restart
	}
	for m := range prev {
		if !cur[m] {
			s.record("model.unloaded", m, map[string]any{"node": req.ID})
		}
	}
	return nil
}

// gangPartsOn is the models node runs a part of a gang of, and whether one of
// those parts is a coordinator (the process that serves the gang's API).
//
// A gang's parts hold no placement row: the router reaches them through the gang's
// coordinator row (servableGangNodes says the same). But the worker that runs
// an SGLang gang's rank 0 finds the head on its own engine port and reports the
// model as loaded, and a row from that report is a second, ungated way in: in
// the seconds between the head answering and its coordinator row turning ready
// (gangready.go) the router fell through to it, a request got 502, and /readyz
// read 200 for a gang that did not serve (design-partner cell, 2026-11-07).
// A failed read keeps the report whole: it proves nothing about the node.
func (s *Server) gangPartsOn(ctx context.Context, node string) (models map[string]bool, coordinates bool) {
	shards, err := s.store.Shards().GetByNode(ctx, node)
	if err != nil {
		return nil, false
	}
	for _, sh := range shards {
		if models == nil {
			models = map[string]bool{}
		}
		models[sh.ModelID] = true
		coordinates = coordinates || sh.Role == "coordinator"
	}
	return models, coordinates
}

// DrainNode takes the node out of rotation: the router stops choosing it for
// new requests (router/pick.go) and the shard pickers stop placing
// parts on it; what is in flight on it finishes. The state survives
// heartbeats and a re-register; UndrainNode is the only way back.
func (s *Server) DrainNode(ctx context.Context, id string) error {
	if id == "local" {
		return ErrLeaderNotDrainable
	}
	return s.setNodeState(ctx, id, store.NodeStateDraining, "node.drained")
}

// UndrainNode puts a drained node back in rotation. The router reads the
// state on every pick, so the next request may already land on it.
func (s *Server) UndrainNode(ctx context.Context, id string) error {
	return s.setNodeState(ctx, id, store.NodeStateReady, "node.undrained")
}

func (s *Server) setNodeState(ctx context.Context, id, state, event string) error {
	found, err := s.store.Nodes().SetState(ctx, id, state)
	if err != nil {
		return err
	}
	if !found {
		return ErrUnknownNode
	}
	s.record(event, id, nil)
	s.capacityChanged() // an undrain adds the node's slots back to its pools; a drain takes them out
	return nil
}

// RemoveNode forgets the node, its placements and the router's cached
// engine for it, so in-flight routing stops picking it immediately.
func (s *Server) RemoveNode(ctx context.Context, id string) error {
	return s.removeNode(ctx, id, "node.removed", nil)
}

// removeNode is RemoveNode recording event: an operator's removal and the
// sweep's forgetting of a worker that went silent are different facts on the
// event stream, even though they do the same thing (T25.10).
func (s *Server) removeNode(ctx context.Context, id, event string, data map[string]any) error {
	if err := s.store.Nodes().Delete(ctx, id); err != nil {
		return err
	}
	if ps, _ := s.store.Placements().GetByNode(ctx, id); ps != nil {
		for _, p := range ps {
			_ = s.store.Placements().Delete(ctx, p.NodeID, p.ModelID)
		}
	}
	s.forgetNode(ctx, id)
	if s.orch != nil {
		// A gang create forming a part on the node cannot finish on it: end
		// it now with the reason, and free its guard for the next create.
		s.orch.EndFormationsOn(id)
	}
	s.capacityChanged() // its slots leave every pool (ADR-091)
	s.record(event, id, data)
	return nil
}

// forgetNode drops everything the leader holds in memory about a node that
// no longer exists: its load and engine samples, its pending reconcile and
// engine-silence marks, the drivers and samples of any gang it coordinated,
// and the router's per-node state. Every one of these is a cache of a fact
// the store held, so forgetting cannot lose anything — and without it the
// maps grew by one entry per node id for the leader's whole life, a whole
// cloned http.Transport each in the case of gangEng (PLAN T15.4). RemoveNode
// is the one caller, for an operator's DELETE and for forgetDeadNodes' sweep
// of workers that stopped heartbeating; a node that comes back reuses its id
// and simply repopulates.
func (s *Server) forgetNode(ctx context.Context, id string) {
	s.nodeLoad.Delete(id)
	s.pull.forget(id)
	s.noteSlots(id, 0)
	s.prefix.forget(id)
	s.nodeEngine.Delete(id)
	s.reconcileNodes.Delete(id)
	s.engineSilentTold.Delete(id)
	s.servedBefore.Delete(id)
	if shards, err := s.store.Shards().List(ctx); err == nil {
		for _, sh := range shards {
			if sh.NodeID == id {
				s.forgetGang(sh.ID)
			}
		}
	}
	s.router.InvalidateNode(id)
	metrics.ForgetNode(id)
}

// forgetDeadNodes removes every worker whose last heartbeat is older than
// after (T25.10). A replaced worker pod never says goodbye: its row, its
// placements, its maps and its metric series stayed for the leader's whole
// life, one set per pod a rollout or a reschedule ever made. Removing it is
// RemoveNode's work, recorded as node.forgotten rather than node.removed — no
// operator asked; a worker that was only cut
// off re-registers on its next heartbeat (the agent answers a 404 so), and
// the leader's own engine ("local") is never a candidate.
func (s *Server) forgetDeadNodes(ctx context.Context, after time.Duration) int {
	nodes, err := s.store.Nodes().List(ctx)
	if err != nil {
		return 0
	}
	cutoff := time.Now().Add(-after)
	n := 0
	for _, nd := range nodes {
		if nd.ID == "local" || !nd.LastHeartbeat.Before(cutoff) {
			continue
		}
		silent := time.Since(nd.LastHeartbeat).Round(time.Second)
		if err := s.removeNode(ctx, nd.ID, "node.forgotten", map[string]any{"silent_for": silent.String(), "after": after.String()}); err == nil {
			s.log.Info("forgot a worker that stopped heartbeating", "node", nd.ID, "lastHeartbeat", nd.LastHeartbeat, "after", after)
			n++
		}
	}
	return n
}

// forgetGang drops a coordinator's cached driver and sample, releasing the
// driver's connection pool (T15.16).
func (s *Server) forgetGang(shardID string) {
	s.gangLoad.Delete(shardID)
	s.gangSlotsAsked.Delete(shardID)
	if v, ok := s.gangEng.LoadAndDelete(shardID); ok {
		releaseEngine(v.(gangCoordEngine).eng)
	}
}

// releaseEngine asks an engine the leader will not dial again for its pooled
// sockets, now rather than at the transport's idle timeout.
func releaseEngine(e engines.Engine) {
	if c, ok := e.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// HoldsNode reports whether any per-node map on the leader still names the
// node — what forgetNode is expected to leave empty. For tests.
func (s *Server) HoldsNode(id string) bool {
	for _, m := range []*sync.Map{&s.nodeLoad, &s.slots, &s.nodeEngine, &s.reconcileNodes, &s.engineSilentTold, &s.servedBefore} {
		if _, ok := m.Load(id); ok {
			return true
		}
	}
	return s.router.HoldsNode(id)
}

func callerFrom(ctx context.Context) Caller {
	c := Caller{Admin: auth.ScopeFrom(ctx) == "admin", Cert: nodeCertIdentity(ctx).Present}
	if k := auth.KeyFrom(ctx); k != nil {
		c.KeyID = k.ID
	}
	return c
}
