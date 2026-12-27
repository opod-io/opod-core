package leader

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/opod-io/opod-core/internal/agent"
	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/engines/openaicompat"
	"github.com/opod-io/opod-core/internal/gateway"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// registryRebuildWindow is how long after the FIRST worker comes back the
// list may still miss others: three heartbeats, so a worker whose first one
// was lost to the restart is back too.
const registryRebuildWindow = 3 * agent.DefaultHeartbeatInterval

// registryRebuildCap ends rebuilding for a leader that no worker reaches at
// all, so a real removal is not held back for ever.
const registryRebuildCap = 2 * time.Minute

// registryRebuild says whether a leader is still rebuilding its worker
// registry. A managed leader keeps the registry in memory, so every restart —
// each rollout, each failover — starts with no workers, and they come back
// only as they heartbeat. A front door that read that list as the whole truth
// dropped every worker and answered 503 until its next sync (16 of 60
// requests on the design-partner cell, 2026-11-01, PLAN T32.48).
//
// The clock starts at the first worker that registers, not at boot: the
// workers reach a new leader only once Kubernetes routes its Service to it,
// which on the cell was 20 s after the process started — longer than three
// heartbeats, so a window counted from boot had ended before any worker was
// back. A leader that boots with workers already in its store is not
// rebuilding.
type registryRebuild struct {
	mu        sync.Mutex
	since     time.Time // the boot that found the registry empty; zero = not rebuilding
	firstJoin time.Time
}

func newRegistryRebuild(st store.Store, now time.Time) *registryRebuild {
	nodes, err := st.Nodes().List(context.Background())
	if err == nil {
		for _, n := range nodes {
			if n.ID != "local" {
				return &registryRebuild{}
			}
		}
	}
	// Empty, or unreadable: say rebuilding, which makes a door remove nothing.
	return &registryRebuild{since: now}
}

// joined records a worker's registration.
func (r *registryRebuild) joined(now time.Time) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.since.IsZero() && r.firstJoin.IsZero() {
		r.firstJoin = now
	}
}

// active reports whether the registry may still miss live workers at now.
func (r *registryRebuild) active(now time.Time) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.since.IsZero(), now.Sub(r.since) >= registryRebuildCap:
		return false
	case r.firstJoin.IsZero():
		return true
	default:
		return now.Sub(r.firstJoin) < registryRebuildWindow
	}
}

func (s *Server) listNodes(w http.ResponseWriter, r *http.Request) {
	nodes, err := s.store.Nodes().List(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	// A list that may still miss live workers says so, and a door then adds
	// what it reads but removes nothing (internal/gateway/mirror.go).
	if s.rebuild.active(time.Now()) {
		w.Header().Set(gateway.RegistryHeader, gateway.RegistryRebuilding)
	}
	// Decorate each row: state is the LIVE state (a node whose heartbeats
	// stopped reads "lost", one whose engine stopped answering it reads
	// "engine-silent" — store/nodelive.go), heartbeat_age_seconds says how
	// stale it is, and cooldown_until appears when the router has the node
	// in its penalty box. JSON omits the zero cooldown so legacy clients
	// see the unchanged shape.
	type nodeView struct {
		store.Node
		State               string     `json:"state"`
		HeartbeatAgeSeconds int64      `json:"heartbeat_age_seconds"`
		CooldownUntil       *time.Time `json:"cooldown_until,omitempty"`
		// Placements is what this worker has RESIDENT, in the shape the
		// placement rows hold. It is here for the gateway replicas (T11.1,
		// ADR-063): a door routes by placement, so a registry without them is
		// a list of machines a door cannot send a single request to. Omitted
		// when the node holds nothing, so the shape a pre-gateway client reads
		// is unchanged.
		Placements []store.Placement `json:"placements,omitempty"`
		// Slots is how many requests the worker's engine serves at once, as
		// its last heartbeat said (ADR-091); omitted = it reports none
		// (ungoverned). A door mirrors it to count its own dispatches against.
		Slots int `json:"slots,omitempty"`
		// InFlight is the requests THIS process's router has on the worker
		// now — not the doors' (ADR-091: a door counts its own).
		InFlight int `json:"in_flight,omitempty"`
		// Load is the worker's last engine sample while it is fresh: its KV
		// pressure and, from an engine that states them, the KV pool it built
		// and its preemption and eviction counters (PLAN T23.2) — the per
		// worker figures /loadz sums. Omitted when the worker sent none lately.
		Load *engines.EngineLoad `json:"load,omitempty"`
		// Engine is the worker's last word on its engine PROCESS while it is
		// fresh (feature engine_liveness): serving, starting, restarting,
		// crash-looping or stopped, with its restart count, since when and why.
		// /loadz counts the unhealthy ones; this row says WHICH worker it is,
		// so a manager can act on the one pod and the card it holds. Omitted
		// when the worker sent none lately — the same 30 s rule as /loadz.
		Engine *nodeapi.EngineState `json:"engine,omitempty"`
	}
	inflight := s.router.Inflight()
	maxAge, now := s.heartbeatMaxAge(), time.Now()
	// A gang's coordinator reports through the leader's gang driver, not its
	// own heartbeat, so its sample is the one /loadz sums (gangSample, cached).
	gangLoad := map[string]engines.EngineLoad{}
	for _, coord := range s.gangCoordinators(r.Context(), "") {
		if ld, ok := s.gangSample(r.Context(), coord); ok && coord.NodeID != "" {
			gangLoad[coord.NodeID] = ld
		}
	}
	out := make([]nodeView, 0, len(nodes))
	for _, n := range nodes {
		v := nodeView{
			Node:                n,
			State:               n.LiveState(maxAge, now), // lost, engine-silent: the one rule's word (store/nodelive.go)
			HeartbeatAgeSeconds: int64(now.Sub(n.LastHeartbeat).Seconds()),
		}
		if n.ID == "local" {
			v.HeartbeatAgeSeconds = 0
		}
		if t := s.router.CooldownUntil(n.ID); !t.IsZero() {
			v.CooldownUntil = &t
		}
		if ps, perr := s.store.Placements().GetByNode(r.Context(), n.ID); perr == nil && len(ps) > 0 {
			v.Placements = ps
		}
		v.Slots, _ = s.slotsOfKey(n.ID)
		v.InFlight = inflight[n.ID]
		if ls, ok := s.nodeLoad.Load(n.ID); ok {
			if ld := ls.(nodeLoadSample); now.Sub(ld.at) <= loadSampleMaxAge {
				v.Load = &ld.EngineLoad
			}
		}
		if ld, ok := gangLoad[n.ID]; ok && v.Load == nil {
			v.Load = &ld
		}
		if es, ok := s.nodeEngine.Load(n.ID); ok {
			if e := es.(nodeEngineSample); now.Sub(e.at) <= loadSampleMaxAge {
				v.Engine = &e.EngineState
			}
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) registerNode(w http.ResponseWriter, r *http.Request) {
	var req RegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid body: "+err.Error())
		return
	}
	// The certificate names the node (R9.6): a worker whose certificate says one
	// id cannot register as another. Checked here because the claim is in the
	// body, which only the handler has read.
	if err := s.checkNodeCertMatches(r, req.ID); err != nil {
		writeJSONError(w, http.StatusForbidden, err.Error())
		return
	}
	n, err := s.RegisterNode(r.Context(), req, callerFrom(r.Context()), extractBearer(r))
	switch {
	case errors.Is(err, ErrNodeBoundToOtherKey):
		writeJSONError(w, http.StatusForbidden, "node "+req.ID+" is "+err.Error())
		return
	case err != nil:
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "registered", "id": n.ID})
}

func (s *Server) heartbeatNode(w http.ResponseWriter, r *http.Request) {
	var req HeartbeatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid body")
		return
	}
	if err := s.checkNodeCertMatches(r, req.ID); err != nil {
		writeJSONError(w, http.StatusForbidden, err.Error())
		return
	}
	err := s.HeartbeatNode(r.Context(), req, callerFrom(r.Context()))
	switch {
	case errors.Is(err, ErrUnknownNode):
		writeJSONError(w, http.StatusNotFound, "unknown node — register first")
		return
	case errors.Is(err, ErrNodeBoundToOtherKey):
		writeJSONError(w, http.StatusForbidden, "node "+req.ID+" is "+err.Error())
		return
	case err != nil:
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// kvBlocksNode takes one batch of a worker's prefix-cache changes on its own
// call (nodeapi.PathKVBlocks, feature kv_block_stream, ADR-130). It never
// answers 404 — a worker reads 404 as a leader without the route — so an
// unknown worker, another process under the id, or a batch that does not
// continue a whole set is 409: the worker's next batch states everything.
func (s *Server) kvBlocksNode(w http.ResponseWriter, r *http.Request) {
	var req nodeapi.KVBlocksReport
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid body")
		return
	}
	if err := s.checkNodeCertMatches(r, req.ID); err != nil {
		writeJSONError(w, http.StatusForbidden, err.Error())
		return
	}
	n, err := s.store.Nodes().Get(r.Context(), req.ID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("kv-blocks: read node %s: %v", req.ID, err))
		return
	}
	if n == nil {
		writeJSONError(w, http.StatusConflict, "unknown node — register first, then send a full statement")
		return
	}
	if !s.mayActAs(callerFrom(r.Context()), n.BoundKeyID) {
		writeJSONError(w, http.StatusForbidden, "node "+req.ID+" is "+errBoundTo(n.BoundKeyID).Error())
		return
	}
	if req.KVBlocks == nil {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"}) // the probe
		return
	}
	if req.BootID != "" && n.BootID != "" && req.BootID != n.BootID {
		// A new process under the id: its heartbeat records the change (and
		// forgets the old cache) before its batches count.
		writeJSONError(w, http.StatusConflict, "another process under this id — heartbeat first, then send a full statement")
		return
	}
	if !s.prefix.applyWhole(req.ID, req.KVBlocks) {
		writeJSONError(w, http.StatusConflict, "the index holds no whole set for this worker — send a full statement")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// ---- node admin ----

func (s *Server) drainNode(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	err := s.DrainNode(r.Context(), id)
	switch {
	case errors.Is(err, ErrUnknownNode):
		writeJSONError(w, http.StatusNotFound, "no such node: "+id)
		return
	case errors.Is(err, ErrLeaderNotDrainable):
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	case err != nil:
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "draining", "id": id})
}

// undrainNode is drainNode's inverse: the node is routable again.
func (s *Server) undrainNode(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	err := s.UndrainNode(r.Context(), id)
	switch {
	case errors.Is(err, ErrUnknownNode):
		writeJSONError(w, http.StatusNotFound, "no such node: "+id)
		return
	case err != nil:
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": store.NodeStateReady, "id": id})
}

func (s *Server) deleteNode(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if err := s.RemoveNode(r.Context(), id); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "removed", "id": id})
}

// PlacementSleeping marks a placement whose worker engine sleeps (sleep
// tier): the model is resident on that worker but not routable until resumed.
const PlacementSleeping = "sleeping"

// sleepWorker / resumeWorker proxy the sleep tier to a worker's agent
// (POST /admin/v1/nodes/{id}/sleep|resume → worker /v1/model/sleep|resume).
// The worker's answer is passed through: 501 "unsupported" tells the caller
// to park the pod instead.
func (s *Server) sleepWorker(w http.ResponseWriter, r *http.Request) {
	s.workerSleepCall(w, r, "sleep")
}
func (s *Server) resumeWorker(w http.ResponseWriter, r *http.Request) {
	s.workerSleepCall(w, r, "resume")
}

func (s *Server) workerSleepCall(w http.ResponseWriter, r *http.Request, action string) {
	id := chi.URLParam(r, "id")
	n, err := s.store.Nodes().Get(r.Context(), id)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if n == nil || n.Address == "" {
		writeJSONError(w, http.StatusNotFound, "unknown node "+id)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	code, body, err := s.callWorkerSleep(ctx, n, action)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, "worker "+id+": "+err.Error())
		return
	}
	if code == http.StatusOK {
		s.record("worker."+action, id, map[string]any{"node": id})
		if action == "resume" {
			s.router.InvalidateModel("") // placements change on the next heartbeat; drop any cached pick
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

// callWorkerSleep asks one worker's agent to sleep or resume its engine and
// returns the worker's own answer. Shared by the admin proxies and by the
// request path's wake (wakeonrequest.go).
func (s *Server) callWorkerSleep(ctx context.Context, n *store.Node, action string) (int, []byte, error) {
	addr := n.Address
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(addr, "/")+"/v1/model/"+action, nil)
	auth.SignRequest(req, n.ID, n.WorkerToken)
	resp, err := s.workerHTTP().Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body, nil
}

// workerHTTP is the client for the leader's own calls to a worker: sleep and
// resume, and the pre-route tokenize. It carries the request's trace on
// (engines.TraceTransport, T32.42), so a wake or a tokenize made for a traced
// chat is a hop of that chat's trace, as the chat itself is.
func (s *Server) workerHTTP() *http.Client { return workerClient }

var workerClient = &http.Client{Timeout: 2 * time.Minute, Transport: engines.TraceTransport(workerTransport())}

// workerTransport keeps a connection to every worker. Go's default keeps 100
// in all, and the load pull (loadpull.go) asks every worker twice a second:
// past 100 workers nearly every pull dialled its own connection.
func workerTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns, t.MaxIdleConnsPerHost = 0, openaicompat.MaxIdleConns
	return t
}
