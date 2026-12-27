package leader

// Gateway replicas, leader side (T11.1 slice 1, ADR-063).
//
// One endpoint, one leader, several doors. A gateway is a copied FRONT: it
// accepts the request, checks the key, picks a worker, streams and records
// usage. The leader stays the single BRAIN — the worker registry, the
// join tokens, the plan revision, and the store every usage row lands in.
//
// Two asynchronous halves, both fail-static, so a gateway keeps serving when
// the leader is unreachable and the leader keeps serving when a gateway dies:
//
//   - usage is PUSHED here (POST /admin/v1/usage/push). At-least-once, and a
//     retry after a half-written response must not bill twice: each batch
//     carries the door's own number, and one already taken is a repeat.
//   - the spend snapshot is POLLED back (GET /admin/v1/spend): the doors the
//     leader has heard from and the lag bound ADR-063 fixes at 10 s. It once
//     carried each key's quota and rate share as well; per-key limits left
//     core (ADR-077, ADR-112) and are the owner's gateway's job.

import (
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opod-io/opod-core/internal/usage"
)

// gatewayLiveFor is how long a gateway counts as a door after its last push.
// It is deliberately longer than the 10 s poll: a door that missed one push
// must not drop out of the door count.
const gatewayLiveFor = 45 * time.Second

// spendLagBoundMS is the bound ADR-063 fixes and publishes: how old a door's
// copy of the spend snapshot may be. It is in the snapshot so a client reads it
// from the product rather than from our documentation.
const spendLagBoundMS = 10_000

// dedupWindow is how many recent row ids the leader remembers, over all doors.
// It is the second check: a repeated batch is known by its number
// (gatewayFront.taken) at any rate, while on a busy endpoint its row ids can be
// out of this window before the retry comes. The ids still catch a request
// queued twice, and the retry of a door that numbers no batches (an older core).
// Both checks are in memory on purpose: they protect against a gateway's retry,
// not against a leader restart — a batch re-accepted across one is visible as a
// duplicate in the usage export rather than as a silent double charge.
const dedupWindow = 20_000

type gatewayFront struct {
	mu       sync.Mutex
	lastSeen map[string]time.Time // gateway id → last push
	load     map[string]doorLoad  // gateway id → its own live load, from the same push
	seen     map[string]struct{}  // row ids already recorded
	order    []string             // insertion order, for the bounded window
	taken    map[string]int64     // gateway id → the last batch number recorded
	// counted is fronts' last answer. The pick asks once per worker, so it is
	// kept until a door is heard or the first live one goes quiet.
	counted atomic.Pointer[frontCount]
}

type frontCount struct {
	n     int
	until time.Time // zero = no live door to go quiet
}

// doorLoad is one door's own load as it last reported it. The leader keeps
// these because the ENDPOINT's total is the sum and no single door has it —
// a scaler for the doors would otherwise be reading one door's share of the
// traffic and calling it the load.
type doorLoad struct {
	inFlight int64
	rpm1m    int64
	at       time.Time
}

func newGatewayFront() *gatewayFront {
	return &gatewayFront{lastSeen: map[string]time.Time{}, load: map[string]doorLoad{}, seen: map[string]struct{}{}, taken: map[string]int64{}}
}

// beat records that this door is alive and what it is carrying. It is called
// once per push, INCLUDING a push with no rows: a door serving nothing is still
// a door, and one that dropped out of the live set would vanish from the door
// count and from the summed door load.
func (g *gatewayFront) beat(gw string, inFlight, rpm1m int64, now time.Time) {
	if gw == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lastSeen[gw] = now
	g.counted.Store(nil)
	g.load[gw] = doorLoad{inFlight: inFlight, rpm1m: rpm1m, at: now}
}

// doorTotals sums what the live doors are carrying, and says how many reported.
// A door heard from but with no sample counts as a door and not as a reporter,
// the same distinction /loadz makes for workers.
func (g *gatewayFront) doorTotals(now time.Time) (inFlight, rpm1m int64, reporting int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for gw, at := range g.lastSeen {
		if now.Sub(at) > gatewayLiveFor {
			continue
		}
		ld, ok := g.load[gw]
		if !ok || now.Sub(ld.at) > gatewayLiveFor {
			continue
		}
		inFlight += ld.inFlight
		rpm1m += ld.rpm1m
		reporting++
	}
	return inFlight, rpm1m, reporting
}

// takeBatch reports whether this door's batch is new, and remembers it. A door
// sends one batch at a time with rising numbers, so one at or below the last
// recorded is a repeat.
func (g *gatewayFront) takeBatch(gw string, batch int64) (fresh bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if batch <= g.taken[gw] {
		return false
	}
	g.taken[gw] = batch
	return true
}

// note records a door and returns whether this row id is new.
func (g *gatewayFront) note(gw, rowID string, now time.Time) (fresh bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if gw != "" {
		g.lastSeen[gw] = now
		g.counted.Store(nil)
	}
	if rowID == "" {
		return true // no id: the caller takes the at-least-once risk it chose
	}
	if _, dup := g.seen[rowID]; dup {
		return false
	}
	g.seen[rowID] = struct{}{}
	g.order = append(g.order, rowID)
	if len(g.order) > dedupWindow {
		drop := len(g.order) - dedupWindow
		for _, id := range g.order[:drop] {
			delete(g.seen, id)
		}
		g.order = g.order[drop:]
	}
	return true
}

// doors is the gateways heard from within gatewayLiveFor, and is never less
// than 1: the leader's own front door serves when no gateway exists.
func (g *gatewayFront) doors(now time.Time) (n int, names []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for gw, at := range g.lastSeen {
		if now.Sub(at) <= gatewayLiveFor {
			names = append(names, gw)
		}
	}
	if len(names) == 0 {
		return 1, nil
	}
	return len(names), names
}

// fronts is how many fronts share each worker's slots (PLAN T10.34): the
// leader, which serves /v1 itself behind the same Service, plus every door
// heard from within gatewayLiveFor. doors() counts the doors alone.
func (g *gatewayFront) fronts(now time.Time) int {
	if c := g.counted.Load(); c != nil && (c.until.IsZero() || !now.After(c.until)) {
		return c.n
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	c := &frontCount{n: 1}
	for _, at := range g.lastSeen {
		quiet := at.Add(gatewayLiveFor)
		if now.After(quiet) {
			continue
		}
		c.n++
		if c.until.IsZero() || quiet.Before(c.until) {
			c.until = quiet
		}
	}
	g.counted.Store(c)
	return c.n
}

// seenDoors is every door the leader has EVER heard from with the age of its
// last push, live or not. doors() deliberately hides a door that went quiet
// (the live count must not count a dead door); this is where it is still
// visible, because "a door stopped pushing" is a fact an operator needs and
// no other surface carries it.
func (g *gatewayFront) seenDoors(now time.Time) []gatewayDoor {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]gatewayDoor, 0, len(g.lastSeen))
	for gw, at := range g.lastSeen {
		out = append(out, gatewayDoor{
			Gateway:    gw,
			LastPushS:  int(now.Sub(at).Seconds()),
			Live:       now.Sub(at) <= gatewayLiveFor,
			LastPushTS: at.Unix(),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Gateway < out[j].Gateway })
	return out
}

// gatewayDoor is one front door as the leader sees it.
type gatewayDoor struct {
	Gateway    string `json:"gateway"`
	Live       bool   `json:"live"`
	LastPushS  int    `json:"last_push_s"`
	LastPushTS int64  `json:"last_push_ts"`
}

// listGateways answers GET /admin/v1/gateways.
func (s *Server) listGateways(w http.ResponseWriter, _ *http.Request) {
	now := time.Now()
	live, _ := s.gateways.doors(now)
	writeJSON(w, http.StatusOK, map[string]any{
		"doors":          live,
		"live_for_s":     int(gatewayLiveFor.Seconds()),
		"lag_bound_s":    spendLagBoundMS / 1000,
		"gateways":       s.gateways.seenDoors(now),
		"dedup_window":   dedupWindow,
		"leader_is_door": true,
	})
}

// pushUsageRequest is what a gateway sends. Each row carries the id the gateway
// minted for it; the leader's own row id stays the store's.
type pushUsageRequest struct {
	Gateway string `json:"gateway"`
	// Batch numbers the door's batches, rising. 0 = the door numbers none, and
	// only its rows' ids are checked.
	Batch int64 `json:"batch"`
	Rows  []struct {
		ID               string    `json:"id"`
		TS               time.Time `json:"ts"`
		APIKeyID         string    `json:"api_key_id"`
		UserID           string    `json:"user_id"`
		Model            string    `json:"model"`
		Protocol         string    `json:"protocol"`
		PromptTokens     int       `json:"prompt_tokens"`
		CompletionTokens int       `json:"completion_tokens"`
		LatencyMS        int       `json:"latency_ms"`
		TTFTMS           int       `json:"ttft_ms"`
		Outcome          string    `json:"outcome"`
		NodeID           string    `json:"node_id"`
		CachedTokens     int       `json:"cached_tokens"`
		Class            string    `json:"class"`
		Operation        string    `json:"operation"`
	} `json:"rows"`
	// InFlight and RPM1m are the DOOR's own live load at the moment of the
	// push. The leader publishes the sum (GET /gatewayz) because that total is
	// what a scaler for the doors must read: any single door sees only its
	// share, and keep-alive makes that share uneven.
	InFlight int64 `json:"in_flight"`
	RPM1m    int64 `json:"rpm_1m"`
}

// pushUsage accepts usage rows a gateway recorded. Admin-keyed like every other
// /admin/v1 route.
func (s *Server) pushUsage(w http.ResponseWriter, r *http.Request) {
	var req pushUsageRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "usage push: "+err.Error())
		return
	}
	now := time.Now()
	// The door first, the rows second: an empty push is a heartbeat and must
	// still count, and a door whose rows are all duplicates is no less alive.
	before := s.gateways.fronts(now)
	s.gateways.beat(req.Gateway, req.InFlight, req.RPM1m, now)
	if s.gateways.fronts(now) != before {
		// A new door takes its share of every worker's slots now (T10.34).
		// A door that goes quiet leaves by the clock, and the next worker
		// heartbeat re-reads the waiting pools with the larger share.
		s.capacityChanged()
	}
	if req.Batch > 0 && req.Gateway != "" && !s.gateways.takeBatch(req.Gateway, req.Batch) {
		writeJSON(w, http.StatusOK, map[string]any{"accepted": 0, "duplicate": len(req.Rows)})
		return
	}
	accepted, duplicate := 0, 0
	for _, row := range req.Rows {
		if !s.gateways.note(req.Gateway, row.ID, now) {
			duplicate++
			continue
		}
		ts := row.TS
		if ts.IsZero() {
			ts = now
		}
		// Into the same queue as the leader's own records: one exporter, one
		// credential, and the door's id and request id ride along.
		s.usage.Add(usage.Record{
			TS: ts, RequestID: row.ID, APIKeyID: row.APIKeyID, UserID: row.UserID, Model: row.Model, Protocol: row.Protocol,
			PromptTokens: row.PromptTokens, CompletionTokens: row.CompletionTokens,
			LatencyMS: row.LatencyMS, TTFTMS: row.TTFTMS, Outcome: row.Outcome, NodeID: row.NodeID, Gateway: req.Gateway,
			CachedTokens: row.CachedTokens, Class: row.Class, Operation: row.Operation,
		})
		accepted++
	}
	writeJSON(w, http.StatusOK, map[string]any{"accepted": accepted, "duplicate": duplicate})
}

// spendSnapshot is what a gateway polls.
type spendSnapshot struct {
	TS int64 `json:"ts"`
	// Doors is how many fronts the leader believes are serving, and Gateways
	// names them. A gateway that finds itself missing knows its pushes are not
	// arriving, which is the only symptom it would otherwise have.
	Doors    int      `json:"doors"`
	Gateways []string `json:"gateways,omitempty"`
	// LagBoundMS is published, not implied (ADR-063).
	LagBoundMS int `json:"lag_bound_ms"`
}

// spend serves the snapshot every gateway polls: who the doors are, and the
// lag bound the poll publishes. It carried per-key ceilings and day counts
// twice (before ADR-077, and T19.17 until ADR-112); per-key limits are the
// owner's gateway's job in front of the endpoint.
func (s *Server) spend(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	doors, names := s.gateways.doors(now)
	writeJSON(w, http.StatusOK, spendSnapshot{TS: now.Unix(), Doors: doors, Gateways: names, LagBoundMS: spendLagBoundMS})
}
