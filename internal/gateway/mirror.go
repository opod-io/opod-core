// Package gateway is the front-door half of a leader (T11.1, ADR-063): the
// pieces a copied FRONT needs that a leader does not.
//
// One endpoint, one leader, several doors. A gateway accepts the request,
// checks the key, rate-limits, picks a worker, streams and records usage; the
// leader stays the single brain that owns the worker registry, the join tokens
// and the plan revision. So a gateway needs two things a leader gets for free:
// a worker list it did not learn from heartbeats, and somewhere to put usage
// rows it must not be the only copy of.
//
// Everything here is FAIL-STATIC. A gateway whose leader is unreachable keeps
// serving the workers it already knows and keeps queueing its usage; it never
// stops serving because the brain is down, which is the whole point of
// splitting them (ADR-001: the control plane is never on the request path, and
// neither is the leader once a door has a list).
package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/opod-io/opod-core/internal/store"
)

// RegistryHeader is set on the leader's GET /admin/v1/nodes to
// RegistryRebuilding while a leader that booted with an empty registry has not
// yet heard every worker (feature registry_rebuilding; internal/leader/nodes.go).
const (
	RegistryHeader     = "X-Opod-Registry"
	RegistryRebuilding = "rebuilding"
)

// RegistryTTL is how long a mirrored worker list is trusted for routing. Past
// it the list is STALE: still used, because serving beats refusing, but no
// worker learned from it is added.
const RegistryTTL = 30 * time.Second

// leaderNode is one row of the leader's GET /admin/v1/nodes. The leader embeds
// its stored row (PascalCase, no JSON tags) and decorates it with the derived
// state, so both keys are on the wire; the derived one is what routing needs,
// and only ONE of them can be decoded — encoding/json folds names
// case-insensitively and drops both fields when two tags differ only by case.
type leaderNode struct {
	ID       string `json:"ID"`
	Hostname string `json:"Hostname"`
	Address  string `json:"Address"`
	// State is the LIVE state the leader derives: ready | draining | lost |
	// engine-silent | removed. A door must not route to a node the brain has
	// already taken out of rotation.
	State               string `json:"state"`
	HeartbeatAgeSeconds int64  `json:"heartbeat_age_seconds"`
	// Placements is what the worker holds resident. A door routes BY placement:
	// mirroring the machines without them gives a door a list it cannot send a
	// single request to (every pick would find no holder and answer 503).
	Placements []store.Placement `json:"placements"`
	// WorkerToken is the per-node credential the worker minted at join, which
	// the leader keeps on the row precisely so it can CALL THAT WORKER BACK.
	// A door dispatches to the same workers, so it needs the same credential:
	// without it the worker answers every dispatched request `401
	// Unauthorized` and the door turns it into a 502 (measured on the
	// design-partner cell, 2026-09-21 — the first request a door ever
	// dispatched).
	//
	// It is a secret on the wire, and it travels the way every other one does
	// here: over the leader's admin surface, which is admin-keyed and
	// in-cluster, to a process the control plane gave that admin token to. A
	// door holds nothing it cannot rebuild from the leader (ADR-063), and this
	// is rebuilt on every sync like the rest of the row.
	WorkerToken string `json:"WorkerToken"`
	// HardwareJSON is the capabilities the worker registered: its engine, its
	// role (prefill / decode), the plan revision it runs and its KV tier. The
	// router reads each of them from the row (router/nodecaps.go). Without it
	// a door knew none of them: it sent a vLLM or SGLang worker no cache_salt
	// — so callers shared a prefix cache through a door that cacheIsolation
	// keeps apart on the leader — and its block chain, seeded by the salt,
	// never matched the index (design-partner cell, 2026-12-16, PLAN T28.17:
	// 0 of 50 blocks credited on every door request).
	HardwareJSON string `json:"HardwareJSON"`
	// Slots is how many requests the worker's engine serves at once, as its
	// heartbeat told the leader (ADR-091); 0 = it reports none. A door counts
	// its own dispatches against it.
	Slots int `json:"slots"`
}

// Mirror keeps a gateway's local (in-memory) store looking like the leader's
// worker registry.
type Mirror struct {
	// kick asks Run for a refresh now (Kick, T28.16).
	kick      chan struct{}
	leaderURL string
	token     string
	http      *http.Client
	st        store.Store
	now       func() time.Time

	// OnSlots, when set, receives each mirrored worker's slot count on every
	// sync (0 = it reports none), so the door's admission gate and picker
	// govern by the same numbers as the leader's (ADR-091).
	OnSlots func(nodeID string, slots int)

	// OnForget, when set, is told each worker that left the leader's list, so
	// the door drops what it holds in memory about it too (T25.10).
	OnForget func(nodeID string)

	mu      sync.Mutex
	lastOK  time.Time
	lastErr string
	known   map[string]bool // node ids this door has ever been told about
}

// NewMirror builds the mirror. st is the gateway's own store — in managed mode
// an in-memory, rebuildable cache, which is exactly the right durability for a
// copy of somebody else's registry.
func NewMirror(leaderURL, token string, st store.Store) *Mirror {
	return &Mirror{leaderURL: leaderURL, token: token, st: st,
		http: &http.Client{Timeout: 10 * time.Second}, now: time.Now, known: map[string]bool{},
		kick: make(chan struct{}, 1)}
}

// Fresh reports whether the mirrored list is inside RegistryTTL, and how old it
// is. A door that has never reached the leader is not fresh and has no age.
func (m *Mirror) Fresh() (fresh bool, age time.Duration, lastErr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastOK.IsZero() {
		return false, 0, m.lastErr
	}
	age = m.now().Sub(m.lastOK)
	return age <= RegistryTTL, age, m.lastErr
}

// Sync pulls the leader's registry once and writes it into the local store.
//
// The rule this function exists for, and the answer to the row's open question:
// **a STALE list may keep workers, never add one.** A door that cannot reach
// the brain goes on routing to workers it already knows and that still answer;
// it does not adopt a worker it learned from a list it cannot refresh, because
// that worker may have been drained, moved or destroyed since — and a door that
// adds one is a door sending requests somewhere the brain has stopped
// accounting for.
func (m *Mirror) Sync(ctx context.Context) error {
	rows, rebuilding, err := m.fetch(ctx)
	if err != nil {
		m.mu.Lock()
		m.lastErr = err.Error()
		m.mu.Unlock()
		return err
	}
	fresh, _, _ := m.Fresh()
	m.mu.Lock()
	first := m.lastOK.IsZero()
	m.mu.Unlock()
	// The very first sync is always allowed to populate: a door with no list at
	// all cannot serve, and "stale" is about a list that went cold, not about
	// not having one yet.
	adopt := fresh || first
	// A leader that is still REBUILDING its registry (it booted with none, and
	// its workers come back one heartbeat at a time) lists live workers late:
	// a worker it does not name yet, or names without the models it holds, is
	// not gone. So that list adds and removes nothing — the door keeps routing
	// on what it knew, which is the fail-static rule (ADR-063) applied to a
	// brain that answers but does not yet know. Reading it as the whole truth
	// dropped every worker for one sync interval after each leader restart
	// (T32.48).

	for _, n := range rows {
		m.mu.Lock()
		newToThisDoor := !m.known[n.ID]
		m.mu.Unlock()
		if newToThisDoor && !adopt {
			continue // stale list: keep what we have, add nothing
		}
		// The leader's DERIVED state is what routing must obey: a node it calls
		// lost or engine-silent is out, whatever its stored row says.
		row := store.Node{ID: n.ID, Hostname: n.Hostname, Address: n.Address, State: n.State,
			WorkerToken:   n.WorkerToken,
			HardwareJSON:  n.HardwareJSON,
			LastHeartbeat: m.now().Add(-time.Duration(n.HeartbeatAgeSeconds) * time.Second)}
		if err := m.st.Nodes().Upsert(ctx, row); err != nil {
			return fmt.Errorf("mirror node %s: %w", n.ID, err)
		}
		// ReplaceForNode, not Upsert: a model the leader no longer lists on this
		// worker must LEAVE the door's view, or the door goes on routing to a
		// worker that unloaded it and every one of those requests fails.
		placements := n.Placements
		if rebuilding {
			if placements, err = m.withKnownPlacements(ctx, n.ID, placements); err != nil {
				return err
			}
		}
		if err := m.st.Placements().ReplaceForNode(ctx, n.ID, placements); err != nil {
			return fmt.Errorf("mirror placements of %s: %w", n.ID, err)
		}
		if m.OnSlots != nil {
			m.OnSlots(n.ID, n.Slots)
		}
		m.mu.Lock()
		m.known[n.ID] = true
		m.mu.Unlock()
	}
	// A fresh list is the leader's whole registry, so a worker it no longer
	// lists is gone (removed, or forgotten after it stopped heartbeating,
	// T25.10): it leaves this door too, its rows and (OnForget) its memory. A
	// stale list removes nothing, as it adds nothing.
	if fresh && !rebuilding {
		if err := m.dropUnlisted(ctx, rows); err != nil {
			m.mu.Lock()
			m.lastErr = err.Error()
			m.mu.Unlock()
			return err
		}
	}
	// Gangs: a SHARDED endpoint has no placement rows at all — its capacity is
	// a coordinator plus its parts — so a door with no shard rows cannot route
	// to a gang however fresh its node list is.
	if adopt && !(rebuilding && !first) {
		if err := m.syncShards(ctx); err != nil {
			m.mu.Lock()
			m.lastErr = err.Error()
			m.mu.Unlock()
			return err
		}
	}
	m.mu.Lock()
	m.lastOK, m.lastErr = m.now(), ""
	m.mu.Unlock()
	return nil
}

// withKnownPlacements is listed plus every placement this door already holds
// for node id that listed does not name, for a list from a rebuilding leader:
// what it has not heard yet is not unloaded.
func (m *Mirror) withKnownPlacements(ctx context.Context, id string, listed []store.Placement) ([]store.Placement, error) {
	held, err := m.st.Placements().GetByNode(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("mirror placements of %s: local read: %w", id, err)
	}
	seen := make(map[string]bool, len(listed))
	for _, p := range listed {
		seen[p.ModelID] = true
	}
	out := append([]store.Placement(nil), listed...)
	for _, p := range held {
		if !seen[p.ModelID] {
			out = append(out, p)
		}
	}
	return out, nil
}

// dropUnlisted removes every worker this door holds that the leader's list
// does not name.
func (m *Mirror) dropUnlisted(ctx context.Context, rows []leaderNode) error {
	want := make(map[string]bool, len(rows))
	for _, n := range rows {
		want[n.ID] = true
	}
	local, err := m.st.Nodes().List(ctx)
	if err != nil {
		return fmt.Errorf("mirror nodes: local list: %w", err)
	}
	for _, n := range local {
		if want[n.ID] {
			continue
		}
		if err := m.st.Placements().ReplaceForNode(ctx, n.ID, nil); err != nil {
			return fmt.Errorf("mirror: drop placements of %s: %w", n.ID, err)
		}
		if err := m.st.Nodes().Delete(ctx, n.ID); err != nil {
			return fmt.Errorf("mirror: drop node %s: %w", n.ID, err)
		}
		if m.OnForget != nil {
			m.OnForget(n.ID)
		}
		m.mu.Lock()
		delete(m.known, n.ID)
		m.mu.Unlock()
	}
	return nil
}

// syncShards makes the door's shard rows the leader's, exactly: parts the
// leader no longer lists are removed, because a coordinator address that moved
// is worse than none — the door would stream to a port nothing answers on.
func (m *Mirror) syncShards(ctx context.Context) error {
	rows, err := m.fetchShards(ctx)
	if err != nil {
		return err
	}
	local, err := m.st.Shards().List(ctx)
	if err != nil {
		return fmt.Errorf("mirror shards: local list: %w", err)
	}
	want := make(map[string]bool, len(rows))
	for _, sh := range rows {
		want[sh.ID] = true
	}
	for _, sh := range local {
		if !want[sh.ID] {
			if err := m.st.Shards().Delete(ctx, sh.ID); err != nil {
				return fmt.Errorf("mirror shards: drop %s: %w", sh.ID, err)
			}
		}
	}
	// Replace rather than patch: Create is an INSERT and a part's address,
	// status and process id all move over its life. Delete-then-create keeps
	// the row equal to the leader's without a second write path.
	for _, sh := range rows {
		if err := m.st.Shards().Delete(ctx, sh.ID); err != nil {
			return fmt.Errorf("mirror shards: replace %s: %w", sh.ID, err)
		}
		if err := m.st.Shards().Create(ctx, sh); err != nil {
			return fmt.Errorf("mirror shards: %s: %w", sh.ID, err)
		}
	}
	return nil
}

// fetch reads the leader's registry, and whether the leader says it is still
// rebuilding it (header X-Opod-Registry: rebuilding, feature
// registry_rebuilding; a leader without the feature never says so).
func (m *Mirror) fetch(ctx context.Context) ([]leaderNode, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.leaderURL+"/admin/v1/nodes", nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Authorization", "Bearer "+m.token)
	resp, err := m.http.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("leader %s answered %s", m.leaderURL, resp.Status)
	}
	var out []leaderNode
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, false, fmt.Errorf("leader %s nodes: %w", m.leaderURL, err)
	}
	return out, resp.Header.Get(RegistryHeader) == RegistryRebuilding, nil
}

// fetchShards reads the leader's gang parts.
func (m *Mirror) fetchShards(ctx context.Context) ([]store.Shard, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.leaderURL+"/admin/v1/shards", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+m.token)
	resp, err := m.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("leader %s answered %s for its shards", m.leaderURL, resp.Status)
	}
	var out []store.Shard
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// Run syncs every interval until ctx is done. A failure is never fatal: the
// door keeps serving what it knows and Fresh() tells the truth about the age.
func (m *Mirror) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	_ = m.Sync(ctx)
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-m.kick:
			// At most one early refresh a second, whatever the number of kicks.
			if time.Since(last) < kickEvery {
				continue
			}
		}
		_ = m.Sync(ctx)
		last = time.Now()
	}
}

// kickEvery bounds the early refreshes Kick asks for.
const kickEvery = time.Second

// Kick asks Run to refresh the list now rather than at the next tick (T28.16):
// a door that could not reach a worker at the address it holds is most likely
// holding a moved worker's old address. Never blocks; kicks while one is
// pending merge.
func (m *Mirror) Kick() {
	select {
	case m.kick <- struct{}{}:
	default:
	}
}
