package store

// The routing tables of an in-memory store, as plain Go maps.
//
// A managed leader and a front door keep nothing on the machine (OPOD_MANAGED,
// openLeaderStoreOrExit): keys come from the auth snapshot, workers from their
// heartbeats or the leader's list. Every request reads those rows — the key,
// the model's placements or gang parts, and one node per holder — and an
// in-memory SQLite database lives in ONE connection, so each of those reads
// was a statement in a queue of one. The leader's request rate then fell in
// proportion to its worker count: 9,700 chats/s with one worker, 311 with 64,
// 30 with 500 (BenchmarkLeaderRequests, Apple M3).
//
// These maps ARE the rows, not a cache of them, so nothing can be stale: a
// revoked key is refused by the next request. The rest of the store (events,
// audit, the response cache, models, desired placements) stays in SQLite.
//
// A store in a FILE stays wholly in SQLite. Other processes write that file
// — `opod token revoke`, `opod node drain` — and a map in the leader would
// never hear of it.
//
// Both give the same answers, which memory_test.go holds: whole-second times,
// the orders the queries give, and rows returned as copies the caller owns.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// memoryStore is a SQLite store whose routing tables are maps.
type memoryStore struct {
	*sqliteStore
	keys       *memKeys
	nodes      *memNodes
	placements *memPlacements
	shards     *memShards
}

func newMemoryStore(rest *sqliteStore) *memoryStore {
	nodes := &memNodes{}
	return &memoryStore{
		sqliteStore: rest,
		keys:        &memKeys{byID: map[string]*APIKey{}, byHash: map[string]*APIKey{}},
		nodes:       nodes,
		placements:  &memPlacements{nodes: nodes, byNode: map[string]map[string]*memPlacement{}, byModel: map[string]*memModel{}},
		shards:      &memShards{byID: map[string]Shard{}, byModel: map[string][]Shard{}, byNode: map[string][]Shard{}},
	}
}

func (s *memoryStore) APIKeys() APIKeyStore       { return s.keys }
func (s *memoryStore) Nodes() NodeStore           { return s.nodes }
func (s *memoryStore) Placements() PlacementStore { return s.placements }
func (s *memoryStore) Shards() ShardStore         { return s.shards }

// seconds is a time as a column holds it: whole seconds.
func seconds(t time.Time) time.Time { return time.Unix(t.Unix(), 0) }

// ---- api_keys ----

type memKeys struct {
	mu     sync.RWMutex
	byID   map[string]*APIKey
	byHash map[string]*APIKey
	order  []*APIKey // as created
}

func (s *memKeys) Create(_ context.Context, k APIKey) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byID[k.ID] != nil {
		return fmt.Errorf("insert api_key: id %s exists", k.ID)
	}
	if s.byHash[k.Hash] != nil {
		return fmt.Errorf("insert api_key %s: another key has its hash", k.ID)
	}
	k.CreatedAt = seconds(k.CreatedAt)
	k.ExpiresAt = timeOrZero(unixOrZero(k.ExpiresAt))
	s.byID[k.ID], s.byHash[k.Hash] = &k, &k
	s.order = append(s.order, &k)
	return nil
}

func (s *memKeys) get(m map[string]*APIKey, key string) (*APIKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	k := m[key]
	if k == nil {
		return nil, nil
	}
	out := *k
	return &out, nil
}

func (s *memKeys) GetByHash(_ context.Context, hash string) (*APIKey, error) {
	return s.get(s.byHash, hash)
}

func (s *memKeys) GetByID(_ context.Context, id string) (*APIKey, error) { return s.get(s.byID, id) }

func (s *memKeys) List(context.Context) ([]APIKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []APIKey
	for _, k := range s.order {
		out = append(out, *k)
	}
	slices.SortStableFunc(out, func(a, b APIKey) int { return b.CreatedAt.Compare(a.CreatedAt) })
	return out, nil
}

// change runs f on the stored key; an unknown id is an error.
func (s *memKeys) change(id string, f func(*APIKey) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := s.byID[id]
	if k == nil {
		return fmt.Errorf("api_key %s not found", id)
	}
	return f(k)
}

func (s *memKeys) Revoke(_ context.Context, id string) error {
	return s.change(id, func(k *APIKey) error { k.Revoked = true; return nil })
}

func (s *memKeys) UpdateExpiresAt(_ context.Context, id string, at time.Time) error {
	return s.change(id, func(k *APIKey) error { k.ExpiresAt = timeOrZero(unixOrZero(at)); return nil })
}

func (s *memKeys) Update(_ context.Context, n APIKey) error {
	return s.change(n.ID, func(k *APIKey) error {
		if other := s.byHash[n.Hash]; other != nil && other != k {
			return fmt.Errorf("update api_key %s: another key has its hash", n.ID)
		}
		delete(s.byHash, k.Hash)
		k.Hash, k.Name, k.Scope, k.ExpiresAt = n.Hash, n.Name, n.Scope, timeOrZero(unixOrZero(n.ExpiresAt))
		s.byHash[k.Hash] = k
		return nil
	})
}

// ---- nodes ----

// memNodes holds one cell per id with an immutable *Node in it: a write stores a
// new row in the cell, so a reader takes no lock, and one that keeps the cell
// (memPlacements.Holders) reads the row as it is now.
type memNodes struct {
	mu   sync.Mutex // writers
	rows sync.Map   // id → *atomic.Pointer[Node]
	// ids counts the nodes that came and went: a cell kept from before it moved
	// may be one no write reaches any more.
	ids atomic.Int64
}

func (s *memNodes) cell(id string) *atomic.Pointer[Node] {
	if v, ok := s.rows.Load(id); ok {
		return v.(*atomic.Pointer[Node])
	}
	return nil
}

func (s *memNodes) load(id string) *Node { return Holder{node: s.cell(id)}.Node() }

// storeLocked makes n the row of its id.
func (s *memNodes) storeLocked(n *Node) {
	if c := s.cell(n.ID); c != nil {
		c.Store(n)
		return
	}
	c := new(atomic.Pointer[Node])
	c.Store(n)
	s.rows.Store(n.ID, c)
	s.ids.Add(1)
}

func (s *memNodes) Upsert(_ context.Context, n Node) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.load(n.ID); old != nil {
		// An empty one of these says "not told", never "clear it".
		n.WorkerToken = cmp.Or(n.WorkerToken, old.WorkerToken)
		n.BoundKeyID = cmp.Or(n.BoundKeyID, old.BoundKeyID)
		n.BootID = cmp.Or(n.BootID, old.BootID)
	}
	n.LastHeartbeat = seconds(n.LastHeartbeat)
	n.EngineSilentSince = timeOrZero(unixOrZero(n.EngineSilentSince))
	s.storeLocked(&n)
	return nil
}

func (s *memNodes) Get(_ context.Context, id string) (*Node, error) {
	n := s.load(id)
	if n == nil {
		return nil, nil
	}
	out := *n
	return &out, nil
}

func (s *memNodes) List(context.Context) ([]Node, error) {
	var out []Node
	s.rows.Range(func(_, v any) bool {
		if n := v.(*atomic.Pointer[Node]).Load(); n != nil {
			out = append(out, *n)
		}
		return true
	})
	slices.SortFunc(out, func(a, b Node) int {
		return cmp.Or(cmp.Compare(a.Hostname, b.Hostname), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}

// change stores a changed copy of the row; false = no such node.
func (s *memNodes) change(id string, f func(*Node)) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.load(id)
	if old == nil {
		return false
	}
	n := *old
	f(&n)
	s.storeLocked(&n)
	return true
}

func (s *memNodes) SetState(_ context.Context, id, state string) (bool, error) {
	return s.change(id, func(n *Node) { n.State = state }), nil
}

func (s *memNodes) Heartbeat(_ context.Context, id string, at time.Time, bootID string) error {
	s.change(id, func(n *Node) {
		n.LastHeartbeat = seconds(at)
		n.BootID = cmp.Or(bootID, n.BootID)
		if n.State == NodeStateJoining {
			n.State = NodeStateReady
		}
	})
	return nil
}

func (s *memNodes) NoteEngineReport(_ context.Context, id string, reported bool, at time.Time) error {
	s.change(id, func(n *Node) {
		switch {
		case reported:
			n.EngineSilentSince = time.Time{}
		case n.EngineSilentSince.IsZero():
			n.EngineSilentSince = seconds(at)
		}
	})
	return nil
}

func (s *memNodes) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.cell(id); c != nil {
		c.Store(nil)
		s.rows.Delete(id)
		s.ids.Add(1)
	}
	return nil
}

// ---- placements ----

// memPlacements is every row, by node and by model. A model's rows are in the
// order they were written, and a heartbeat writes its node's rows anew
// (ReplaceForNode), so its worker goes to the back: the pick breaks a tie by
// this order, and with a fixed one an idle fleet would send every request to
// the same worker.
type memPlacements struct {
	nodes   *memNodes
	mu      sync.RWMutex
	byNode  map[string]map[string]*memPlacement // node → model → row
	byModel map[string]*memModel
}

type memPlacement struct {
	Placement
	node *atomic.Pointer[Node] // the node's cell as of memNodes.ids = ids
	ids  int64
}

type memModel struct {
	rows []*memPlacement
	// holders is what Holders answers: made by the first read after a write to
	// one of the rows (nil), or after a node came or went (ids).
	holders []Holder
	ids     int64
}

func (s *memPlacements) putLocked(p Placement) {
	p.LastSeen = seconds(p.LastSeen)
	m := s.byModel[p.ModelID]
	if m == nil {
		m = &memModel{}
		s.byModel[p.ModelID] = m
	}
	m.holders = nil
	if old := s.byNode[p.NodeID][p.ModelID]; old != nil {
		old.Placement = p
		return
	}
	if s.byNode[p.NodeID] == nil {
		s.byNode[p.NodeID] = map[string]*memPlacement{}
	}
	row := &memPlacement{Placement: p, ids: -1}
	s.byNode[p.NodeID][p.ModelID] = row
	m.rows = append(m.rows, row)
}

func (s *memPlacements) Holders(_ context.Context, modelID string) ([]Holder, error) {
	// Read before the cells: a node that comes or goes meanwhile moves it past
	// what is recorded here, and the next read makes the list again.
	ids := s.nodes.ids.Load()
	s.mu.RLock()
	m := s.byModel[modelID]
	if m == nil {
		s.mu.RUnlock()
		return nil, nil
	}
	if m.holders != nil && m.ids == ids {
		defer s.mu.RUnlock()
		return m.holders, nil
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	// Looked up again: a heartbeat may have replaced the model's last row, and
	// with it the memModel read above.
	m = s.byModel[modelID]
	if m == nil {
		return nil, nil
	}
	if m.holders != nil && m.ids == ids {
		return m.holders, nil // another reader made it
	}
	out := make([]Holder, 0, len(m.rows))
	for _, p := range m.rows {
		if p.Status != "ready" {
			continue
		}
		if p.ids != ids {
			p.node, p.ids = s.nodes.cell(p.NodeID), ids
		}
		out = append(out, Holder{NodeID: p.NodeID, node: p.node})
	}
	m.holders, m.ids = out, ids
	return out, nil
}

func (s *memPlacements) dropLocked(nodeID, modelID string) {
	row := s.byNode[nodeID][modelID]
	if row == nil {
		return
	}
	if delete(s.byNode[nodeID], modelID); len(s.byNode[nodeID]) == 0 {
		delete(s.byNode, nodeID)
	}
	m := s.byModel[modelID]
	m.holders = nil
	i := slices.Index(m.rows, row)
	if m.rows = slices.Delete(m.rows, i, i+1); len(m.rows) == 0 {
		delete(s.byModel, modelID)
	}
}

func (s *memPlacements) Upsert(_ context.Context, p Placement) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.putLocked(p)
	return nil
}

func (s *memPlacements) GetByModel(_ context.Context, modelID string) ([]Placement, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.byModel[modelID]
	if m == nil {
		return nil, nil
	}
	out := make([]Placement, 0, len(m.rows))
	for _, p := range m.rows {
		if p.Status == "ready" {
			out = append(out, p.Placement)
		}
	}
	return out, nil
}

func (s *memPlacements) GetByNode(_ context.Context, nodeID string) ([]Placement, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ofNodeLocked(nil, nodeID), nil
}

// ofNodeLocked appends a node's rows to out, by model id.
func (s *memPlacements) ofNodeLocked(out []Placement, nodeID string) []Placement {
	from := len(out)
	for _, p := range s.byNode[nodeID] {
		out = append(out, p.Placement)
	}
	slices.SortFunc(out[from:], func(a, b Placement) int { return cmp.Compare(a.ModelID, b.ModelID) })
	return out
}

func (s *memPlacements) All(context.Context) ([]Placement, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Placement
	for id := range s.byNode {
		out = s.ofNodeLocked(out, id)
	}
	return out, nil
}

// ReplaceForNode: see sqlitePlacements.ReplaceForNode for the marks it carries.
func (s *memPlacements) ReplaceForNode(_ context.Context, nodeID string, ps []Placement) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	marked := map[string]string{} // model → the leader's mark on its row
	for model, p := range s.byNode[nodeID] {
		if p.Status == PlacementDraining || p.Status == PlacementReleased {
			marked[model] = p.Status
		}
		s.dropLocked(nodeID, model)
	}
	for _, p := range ps {
		p.Status = carriedStatus(marked[p.ModelID], p)
		s.putLocked(p)
	}
	return nil
}

func (s *memPlacements) Delete(_ context.Context, nodeID, modelID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropLocked(nodeID, modelID)
	return nil
}

func (s *memPlacements) SetStatus(_ context.Context, nodeID, modelID, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.byNode[nodeID][modelID]
	if p == nil {
		return fmt.Errorf("no placement for %s on %s", modelID, nodeID)
	}
	p.Status, p.LastSeen = status, seconds(time.Now())
	s.byModel[modelID].holders = nil
	return nil
}

func (s *memPlacements) ResetStatus(_ context.Context, from, to string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, rows := range s.byNode {
		for _, p := range rows {
			if p.Status == from {
				p.Status = to
				s.byModel[p.ModelID].holders = nil
				n++
			}
		}
	}
	return n, nil
}

// ---- shards ----

// memShards holds every gang part. byModel is each model's parts in the order
// the pick reads them, byNode each node's; both are made again by the write
// that changes a part: gangs change rarely, every request reads the first and
// every heartbeat the second.
type memShards struct {
	mu      sync.RWMutex
	byID    map[string]Shard
	byModel map[string][]Shard
	byNode  map[string][]Shard
}

func byGangRoleAge(a, b Shard) int {
	return cmp.Or(cmp.Compare(a.ModelID, b.ModelID), cmp.Compare(a.GangID, b.GangID), cmp.Compare(a.Role, b.Role),
		a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
}

// indexLocked makes byModel and byNode again after byID changed.
func (s *memShards) indexLocked() {
	clear(s.byModel)
	clear(s.byNode)
	for _, sh := range s.byID {
		s.byModel[sh.ModelID] = append(s.byModel[sh.ModelID], sh)
		s.byNode[sh.NodeID] = append(s.byNode[sh.NodeID], sh)
	}
	for _, rows := range s.byModel {
		slices.SortFunc(rows, byGangRoleAge)
	}
}

func (s *memShards) putLocked(sh Shard) {
	sh.GangID = sh.Gang()
	sh.CreatedAt, sh.LastSeen = seconds(sh.CreatedAt), seconds(sh.LastSeen)
	s.byID[sh.ID] = sh
}

func (s *memShards) Create(_ context.Context, sh Shard) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.byID[sh.ID]; ok {
		return fmt.Errorf("insert shard: id %s exists", sh.ID)
	}
	s.putLocked(sh)
	s.indexLocked()
	return nil
}

func (s *memShards) ReplaceAll(_ context.Context, rows []Shard) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.byID)
	for _, sh := range rows {
		s.putLocked(sh)
	}
	s.indexLocked()
	return nil
}

func (s *memShards) Get(_ context.Context, id string) (*Shard, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sh, ok := s.byID[id]
	if !ok {
		return nil, nil
	}
	return &sh, nil
}

func (s *memShards) GetByModel(_ context.Context, modelID string) ([]Shard, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.byModel[modelID]), nil
}

func (s *memShards) GetByNode(_ context.Context, nodeID string) ([]Shard, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.byNode[nodeID]), nil
}

func (s *memShards) GetByGang(_ context.Context, modelID, gangID string) ([]Shard, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Shard
	for _, sh := range s.byModel[modelID] {
		if sh.GangID == gangOr(gangID) {
			out = append(out, sh)
		}
	}
	return out, nil
}

func (s *memShards) GangsOf(_ context.Context, modelID string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	born := map[string]time.Time{}
	var out []string
	for _, sh := range s.byModel[modelID] {
		at, seen := born[sh.GangID]
		if !seen {
			out = append(out, sh.GangID)
		}
		if !seen || sh.CreatedAt.Before(at) {
			born[sh.GangID] = sh.CreatedAt
		}
	}
	slices.SortFunc(out, func(a, b string) int { return cmp.Or(born[a].Compare(born[b]), cmp.Compare(a, b)) })
	return out, nil
}

func (s *memShards) List(context.Context) ([]Shard, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Shard
	for _, rows := range s.byModel {
		out = append(out, rows...)
	}
	slices.SortFunc(out, byGangRoleAge)
	return out, nil
}

func (s *memShards) UpdateStatus(_ context.Context, id, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sh, ok := s.byID[id]; ok {
		s.setStatusLocked(sh, status)
	}
	return nil
}

func (s *memShards) setStatusLocked(sh Shard, status string) {
	sh.Status, sh.LastSeen = status, time.Now()
	s.putLocked(sh)
	s.indexLocked()
}

func (s *memShards) UpdateStatusIf(_ context.Context, r Shard, from, to string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sh, ok := s.byID[r.ID]
	if !ok || !sh.SameIncarnation(r) || sh.Status != from {
		return false, nil
	}
	s.setStatusLocked(sh, to)
	return true, nil
}

// deleteWhere removes every part gone says yes to.
func (s *memShards) deleteWhere(gone func(Shard) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, sh := range s.byID {
		if gone(sh) {
			delete(s.byID, id)
		}
	}
	s.indexLocked()
}

func (s *memShards) Delete(_ context.Context, id string) error {
	s.deleteWhere(func(sh Shard) bool { return sh.ID == id })
	return nil
}

func (s *memShards) DeleteByModel(_ context.Context, modelID string) error {
	s.deleteWhere(func(sh Shard) bool { return sh.ModelID == modelID })
	return nil
}

func (s *memShards) DeleteByGang(_ context.Context, modelID, gangID string) error {
	s.deleteWhere(func(sh Shard) bool { return sh.ModelID == modelID && sh.GangID == gangOr(gangID) })
	return nil
}

func (s *memShards) DeleteRows(_ context.Context, rows []Shard) ([]Shard, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var removed []Shard
	for _, r := range rows {
		if sh, ok := s.byID[r.ID]; ok && sh.SameIncarnation(r) {
			delete(s.byID, r.ID)
			removed = append(removed, r)
		}
	}
	s.indexLocked()
	return removed, nil
}
