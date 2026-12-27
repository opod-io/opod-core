package gateway

// The spend poll (ADR-063): a door polls the leader's spend snapshot every
// SpendPollEvery and reports, on /gatewayz, how many doors the leader counts and
// how old its own copy is.
//
// The snapshot used to carry each key's daily quota and rate limit, which a door
// enforced from it (a 1/N share per door, eventually consistent within the
// published bound). Per-key quotas and rate limits left core (ADR-077, and
// again ADR-112 after T19.17 brought them back): they are the owner's gateway's
// job in front of an endpoint. What remains is the door count and the lag bound.
//
// Fail-static: a door that cannot reach the leader keeps the last snapshot it
// has, and says how old it is.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// SpendPollEvery is the rebalance period ADR-063 fixed. It is also what makes
// the published lag bound true, so the two move together or neither does.
const SpendPollEvery = 10 * time.Second

// Snapshot is the leader's answer.
type Snapshot struct {
	TS    int64 `json:"ts"`
	Doors int   `json:"doors"`
	// Gateways are the doors the leader heard from within its live window.
	// A door divides each worker's slots by them plus the leader (Fronts).
	Gateways   []string `json:"gateways,omitempty"`
	LagBoundMS int      `json:"lag_bound_ms"`
}

// Spend polls the snapshot and keeps the last good one.
type Spend struct {
	leaderURL string
	token     string
	http      *http.Client
	now       func() time.Time

	mu      sync.RWMutex
	snap    Snapshot
	at      time.Time
	lastErr string
	// place is Position's last answer, until the next snapshot: the pick asks
	// once per worker.
	place atomic.Pointer[frontPlace]

	// OnFronts is called after a poll that changed the set of doors the leader
	// counts: the door's slot share changed with it (PLAN T10.34).
	OnFronts func()
}

type frontPlace struct {
	self         string
	rank, fronts int
}

func NewSpend(leaderURL, token string) *Spend {
	return &Spend{leaderURL: leaderURL, token: token, now: time.Now,
		http: &http.Client{Timeout: 10 * time.Second}}
}

// Poll refreshes the snapshot.
func (s *Spend) Poll(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.leaderURL+"/admin/v1/spend", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.token)
	resp, err := s.http.Do(req)
	if err != nil {
		s.mu.Lock()
		s.lastErr = err.Error()
		s.mu.Unlock()
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		e := fmt.Sprintf("leader answered %s", resp.Status)
		s.mu.Lock()
		s.lastErr = e
		s.mu.Unlock()
		return fmt.Errorf("%s", e)
	}
	var snap Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		return err
	}
	s.mu.Lock()
	changed := !sameDoors(s.snap.Gateways, snap.Gateways)
	s.snap, s.at, s.lastErr = snap, s.now(), ""
	s.place.Store(nil)
	s.mu.Unlock()
	if changed && s.OnFronts != nil {
		s.OnFronts()
	}
	return nil
}

// Position is where this door stands among the fronts that share each
// worker's slots, as it last heard them (PLAN T10.34): the leader (it serves
// /v1 itself) is front 0, then every live door sorted by id, this one included
// even before the leader has heard its first push. Every front computes the
// same order from the same list, so their shares of a worker add up to its
// slots. A door that died leaves the leader's live window within 45 s and this
// list at the next poll, so within about 55 s. Fail-static: a door that cannot
// reach the leader keeps the last list it had.
func (s *Spend) Position(self string) (rank, fronts int) {
	if p := s.place.Load(); p != nil && p.self == self {
		return p.rank, p.fronts
	}
	s.mu.RLock()
	defer s.mu.RUnlock() // kept to the end: a poll must not land between the read and the store
	doors := append([]string(nil), s.snap.Gateways...)
	if !slices.Contains(doors, self) {
		doors = append(doors, self)
	}
	slices.Sort(doors)
	p := &frontPlace{self, 1 + slices.Index(doors, self), 1 + len(doors)}
	s.place.Store(p)
	return p.rank, p.fronts
}

// sameDoors reports whether two door lists name the same doors, in any order.
func sameDoors(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	in := make(map[string]bool, len(a))
	for _, x := range a {
		in[x] = true
	}
	for _, x := range b {
		if !in[x] {
			return false
		}
	}
	return true
}

// Age is how old the held snapshot is, and the bound the leader published.
// A door holding a snapshot older than the bound is still serving; this is what
// says its door count is stale.
func (s *Spend) Age() (age time.Duration, bound time.Duration, doors int, lastErr string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.at.IsZero() {
		return 0, time.Duration(s.snap.LagBoundMS) * time.Millisecond, s.snap.Doors, s.lastErr
	}
	return s.now().Sub(s.at), time.Duration(s.snap.LagBoundMS) * time.Millisecond, s.snap.Doors, s.lastErr
}

// Run polls every SpendPollEvery until ctx is done.
func (s *Spend) Run(ctx context.Context) {
	t := time.NewTicker(SpendPollEvery)
	defer t.Stop()
	_ = s.Poll(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = s.Poll(ctx)
		}
	}
}
