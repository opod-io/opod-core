package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// Fail-static: a door keeps enforcing the last thing the brain said, and says
// how stale it is rather than pretending it is current.
func TestAnUnreachableLeaderLeavesTheLastSnapshotStanding(t *testing.T) {
	ctx := context.Background()
	var down atomic.Bool
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if down.Load() {
			http.Error(w, "nope", http.StatusServiceUnavailable)
			return
		}
		// "keys" is what an older leader still sends; a door ignores it.
		fmt.Fprint(w, `{"ts":1,"doors":3,"lag_bound_ms":10000,
		  "keys":[{"api_key_id":"k1","tokens_today":10,"quota_daily_tokens":100,"rpm_limit":90,"rpm_share":30}]}`)
	}))
	defer leader.Close()
	s := NewSpend(leader.URL, "tok")
	clock := time.Now()
	s.now = func() time.Time { return clock }
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	down.Store(true)
	clock = clock.Add(time.Minute)
	if err := s.Poll(ctx); err == nil {
		t.Error("a failed poll must report the failure")
	}
	// Still standing: the last snapshot's door count is kept, and the door can
	// say how stale it is.
	age, bound, doors, lastErr := s.Age()
	if age < time.Minute || bound != 10*time.Second || doors != 3 || lastErr == "" {
		t.Errorf("a door must be able to say how stale it is and why: age=%v bound=%v doors=%d err=%q", age, bound, doors, lastErr)
	}
}

// PLAN T10.34: a door's place among the fronts — the leader first, then the
// live doors by id, itself included before the leader has heard it; a poll
// that changes the door list says so (OnFronts), one that does not stays quiet.
func TestADoorCountsTheFrontsItSharesSlotsWith(t *testing.T) {
	ctx := context.Background()
	var body atomic.Value
	body.Store(`{"ts":1,"doors":1,"lag_bound_ms":10000}`)
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, body.Load().(string))
	}))
	defer leader.Close()
	s := NewSpend(leader.URL, "tok")
	var signals atomic.Int32
	s.OnFronts = func() { signals.Add(1) }

	if r, n := s.Position("door-a"); r != 1 || n != 2 {
		t.Errorf("before any poll: the leader and this door (front 1 of 2), got %d of %d", r, n)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if r, n := s.Position("door-a"); r != 1 || n != 2 || signals.Load() != 0 {
		t.Errorf("no doors heard yet: the leader and this door, no signal; got %d of %d, %d signals", r, n, signals.Load())
	}
	body.Store(`{"ts":2,"doors":2,"gateways":["door-a","door-b"],"lag_bound_ms":10000}`)
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if r, n := s.Position("door-a"); r != 1 || n != 3 || signals.Load() != 1 {
		t.Errorf("the leader and two doors: front 1 of 3 and one signal; got %d of %d, %d signals", r, n, signals.Load())
	}
	if r, n := s.Position("door-b"); r != 2 || n != 3 {
		t.Errorf("door-b sorts after door-a: front 2 of 3, got %d of %d", r, n)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if signals.Load() != 1 {
		t.Errorf("the same door list must not signal again: %d", signals.Load())
	}
	if r, n := s.Position("door-0"); r != 1 || n != 4 {
		t.Errorf("a door the leader has not heard yet counts itself, in id order: front 1 of 4, got %d of %d", r, n)
	}
}
