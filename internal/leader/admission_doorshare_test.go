package leader

import (
	"context"
	"testing"
	"time"
)

// PLAN T10.34: every front — the leader and each live door — admits against
// its share of a worker's slots, so N fronts together cannot send a worker N
// times its slots.

func TestDoorShareDividesSlotsRoundingUp(t *testing.T) {
	for _, c := range []struct{ slots, fronts, want int }{
		{8, 1, 8}, // the leader alone holds every slot
		{8, 2, 4},
		{4, 3, 2}, // rounded up: a front never gets less than its fair part
		{1, 3, 1}, // at least 1, or a front could never use the worker
		{5, 2, 3},
		{0, 2, 0}, // no slots stated stays none (ungoverned is decided elsewhere)
	} {
		if got := doorShare(c.slots, c.fronts); got != c.want {
			t.Errorf("doorShare(%d slots, %d fronts) = %d, want %d", c.slots, c.fronts, got, c.want)
		}
	}
}

// A leader with one live door admits half of a worker's 8 slots; when the
// door leaves the live window, the next worker heartbeat grants the request
// that was waiting — the survivor's share grew back to 8, and nothing was
// refused meanwhile.
func TestALeaderAdmitsItsShareAndGrowsWhenADoorLeaves(t *testing.T) {
	srv := slottedLeader(t, 8, PolicyAdmission{})
	ctx := context.Background()
	srv.gateways.beat("door-1", 0, 0, time.Now())
	srv.capacityChanged()

	if c := srv.capacityFor(ctx, "m"); c.slots != 4 {
		t.Fatalf("8 slots, the leader and one door: this front's share is 4, got %d", c.slots)
	}
	var held []func()
	for range 4 {
		held = append(held, admitNow(t, srv, classStandard, "f"))
	}
	out := make(chan admitted, 1)
	admitAs(srv, ctx, "fifth", classStandard, "f", out)
	select {
	case a := <-out:
		t.Fatalf("a fifth request on a share of 4 must wait, got %+v", a)
	case <-time.After(150 * time.Millisecond):
	}

	// The door stops pushing: it leaves the count by the clock.
	srv.gateways.mu.Lock()
	srv.gateways.lastSeen["door-1"] = time.Now().Add(-gatewayLiveFor - time.Second)
	srv.gateways.mu.Unlock()
	beat(t, srv, "w1", 8)
	select {
	case a := <-out:
		if a.why != "" {
			t.Fatalf("the waiting request must be granted, not refused: %q", a.why)
		}
		held = append(held, a.release)
	case <-time.After(3 * time.Second):
		t.Fatal("the door left the count, yet the waiting request was not granted")
	}
	if c := srv.capacityFor(ctx, "m"); c.slots != 8 {
		t.Errorf("the leader alone again holds all 8 slots, got %d", c.slots)
	}
	for _, rel := range held {
		rel()
	}
}

func TestFourSlotsAndThreeFrontsGiveTwoEach(t *testing.T) {
	srv := slottedLeader(t, 4, PolicyAdmission{})
	now := time.Now()
	srv.gateways.beat("door-1", 0, 0, now)
	srv.gateways.beat("door-2", 0, 0, now)
	srv.capacityChanged()
	if c := srv.capacityFor(context.Background(), "m"); c.slots != 2 {
		t.Fatalf("4 slots over the leader and two doors: 2 each, got %d", c.slots)
	}
	if n, ok := srv.routerSlots("w1"); !ok || n != 2 {
		t.Errorf("the router's picker reads the same share: %d %v", n, ok)
	}
	if f := srv.admissionFairness(2); f["slot_scope"] != "split" || f["slot_fronts"] != 3 {
		t.Errorf("/gatewayz states the split and the fronts: %v", f)
	}
}
