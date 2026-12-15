package leader

import (
	"context"
	"testing"
	"time"
)

// PLAN T10.34: every front — the leader and each live door — admits against
// its share of a worker's slots, so N fronts together cannot send a worker N
// times its slots.

// The shares of every front add up to the worker's slots exactly, each front
// gets n/fronts or one more, and the extra slots land on different fronts for
// different workers. Only a worker with fewer slots than fronts is
// overcommitted, by 1 per front.
func TestDoorShareSplitsSlotsExactly(t *testing.T) {
	keys := []string{"w1", "w2", "node-a", "node-b", "gang/llama/g0", "gang/llama/g1", "x", "y"}
	for fronts := 1; fronts <= 5; fronts++ {
		for n := 0; n <= 20; n++ {
			extraAt := map[int]bool{}
			for _, key := range keys {
				sum := 0
				for rank := range fronts {
					got := doorShare(n, rank, fronts, key)
					sum += got
					if n >= fronts && got != n/fronts && got != n/fronts+1 {
						t.Errorf("doorShare(%d slots, front %d of %d, %q) = %d, want %d or %d", n, rank, fronts, key, got, n/fronts, n/fronts+1)
					}
					if n >= fronts && got == n/fronts+1 {
						extraAt[rank] = true
					}
				}
				want := n
				if n > 0 && n < fronts {
					want = fronts // every front keeps 1
				}
				if sum != want {
					t.Errorf("%d slots over %d fronts (%q): shares add up to %d, want %d", n, fronts, key, sum, want)
				}
			}
			if n >= fronts && fronts > 1 && n%fronts != 0 && len(extraAt) < 2 {
				t.Errorf("%d slots over %d fronts: the extra slots always land on the same front %v", n, fronts, extraAt)
			}
		}
	}
	if got := doorShare(8, 0, 1, "w1"); got != 8 {
		t.Errorf("the leader alone holds every slot, got %d", got)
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

func TestFourSlotsAndThreeFrontsAddUpToFour(t *testing.T) {
	srv := slottedLeader(t, 4, PolicyAdmission{})
	now := time.Now()
	srv.gateways.beat("door-1", 0, 0, now)
	srv.gateways.beat("door-2", 0, 0, now)
	srv.capacityChanged()
	// The leader is front 0; 4 slots over 3 fronts are 2, 1, 1 in some
	// rotation, so the leader holds 1 or 2 and the three hold 4 together.
	want := doorShare(4, 0, 3, "w1")
	if total := want + doorShare(4, 1, 3, "w1") + doorShare(4, 2, 3, "w1"); total != 4 {
		t.Fatalf("the three fronts' shares of 4 slots add up to %d", total)
	}
	if c := srv.capacityFor(context.Background(), "m"); c.slots != want {
		t.Fatalf("4 slots over the leader and two doors: the leader's share is %d, got %d", want, c.slots)
	}
	if n, ok := srv.routerSlots("w1"); !ok || n != want {
		t.Errorf("the router's picker reads the same share: %d %v", n, ok)
	}
	if f := srv.admissionFairness(2); f["slot_scope"] != "split" || f["slot_front"] != 0 || f["slot_fronts"] != 3 {
		t.Errorf("/gatewayz states the split, this front and the fronts: %v", f)
	}
}
