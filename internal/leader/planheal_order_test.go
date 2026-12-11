package leader

// The heal forms a gang in the plan's order with the plan's head (PLAN
// T33.15). A create with no nodes and no head left both to the RAM order; on
// the design-partner cell (2026-12-07) that put the coordinator on an 8 GB card
// with a 16 GB card's tensor_split share, and it ran out of memory.

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// worker is a free worker that registered place (OPOD_GANG_PART); "" = none.
func placedWorker(t *testing.T, id, place string) store.Node {
	t.Helper()
	hw, err := nodeapi.EncodeHardware(nodeapi.Capabilities{GangPart: place})
	if err != nil {
		t.Fatal(err)
	}
	return store.Node{ID: id, HardwareJSON: hw}
}

func TestTheHealNamesTheGangsPartsInThePlansOrder(t *testing.T) {
	uneven := planGang{ID: "g0", Parts: 3, Head: 1, Flags: map[string]string{"tensor_split": "8,16,8"}}
	even := planGang{ID: "g0", Parts: 3}
	for _, c := range []struct {
		name    string
		g       planGang
		workers []store.Node
		nodes   []string
		head    string
		wait    string
	}{
		// The manager's create (k8s/shard.go gangHead): the head first, then
		// the other parts by their place in the plan.
		{"every part placed, head in the middle", uneven,
			[]store.Node{placedWorker(t, "n_c", "g0/2"), placedWorker(t, "n_a", "g0/0"), placedWorker(t, "n_b", "g0/1")},
			[]string{"n_b", "n_a", "n_c"}, "n_b", ""},
		{"an LWS gang: the head placed, its ranks not", even,
			[]store.Node{placedWorker(t, "n_z", "g0/*"), placedWorker(t, "n_h", "g0/0"), placedWorker(t, "n_y", "g0/*")},
			[]string{"n_h", "n_y", "n_z"}, "n_h", ""},
		{"no worker states a place: the scheduler's order, as before", uneven,
			[]store.Node{placedWorker(t, "n_a", ""), placedWorker(t, "n_b", ""), placedWorker(t, "n_c", "")},
			nil, "", ""},
		{"another gang's parts are not this gang's", even,
			[]store.Node{placedWorker(t, "n_a", "g1/0"), placedWorker(t, "n_b", "g1/1"), placedWorker(t, "n_c", "g1/2")},
			nil, "", ""},
		{"a part is missing", uneven,
			[]store.Node{placedWorker(t, "n_a", "g0/0"), placedWorker(t, "n_b", "g0/1"), placedWorker(t, "n_x", "")},
			nil, "", "2 of 3 parts"},
		{"the head's part is missing", even,
			[]store.Node{placedWorker(t, "n_a", "g0/*"), placedWorker(t, "n_b", "g0/1"), placedWorker(t, "n_c", "g0/2")},
			nil, "", "head"},
		{"two workers claim one place", even,
			[]store.Node{placedWorker(t, "n_a", "g0/0"), placedWorker(t, "n_b", "g0/0"), placedWorker(t, "n_c", "g0/2")},
			nil, "", "both state place 0"},
		{"a place past the gang's last part", even,
			[]store.Node{placedWorker(t, "n_a", "g0/0"), placedWorker(t, "n_b", "g0/1"), placedWorker(t, "n_c", "g0/3")},
			nil, "", "another plan"},
		{"a positional split over parts with no fixed place", planGang{ID: "g0", Parts: 2, Flags: map[string]string{"tensor_split": "16,8"}},
			[]store.Node{placedWorker(t, "n_h", "g0/0"), placedWorker(t, "n_r", "g0/*")},
			nil, "", "by position"},
		// An LWS rank knows its node once it runs: the plan's part on that node.
		{"an LWS gang with a split: the rank is the part on its node", planGang{ID: "g0", Parts: 3, Head: 1, Nodes: []string{"node-a", "node-b", "node-c"}, Flags: map[string]string{"tensor_split": "8,16,8"}},
			[]store.Node{placedWorker(t, "n_r2", "g0/@node-c"), placedWorker(t, "n_h", "g0/1"), placedWorker(t, "n_r1", "g0/@node-a")},
			[]string{"n_h", "n_r1", "n_r2"}, "n_h", ""},
		{"a node the plan puts two parts on does not say which", planGang{ID: "g0", Parts: 3, Nodes: []string{"node-a", "node-b", "node-b"}, Flags: map[string]string{"tensor_split": "8,8,8"}},
			[]store.Node{placedWorker(t, "n_h", "g0/0"), placedWorker(t, "n_x", "g0/@node-b"), placedWorker(t, "n_y", "g0/@node-b")},
			nil, "", "by position"},
		{"the default gang's id may be left out", planGang{Parts: 2},
			[]store.Node{placedWorker(t, "n_b", "/1"), placedWorker(t, "n_a", store.DefaultGangID+"/0")},
			[]string{"n_a", "n_b"}, "n_a", ""},
	} {
		got := orderGang(c.g, c.workers)
		if !reflect.DeepEqual(got.nodes, c.nodes) || got.head != c.head {
			t.Errorf("%s: nodes %v head %q, want %v %q (wait %q)", c.name, got.nodes, got.head, c.nodes, c.head, got.wait)
		}
		if (c.wait == "") != (got.wait == "") || !strings.Contains(got.wait, c.wait) {
			t.Errorf("%s: wait %q, want one naming %q", c.name, got.wait, c.wait)
		}
	}
}

// A gang that cannot be formed yet keeps its absence clock: when its last
// part states its place, the heal forms it on that pass, not one window later.
func TestAGangWaitingForItsPartsKeepsItsClock(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	specs := []planGang{{ID: "g0", Parts: 2}}
	absent := map[string]time.Time{"g0": now.Add(-2 * healAfter)}
	if _, _, ok := pickGangToHeal(specs, map[string]int{}, 2, absent, now, func(planGang) bool { return false }); ok {
		t.Fatal("a gang that cannot be formed was picked")
	}
	if _, _, ok := pickGangToHeal(specs, map[string]int{}, 2, absent, now, func(planGang) bool { return true }); !ok {
		t.Fatal("the clock was lost while the gang waited")
	}
}

// The plan's head is read from the file: the part on the node `head` names.
func TestPlanWatcherReadsTheGangsHead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "plan.json")
	plan := `{"revision": 2, "model": {"id": "m", "engine": "llamacpp"},
	  "shardGroups": [
	    {"id": "g0", "head": "node-c", "parts": [{"node": "node-b"}, {"node": "node-c"}, {"node": "node-d"}], "parallelism": {"pipeline": 3}},
	    {"id": "g1", "parts": [{"node": "node-e"}, {"node": "node-f"}], "parallelism": {"pipeline": 2}}]}`
	if err := os.WriteFile(path, []byte(plan), 0o600); err != nil {
		t.Fatal(err)
	}
	srv := planWatcherServer(t, path)
	srv.StartPlanWatcher(t.Context())
	specs := srv.plan.gangSpecs()
	if len(specs) != 2 || specs[0].Head != 1 || specs[1].Head != 0 {
		t.Fatalf("heads read %+v, want g0 on part 1 and g1 on its first part", specs)
	}
	if !reflect.DeepEqual(specs[0].Nodes, []string{"node-b", "node-c", "node-d"}) {
		t.Fatalf("part nodes read %v", specs[0].Nodes)
	}
}

func TestParseGangPart(t *testing.T) {
	for in, want := range map[string]struct {
		gang string
		idx  int
		node string
		ok   bool
	}{
		"g0/0": {"g0", 0, "", true}, "g0/12": {"g0", 12, "", true}, "g0/*": {"g0", nodeapi.GangPartAny, "", true}, "/1": {"", 1, "", true},
		"g0/@node-b": {"g0", nodeapi.GangPartAny, "node-b", true},
		"g0":         {}, "g0/": {}, "g0/-1": {}, "g0/01": {}, "g0/x": {}, "g0/@": {}, "a/b/1": {},
	} {
		gang, idx, node, ok := nodeapi.ParseGangPart(in)
		if ok != want.ok || gang != want.gang || idx != want.idx || node != want.node {
			t.Errorf("%q: %q %d %q %v", in, gang, idx, node, ok)
		}
	}
}
