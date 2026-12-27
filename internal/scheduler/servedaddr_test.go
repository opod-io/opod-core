package scheduler

import (
	"context"
	"strings"
	"testing"
)

// PLAN T10.41: the one process of a gang that answers requests names its
// address, so its worker ends it when it stops listening. Its other ranks and
// the Ray daemons serve nothing and name none.
func TestOnlyAGangsHeadNamesTheAddressItServes(t *testing.T) {
	check := func(name, head string, w0, w1 *startedProcs) {
		t.Helper()
		served := 0
		for _, s := range w0.specs {
			if s.ServeAddr == "" {
				continue
			}
			served++
			if !strings.HasPrefix(s.ServeAddr, "127.0.0.1:") || !strings.Contains(strings.Join(s.Args, " "), head) ||
				!strings.Contains(strings.Join(s.Args, " "), "--port "+strings.TrimPrefix(s.ServeAddr, "127.0.0.1:")) {
				t.Errorf("%s: %s serves on %q: %v", name, s.ID, s.ServeAddr, s.Args)
			}
		}
		if served != 1 {
			t.Errorf("%s: %d processes on the head name an address, want 1", name, served)
		}
		for _, s := range w1.specs {
			if s.ServeAddr != "" {
				t.Errorf("%s: %s serves nothing but names %q", name, s.ID, s.ServeAddr)
			}
		}
	}
	a0, a1 := newFakeWorker(t, 0), newFakeWorker(t, 0)
	o, entry, nodes := sglangFixture(t, a0, a1)
	if err := o.CreateSharded(context.Background(), entry, "g0", 0, []string{nodes[0].ID, nodes[1].ID}, Parallelism{}); err != nil {
		t.Fatal(err)
	}
	check("sglang", "sglang.launch_server", a0, a1)

	b0, b1 := newFakeWorker(t, 0), newFakeWorker(t, 0)
	o, ids := expertFixture(t, b0, b1)
	if err := o.CreateSharded(context.Background(), vllmEntry(), "g0", 0, ids, Parallelism{}); err != nil {
		t.Fatal(err)
	}
	check("vllm over ray", "vllm serve", b0, b1)

	c0, c1 := newFakeWorker(t, 0), newFakeWorker(t, 0)
	o, ids = expertFixture(t, c0, c1)
	if err := o.CreateSharded(context.Background(), vllmEntry(), "g0", 0, ids, Parallelism{Expert: true}); err != nil {
		t.Fatal(err)
	}
	check("vllm experts", "vllm serve", c0, c1)
}
