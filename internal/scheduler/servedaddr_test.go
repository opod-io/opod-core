package scheduler

import (
	"context"
	"net"
	"slices"
	"strings"
	"testing"
)

// PLAN T10.41: the one process of a gang that answers requests names its
// address, so its worker ends it when it stops listening. Its other ranks and
// the Ray daemons serve nothing and name none; they name the address they reach
// the head on instead, which their stop waits for (T31.13).
func TestOnlyAGangsHeadNamesTheAddressItServes(t *testing.T) {
	check := func(name, head string, w0, w1 *startedProcs) {
		t.Helper()
		headArgs := ""
		for _, s := range w0.specs {
			headArgs += strings.Join(s.Args, " ")
		}
		for _, s := range append(slices.Clone(w0.specs), w1.specs...) {
			host, port, _ := net.SplitHostPort(s.GangHead)
			switch {
			case s.ServeAddr != "" && s.GangHead != "":
				t.Errorf("%s: %s serves and still names a head %q", name, s.ID, s.GangHead)
			case s.ServeAddr == "" && (host != "127.0.0.1" || port == "" || !strings.Contains(headArgs, port)):
				t.Errorf("%s: %s names head %q, which the head does not listen on: %s", name, s.ID, s.GangHead, headArgs)
			}
		}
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
