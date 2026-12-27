package agent

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

// deafSupervisor notices a refusing engine within a fraction of a second.
func deafSupervisor(t *testing.T) *Supervisor {
	t.Helper()
	s := NewSupervisor(nil)
	s.deafFor, s.deafEvery = 200*time.Millisecond, 10*time.Millisecond
	t.Cleanup(s.StopAll)
	return s
}

func listenOn(t *testing.T, addr string) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// The child stays alive whatever its port does — the test holds the port.
func startAlive(t *testing.T, s *Supervisor, addr string) int {
	t.Helper()
	info, err := s.Start(context.Background(), ProcessSpec{ID: "engine", Command: "/bin/sh", Args: []string{"-c", "exec sleep 60"},
		ServeAddr: addr, Restart: true, RestartBackoff: time.Minute}) // the back-off outlives the test: the ended state stays readable
	if err != nil {
		t.Fatal(err)
	}
	return info.PID
}

func stillUp(t *testing.T, s *Supervisor, pid int, why string) {
	t.Helper()
	if p, ok := s.Get("engine"); !ok || p.Status != "running" || p.PID != pid || p.Restarts != 0 {
		t.Fatalf("%s must be left alone: %+v", why, p)
	}
}

// PLAN T10.41: an engine that closed its port and did not exit held its
// requests for as long as their clients waited, under a worker that said
// `serving`. It is ended as a crash, and the exit says why.
func TestAnEngineThatStopsListeningIsEndedAsACrash(t *testing.T) {
	s := deafSupervisor(t)
	ln := listenOn(t, "127.0.0.1:0")
	addr := ln.Addr().String()
	pid := startAlive(t, s, addr)
	time.Sleep(3 * s.deafFor)
	stillUp(t, s, pid, "a listening engine that says nothing (a long prefill)")
	_ = ln.Close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		p, ok := s.Get("engine")
		if !ok {
			t.Fatal("the record is gone")
		}
		if p.RestartPending {
			if !strings.Contains(p.ExitErr, "stopped listening on "+addr) {
				t.Fatalf("the exit must say why: %q", p.ExitErr)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never ended: %+v", p)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st := engineState(s); st == nil || st.State != "restarting" {
		t.Fatalf("the heartbeat must say restarting: %+v", st)
	}
}

func TestAnEngineThatIsStillLoadingIsNotEnded(t *testing.T) {
	s := deafSupervisor(t)
	ln := listenOn(t, "127.0.0.1:0")
	addr := ln.Addr().String()
	_ = ln.Close()
	pid := startAlive(t, s, addr)
	time.Sleep(4 * s.deafFor)
	stillUp(t, s, pid, "an engine that has never accepted a connection")
}

func TestAShortRefusalIsNotTheEnd(t *testing.T) {
	s := deafSupervisor(t)
	s.deafFor = 2 * time.Second
	ln := listenOn(t, "127.0.0.1:0")
	addr := ln.Addr().String()
	pid := startAlive(t, s, addr)
	time.Sleep(200 * time.Millisecond)
	_ = ln.Close()
	time.Sleep(300 * time.Millisecond)
	listenOn(t, addr)
	time.Sleep(2500 * time.Millisecond) // past deafFor counted from the first refusal
	stillUp(t, s, pid, "an engine that listens again")
}

// Every engine a worker launches is watched on the address its driver dials;
// a process that serves no HTTP (an rpc-server, a Ray daemon) is not.
func TestLaunchedEnginesAreWatched(t *testing.T) {
	t.Setenv("PATH", "/usr/bin:/bin") // no engine here: only what was asked for is read
	t.Setenv("TMPDIR", t.TempDir())
	s := &Server{ModelsDir: t.TempDir(), Supervisor: deafSupervisor(t), Aliases: &Aliases{}}
	for id, l := range map[string]struct {
		launch func(string, string) error
		addr   string
	}{
		"vllm-serve":   {s.launchVLLM, "127.0.0.1:8000"},
		"sglang-serve": {s.launchSGLang, "127.0.0.1:30000"},
		"trtllm-serve": {s.launchTRTLLM, "127.0.0.1:8000"},
	} {
		if err := l.launch("org/model", "m"); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if got := s.Supervisor.procs[id].spec.ServeAddr; got != l.addr {
			t.Errorf("%s is watched on %q, want %q", id, got, l.addr)
		}
	}
	for _, c := range []struct{ path, want string }{{"/health", "127.0.0.1:50052"}, {"", ""}} {
		p, err := s.Supervisor.register(ProcessSpec{ID: "part" + c.path, Command: "x", HealthPort: 50052, HealthPath: c.path})
		if err != nil {
			t.Fatal(err)
		}
		if p.spec.ServeAddr != c.want {
			t.Errorf("health path %q: watched on %q, want %q", c.path, p.spec.ServeAddr, c.want)
		}
	}
}
