package agent

// An engine that stopped listening is ended (PLAN T10.41).
//
// A process can close its port and stay alive. vLLM 0.33 does on SIGTERM: it
// kills its EngineCore, closes the port and waits for its clients, who wait
// for it. Measured on the design-partner cell (2026-12-25): eight of eight
// chats hung for the client's whole 150 s with no error, the worker reported
// its engine `serving` throughout, and the engine came back only when the last
// client left. No exit means the reaper has nothing to act on.
//
// So each generation of an engine is watched on the address it serves
// (ProcessSpec.ServeAddr). Once that address has accepted a connection and then
// refuses every one for deafFor, the process group is killed. That is a crash
// like any other: the open streams end in an error, and the restart rules of
// the spec apply.
//
// Only a REFUSED connection counts, because only that says nothing listens. A
// long prefill, a full accept queue or a stopped process gives a timeout, and
// an engine that is still loading has not accepted anything yet; all of them
// are left alone.

import (
	"errors"
	"fmt"
	"net"
	"syscall"
	"time"
)

const (
	// deafFor is how long an engine's address refuses before the engine is
	// ended: long enough for no healthy server, short enough that a caller on
	// it hears within 20 s.
	deafFor = 15 * time.Second
	// deafEvery is how often the address is dialled.
	deafEvery = 2 * time.Second
)

// watchDeaf dials the process's serving address until its generation exits.
func (s *Supervisor) watchDeaf(p *Process, gen int, addr string, exited <-chan struct{}) {
	t := time.NewTicker(s.deafEvery)
	defer t.Stop()
	accepted := false
	var refusedSince time.Time
	for {
		select {
		case <-exited:
			return
		case <-t.C:
		}
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		switch {
		case err == nil:
			_ = conn.Close()
			accepted, refusedSince = true, time.Time{}
		case !errors.Is(err, syscall.ECONNREFUSED):
			refusedSince = time.Time{} // no answer is not a refusal
		case !accepted: // still loading
		case refusedSince.IsZero():
			refusedSince = time.Now()
		case time.Since(refusedSince) >= s.deafFor:
			s.endDeaf(p, gen, addr, exited)
			return
		}
	}
}

// endDeaf kills one generation and records why, for superviseExit to report.
// A process being stopped, or already gone, is left to whoever ended it.
func (s *Supervisor) endDeaf(p *Process, gen int, addr string, exited <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopping || p.generation != gen {
		return
	}
	select {
	case <-exited:
		return
	default:
	}
	p.endedWhy = fmt.Errorf("it stopped listening on %s without exiting; ended after %s of refused connections", addr, s.deafFor)
	s.log.Warn("engine stopped listening but did not exit — ending it", "id", p.spec.ID, "pid", p.Info.PID, "addr", addr, "refused_for", s.deafFor)
	p.cancel() // kills the whole group (cmd.Cancel)
}
