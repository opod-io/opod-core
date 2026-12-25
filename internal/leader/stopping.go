package leader

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// How a leader, a gateway and a door stop (PLAN T28.19). The invariant: a
// process that is stopping serves for as long as traffic is still sent to it,
// and it leaves as soon as its last request is answered.
//
//  1. The stop is announced: /readyz answers 503, a stream that has no end of
//     its own (the prefix relay) ends, and every answer asks its caller to
//     close the connection, so the caller's next one reaches a successor.
//  2. Under a manager the listeners stay open for stopAccept. A Service learns
//     that a pod is terminating at the moment the pod itself does, and a
//     listener closed at once refuses the connections still on their way.
//  3. The listeners close, open requests finish, and what is left at
//     stopRequests is cut.
//  4. What serving depended on ends last: the registry mirror, the load
//     samples and the usage push, whose final flush then holds every record.
//
// The three bounds sum to less than Kubernetes' default grace period of 30 s,
// so the end is this process's own and never a SIGKILL.
const (
	stopAccept   = 5 * time.Second
	stopRequests = 23 * time.Second // from the signal, stopAccept included
	stopFlush    = 5 * time.Second
)

// stopper is one process's stop, shared by every listener it has.
type stopper struct {
	once   sync.Once
	begun  chan struct{}
	accept time.Duration // step 2's length
}

// newStopper accepts for nothing extra on a laptop, where no Service sends
// traffic here and Ctrl-C should be quick.
func newStopper(managed bool) *stopper {
	p := &stopper{begun: make(chan struct{})}
	if managed {
		p.accept = stopAccept
	}
	return p
}

func (p *stopper) stopping() bool {
	select {
	case <-p.begun:
		return true
	default:
		return false
	}
}

// wrap makes every answer given while stopping the last one on its
// connection: HTTP/1.1 closes it, and HTTP/2 turns the header into a GOAWAY.
func (p *stopper) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.stopping() {
			w.Header().Set("Connection", "close")
		}
		next.ServeHTTP(w, r)
	})
}

// stop runs steps 1 to 3 and returns once no server has a request left.
func (p *stopper) stop(requests time.Duration, srvs ...*http.Server) error {
	ctx, cancel := context.WithTimeout(context.Background(), requests)
	defer cancel()
	p.once.Do(func() { close(p.begun) })
	time.Sleep(p.accept)
	errs := make([]error, len(srvs))
	var wg sync.WaitGroup
	for i, srv := range srvs {
		wg.Go(func() {
			if err := srv.Shutdown(ctx); err != nil {
				_ = srv.Close()
				errs[i] = fmt.Errorf("requests still open after %s were cut: %w", requests, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// whileServing runs a loop that serving depends on. Its context ends after the
// last request, not at the signal, and Shutdown waits for the loop to return.
func (s *Server) whileServing(loop func(context.Context)) {
	s.loops.Go(func() { loop(s.serving) })
}

// stopLoops is step 4.
func (s *Server) stopLoops() {
	s.endServing()
	done := make(chan struct{})
	go func() { s.loops.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(stopFlush):
		s.log.Warn("stopped before every usage record was pushed", "waited", stopFlush)
	}
}
