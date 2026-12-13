package router

// The leader's REQUEST PATH to a worker authenticates as the node.
//
// Every leader→worker call signs (auth.SignRequest) and sends no token: the
// worker's API is plain HTTP inside the cluster and accepts the signature only
// (T10.24). The router's client once put the worker token in an Authorization
// header and nothing else, so a worker configured HMAC-only answered 401 to
// every completion — found on the design-partner cell on 2026-09-21. Until
// T10.24 every call also sent the token as a bearer "for one transition
// release", in clear text on every request.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/opod-io/opod-core/internal/auth"
	_ "github.com/opod-io/opod-core/internal/engines/all"
)

func TestTheRouterSignsItsCallsToAWorker(t *testing.T) {
	// Not an `sk-orc-…` literal on purpose: the push scan looks for that shape, and
	// a tripwire that learns to ignore test fixtures stops being a tripwire.
	const nodeID, token = "n_worker1", "worker-token-for-test"
	var gotHeader, gotBearer string
	// A worker accepts ONLY the signature.
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get(auth.HMACHeader)
		gotBearer = r.Header.Get("Authorization")
		if _, err := auth.VerifyRequest(r, func(string) (string, error) { return token, nil }); err != nil {
			http.Error(w, "unauthorized (HMAC required; bearer disabled): "+err.Error(), http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"m"}]}`))
	}))
	defer worker.Close()

	rt := New(nil, nil)
	eng := rt.getOrCreateRemote(nodeID, strings.TrimPrefix(worker.URL, "http://"), token, "")
	if err := eng.Health(context.Background()); err != nil {
		t.Fatalf("a signed call to an HMAC-only worker must be accepted: %v", err)
	}
	if gotHeader == "" {
		t.Error("the router sent no " + auth.HMACHeader + " header — an HMAC-only worker refuses every request")
	}
	if gotBearer != "" {
		t.Errorf("the worker token crossed the wire as %q; a signed call carries no Authorization header", gotBearer)
	}
}
