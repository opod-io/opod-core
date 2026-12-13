package agent

// A worker accepts a request signed as the node, and refuses its own token
// sent as a bearer — the token must never be what travels (PLAN T10.24).

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/opod-io/opod-core/internal/auth"
)

func TestTheWorkerAcceptsOnlyASignedRequest(t *testing.T) {
	const token = "worker-token-for-test"
	srv := &Server{Token: token}
	h := srv.auth(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for _, tc := range []struct {
		name string
		set  func(r *http.Request)
		want int
	}{
		{"signed", func(r *http.Request) { auth.SignRequest(r, "node-a", token) }, http.StatusNoContent},
		{"its own token as a bearer", func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+token) }, http.StatusUnauthorized},
		{"signed with another token", func(r *http.Request) { auth.SignRequest(r, "node-a", "not-the-token") }, http.StatusUnauthorized},
		{"nothing", func(*http.Request) {}, http.StatusUnauthorized},
	} {
		r := httptest.NewRequest(http.MethodPost, "/v1/model/load", nil)
		tc.set(r)
		w := httptest.NewRecorder()
		h(w, r)
		if w.Code != tc.want {
			t.Errorf("%s: %d, want %d (%s)", tc.name, w.Code, tc.want, w.Body.String())
		}
	}
}
