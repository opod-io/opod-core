package leader

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/agent"
	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/store"
)

// The join token crosses the network once, on register. Every later call of a
// worker carries a signature only, and that signature is worth exactly what the
// token is worth: a revoked or expired token stops its worker (T10.49).
func TestAWorkerSendsItsTokenOnlyToRegister(t *testing.T) {
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	srv := NewServer(config.Default(), st, &stubLeaderEngine{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	bearers := map[string]string{}
	routes := srv.routes()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bearers[r.URL.Path] = r.Header.Get("Authorization")
		routes.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	token, rec, err := auth.Generate("join", "node", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := st.APIKeys().Create(ctx, rec); err != nil {
		t.Fatal(err)
	}
	a := &agent.Agent{NodeID: "w1", LeaderURL: ts.URL, Token: token, HTTP: ts.Client(), Address: "http://192.0.2.1:8081", BootID: "b1"}

	// A leader that does not know the worker sends it back to register, as
	// after a leader restart whose registry lives in memory.
	if code, _ := a.Heartbeat(ctx); code != http.StatusUnauthorized {
		t.Fatalf("heartbeat before register: %d, want 401", code)
	}
	if err := a.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if code, err := a.Heartbeat(ctx); err != nil {
		t.Fatalf("signed heartbeat: %d %v", code, err)
	}
	if bearers["/admin/v1/nodes/register"] != "Bearer "+token {
		t.Error("register did not carry the token")
	}
	if got := bearers["/admin/v1/nodes/heartbeat"]; got != "" {
		t.Error("a heartbeat carried the token")
	}

	signed := func(method, path, id, secret string) int {
		req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader(`{"id":"`+id+`"}`))
		auth.SignRequest(req, id, secret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	for _, c := range []struct {
		name, method, path, id, secret string
		want                           int
	}{
		{"signed with another secret", "POST", "/admin/v1/nodes/heartbeat", "w1", "wrong", http.StatusUnauthorized},
		{"blocks of a known worker", "POST", "/admin/v1/nodes/kv-blocks", "w1", token, http.StatusOK},
		{"blocks of an unknown worker", "POST", "/admin/v1/nodes/kv-blocks", "w9", token, http.StatusUnauthorized},
		{"register on a signature", "POST", "/admin/v1/nodes/register", "w1", token, http.StatusUnauthorized},
		{"an admin route on a signature", "GET", "/admin/v1/nodes", "w1", token, http.StatusUnauthorized},
	} {
		if got := signed(c.method, c.path, c.id, c.secret); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}

	if err := st.APIKeys().Revoke(ctx, rec.ID); err != nil {
		t.Fatal(err)
	}
	if code, _ := a.Heartbeat(ctx); code != http.StatusUnauthorized {
		t.Errorf("heartbeat signed with a revoked token: %d, want 401", code)
	}

	// A leader that forgot the worker and a token that is dead at the same
	// time: the worker must exit to read its new token, not retry for ever.
	if err := st.Nodes().Delete(ctx, "w1"); err != nil {
		t.Fatal(err)
	}
	a.HeartbeatInterval, a.Log = time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil))
	loopCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := a.Loop(loopCtx); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Errorf("a dead token on a leader that forgot the worker: %v, want an exit", err)
	}
}
