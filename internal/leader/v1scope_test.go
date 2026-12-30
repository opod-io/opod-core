package leader

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/store"
)

// A node key is the join token every worker holds: it registers and heartbeats,
// and nothing else. /v1 checked that the key existed and not its scope, so a
// token read off any GPU host could spend the fleet's tokens (T10.49). Every
// /v1 route is asked, so a new one cannot arrive outside the gate.
func TestInferenceRefusesANodeKey(t *testing.T) {
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	cfg := config.Default()
	cfg.Auth.RequireKeys = true
	srv := NewServer(cfg, st, &stubLeaderEngine{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	ts := httptest.NewServer(srv.routes())
	t.Cleanup(ts.Close)

	keys := map[string]string{}
	for _, scope := range []string{"admin", "user", "node"} {
		plain, rec, err := auth.Generate(scope, scope, "")
		if err != nil {
			t.Fatal(err)
		}
		if err := st.APIKeys().Create(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
		keys[scope] = plain
	}
	call := func(method, path, key string) (int, string) {
		req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader(`{"model":"m","messages":[]}`))
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	for _, rt := range []struct{ method, path string }{
		{"GET", "/v1/models"}, {"POST", "/v1/chat/completions"}, {"POST", "/v1/embeddings"},
		{"POST", "/v1/rerank"}, {"POST", "/v1/messages"}, {"POST", "/v1/messages/count_tokens"},
	} {
		code, body := call(rt.method, rt.path, keys["node"])
		if code != http.StatusForbidden || !strings.Contains(body, "opod token create") {
			t.Errorf("%s %s with a node key: %d %s, want 403 naming the key to create", rt.method, rt.path, code, body)
		}
		for _, scope := range []string{"admin", "user"} {
			if code, body := call(rt.method, rt.path, keys[scope]); code == http.StatusForbidden || code == http.StatusUnauthorized {
				t.Errorf("%s %s with a %s key: %d %s", rt.method, rt.path, scope, code, body)
			}
		}
	}
	// The join path is where a node key belongs, and it still opens it.
	if code, body := call("POST", "/admin/v1/nodes/heartbeat", keys["node"]); code == http.StatusForbidden || code == http.StatusUnauthorized {
		t.Errorf("heartbeat with a node key: %d %s", code, body)
	}
}
