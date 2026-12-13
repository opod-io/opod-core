package scheduler

// A leader→worker call signs as the node and sends no token (PLAN T10.24): the
// worker's API is plain HTTP inside the cluster, so a token in an
// Authorization header would cross the network in clear text on every call.

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/store"
)

func TestLeaderCallsToAWorkerCarrySignaturesAndNoToken(t *testing.T) {
	const token = "worker-token-for-test"
	var (
		mu   sync.Mutex
		seen []string // "<path> sig=<bool> authorization=<value>"
	)
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, verr := auth.VerifyRequest(r, func(string) (string, error) { return token, nil })
		mu.Lock()
		seen = append(seen, r.URL.Path+" verified="+map[bool]string{true: "yes", false: "no"}[verr == nil]+" authorization="+r.Header.Get("Authorization"))
		mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/unload") {
			_, _ = io.WriteString(w, `{"status":"unloaded","model":"example/Qwen-GGUF"}`)
			return
		}
		_, _ = io.WriteString(w, `{"status":"ready"}`)
	}))
	defer worker.Close()

	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	if err := st.Nodes().Upsert(ctx, store.Node{ID: "w1", Address: strings.TrimPrefix(worker.URL, "http://"),
		WorkerToken: token, State: store.NodeStateReady, LastHeartbeat: time.Now()}); err != nil {
		t.Fatal(err)
	}
	o := New(st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
	entry := models.Entry{ID: "qwen-gguf", Source: models.SourceSpec{Type: "huggingface", Repo: "example/Qwen-GGUF", File: "q.gguf"}}
	if err := o.PlaceOnNodes(ctx, entry, []string{"w1"}, false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := o.UnloadFromNode(ctx, entry, "w1"); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) < 2 {
		t.Fatalf("the worker saw %d calls, want a load and an unload: %v", len(seen), seen)
	}
	for _, s := range seen {
		if !strings.Contains(s, "verified=yes") || !strings.HasSuffix(s, "authorization=") {
			t.Errorf("want every call signed and carrying no Authorization header: %s", s)
		}
	}
}
