package scheduler

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/agent"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// gangWorker records every call a fake worker gets.
type gangWorker struct {
	mu      sync.Mutex
	calls   []string // "METHOD path"
	fetches []nodeapi.FetchRequest
	specs   []agent.ProcessSpec
	srv     *httptest.Server
}

func newGangWorker(t *testing.T, fetchedPath string) *gangWorker {
	t.Helper()
	g := &gangWorker{}
	g.srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		g.calls = append(g.calls, r.Method+" "+r.URL.Path)
		g.mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, nodeapi.PathProcessFetch):
			var req nodeapi.FetchRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			g.mu.Lock()
			g.fetches = append(g.fetches, req)
			g.mu.Unlock()
			_ = json.NewEncoder(rw).Encode(nodeapi.FetchResponse{Path: fetchedPath})
		case strings.HasSuffix(r.URL.Path, "/v1/process/start"):
			var spec agent.ProcessSpec
			_ = json.NewDecoder(r.Body).Decode(&spec)
			g.mu.Lock()
			g.specs = append(g.specs, spec)
			g.mu.Unlock()
			_ = json.NewEncoder(rw).Encode(map[string]any{"id": spec.ID, "status": "starting"})
		case strings.HasSuffix(r.URL.Path, "/v1/process/get"):
			_ = json.NewEncoder(rw).Encode(map[string]any{"id": r.URL.Query().Get("id"), "status": "running"})
		default:
			_, _ = io.WriteString(rw, `[]`)
		}
	}))
	t.Cleanup(g.srv.Close)
	return g
}

// PLAN T33.14: a llama.cpp gang's GGUF is pulled by the coordinator's worker
// and by nobody else. The leader neither downloads it nor uploads it, and the
// rpc part gets no file at all — only the coordinator opens it.
func TestOnlyTheCoordinatorFetchesTheGangsGGUF(t *testing.T) {
	head := newGangWorker(t, "/models/glm/model-00001-of-00002.gguf")
	rpc := newGangWorker(t, "/never")
	st, err := store.OpenSQLite(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	for _, n := range []struct {
		id string
		w  *gangWorker
	}{{"head", head}, {"rpc", rpc}} {
		if err := st.Nodes().Upsert(context.Background(), store.Node{
			ID: n.id, Address: strings.TrimPrefix(n.w.srv.URL, "http://"), WorkerToken: "tok",
			State: store.NodeStateReady, LastHeartbeat: time.Now(), RAMGB: 64, BootID: "boot-" + n.id,
		}); err != nil {
			t.Fatal(err)
		}
	}
	o := New(st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir()) // a leader with a models dir it must NOT fill
	o.HTTP = &http.Client{Timeout: 2 * time.Second}
	o.pollEvery = 10 * time.Millisecond
	// The rpc-server the fake worker "starts" must be dialable: the create
	// checks every backend before it starts the coordinator.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	entry := models.Entry{
		ID: "glm", SizeBytes: 84_000_000_000,
		Source:   models.SourceSpec{Type: "huggingface", Repo: "org/glm-GGUF", File: "Q4/model-00001-of-00002.gguf"},
		Sharding: models.ShardingSpec{Required: true, DefaultShards: 2, RPCPortBase: ln.Addr().(*net.TCPAddr).Port},
	}
	done := make(chan error, 1)
	go func() {
		done <- o.CreateSharded(context.Background(), entry, "g1", 2, []string{"head", "rpc"}, Parallelism{Head: "head"})
	}()
	if err := waitDone(t, done); err != nil {
		t.Fatalf("create: %v", err)
	}

	head.mu.Lock()
	defer head.mu.Unlock()
	rpc.mu.Lock()
	defer rpc.mu.Unlock()
	if len(head.fetches) != 1 || head.fetches[0] != (nodeapi.FetchRequest{Repo: entry.Source.Repo, File: entry.Source.File}) {
		t.Errorf("the coordinator's worker must fetch the file once, by repo and path: %+v", head.fetches)
	}
	for _, c := range append(slices.Clone(head.calls), rpc.calls...) {
		if strings.Contains(c, "/v1/process/upload") || strings.Contains(c, "/v1/process/file") {
			t.Errorf("no part is uploaded to or checked for the file any more: %s", c)
		}
	}
	for _, c := range rpc.calls {
		if strings.Contains(c, nodeapi.PathProcessFetch) {
			t.Errorf("an rpc part never fetches the GGUF: %s", c)
		}
	}
	var coord *agent.ProcessSpec
	for i := range head.specs {
		if head.specs[i].Command == "llama-server" {
			coord = &head.specs[i]
		}
	}
	if coord == nil {
		t.Fatalf("no coordinator started on the head: %+v", head.specs)
	}
	if i := slices.Index(coord.Args, "-m"); i < 0 || coord.Args[i+1] != "/models/glm/model-00001-of-00002.gguf" {
		t.Errorf("the coordinator must open the path its own worker answered: %v", coord.Args)
	}
	if coord.ReadyTimeout != 43*time.Minute {
		t.Errorf("an 84 GB model needed 19 minutes to load; the coordinator got %s, want 43m", coord.ReadyTimeout)
	}
}

// A worker that predates the route is named as such, and nothing is started.
func TestACoordinatorWithoutTheFetchRouteIsNamed(t *testing.T) {
	old := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		http.NotFound(rw, r)
	}))
	t.Cleanup(old.Close)
	o := New(nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "")
	o.HTTP = &http.Client{Timeout: 2 * time.Second}
	node := store.Node{ID: "head", Address: strings.TrimPrefix(old.URL, "http://"), WorkerToken: "tok"}
	_, err := o.coordinatorGGUF(context.Background(),
		models.Entry{ID: "m", Source: models.SourceSpec{Type: "huggingface", Repo: "org/r", File: "m.gguf"}},
		coordinatorChoice{nodeID: "head", node: &node})
	if err == nil || !strings.Contains(err.Error(), "predates the route") {
		t.Fatalf("want a named 404, got %v", err)
	}
}
