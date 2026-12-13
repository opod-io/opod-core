package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// PLAN T33.14: the coordinator's worker pulls a gang's GGUF into its own models
// directory — a file inside a repo folder included — and answers the path; a
// second ask finds the file and pulls nothing.
func TestProcessFetchPullsIntoTheWorkersModelsDir(t *testing.T) {
	const body = "GGUF-weights"
	var gets int32
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/org/repo/resolve/main/Q4/m.gguf") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		if r.Method == http.MethodGet {
			atomic.AddInt32(&gets, 1)
			_, _ = w.Write([]byte(body))
		}
	}))
	t.Cleanup(hub.Close)
	dir := t.TempDir()
	const token = "sk-test"
	srv := &Server{Token: token, ModelsDir: dir, HFEndpoint: hub.URL}
	mux := http.NewServeMux()
	mux.HandleFunc(nodeapi.PathProcessFetch, srv.auth(srv.processFetch))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	ask := func(req nodeapi.FetchRequest) (int, nodeapi.FetchResponse, string) {
		b, _ := json.Marshal(req)
		r, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+nodeapi.PathProcessFetch, bytes.NewReader(b))
		auth.SignRequest(r, "node-a", token)
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out nodeapi.FetchResponse
		var raw bytes.Buffer
		_, _ = raw.ReadFrom(resp.Body)
		_ = json.Unmarshal(raw.Bytes(), &out)
		return resp.StatusCode, out, raw.String()
	}
	for i := 0; i < 2; i++ {
		code, out, raw := ask(nodeapi.FetchRequest{Repo: "org/repo", File: "Q4/m.gguf"})
		if code != http.StatusOK || out.Path != filepath.Join(dir, "m.gguf") {
			t.Fatalf("ask %d: %d %s", i+1, code, raw)
		}
		if got, _ := os.ReadFile(out.Path); string(got) != body {
			t.Fatalf("the file on disk is %q", got)
		}
	}
	if n := atomic.LoadInt32(&gets); n != 1 {
		t.Errorf("the second ask must find the file, not pull it again: %d pulls", n)
	}
	if code, _, raw := ask(nodeapi.FetchRequest{Repo: "org/repo", File: "../etc/m.gguf"}); code < 400 {
		t.Errorf("a path out of the repo must be refused: %d %s", code, raw)
	}
	if code, _, _ := ask(nodeapi.FetchRequest{Repo: "org/repo"}); code != http.StatusBadRequest {
		t.Errorf("a request without a file is a 400, got %d", code)
	}
}
