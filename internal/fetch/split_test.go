package fetch

// A split GGUF (`<prefix>-00001-of-00003.gguf`, gguf-split's naming) is ONE
// model in several files, and most of them sit in a folder of their repo
// (`Q4_K_M/…`). llama.cpp loads it from the first part's path and opens the
// rest beside it. A fetch that pulled only the part a plan named left the
// engine with a fraction of the weights.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// splitHub serves files by their path in the repo and records each GET.
func splitHub(t *testing.T, files map[string]string) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name, ok := strings.CutPrefix(r.URL.Path, "/org/repo/resolve/main/")
		body, found := files[name]
		if !ok || !found {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		if r.Method == http.MethodHead {
			return
		}
		mu.Lock()
		got = append(got, name)
		mu.Unlock()
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), got...) }
}

func TestASplitGGUFFetchesEveryPartAndAnswersTheFirst(t *testing.T) {
	files := map[string]string{
		"Q4/m-Q4-00001-of-00003.gguf": "part one",
		"Q4/m-Q4-00002-of-00003.gguf": "part two",
		"Q4/m-Q4-00003-of-00003.gguf": "part three",
	}
	hub, gets := splitHub(t, files)
	dir := t.TempDir()
	for _, named := range []string{"Q4/m-Q4-00001-of-00003.gguf", "Q4/m-Q4-00002-of-00003.gguf"} {
		p, err := GGUF(context.Background(), "org/repo", named, dir, Options{Endpoint: hub.URL})
		if err != nil {
			t.Fatalf("%s: %v", named, err)
		}
		if p != filepath.Join(dir, "m-Q4-00001-of-00003.gguf") {
			t.Fatalf("%s answered %s: llama.cpp is given the FIRST part, from the top of the models directory", named, p)
		}
	}
	for name, body := range files {
		b, err := os.ReadFile(filepath.Join(dir, filepath.Base(name)))
		if err != nil || string(b) != body {
			t.Fatalf("%s on disk: %q %v", name, b, err)
		}
	}
	if g := gets(); len(g) != 3 {
		t.Fatalf("each part pulled once, the second call pulling nothing: %v", g)
	}
	if e, _ := os.ReadDir(filepath.Join(dir, "Q4")); len(e) != 0 {
		t.Fatal("the repo's folder reached the models directory")
	}
}

func TestAMissingPartFailsTheFetch(t *testing.T) {
	hub, _ := splitHub(t, map[string]string{
		"m-00001-of-00002.gguf": "part one",
	})
	if _, err := GGUF(context.Background(), "org/repo", "m-00001-of-00002.gguf", t.TempDir(), Options{Endpoint: hub.URL, LockWait: time.Second}); err == nil || !strings.Contains(err.Error(), "part 2 of 2") {
		t.Fatalf("a model missing a part is not fetched: %v", err)
	}
}

func TestASplitRefusesOneDigestForManyFiles(t *testing.T) {
	_, err := GGUF(context.Background(), "org/repo", "m-00001-of-00002.gguf", t.TempDir(), Options{Endpoint: "http://127.0.0.1:1", SHA256: strings.Repeat("a", 64)})
	if err == nil || !strings.Contains(err.Error(), "one sha256 cannot verify 2 files") {
		t.Fatalf("got %v", err)
	}
}

func TestARepoFileCannotEscapeTheModelsDirectory(t *testing.T) {
	for _, f := range []string{"../m.gguf", "a/../../m.gguf", "/etc/m.gguf", "a//m.gguf", "./m.gguf", `a\m.gguf`, "a/", ""} {
		if _, err := GGUF(context.Background(), "org/repo", f, t.TempDir(), Options{Endpoint: "http://127.0.0.1:1"}); err == nil {
			t.Errorf("%q was accepted", f)
		}
	}
}

func TestSplitNames(t *testing.T) {
	for _, c := range []struct {
		file   string
		prefix string
		total  int
		ok     bool
	}{
		{"GLM-4.6-UD-IQ1_M-00001-of-00003.gguf", "GLM-4.6-UD-IQ1_M", 3, true},
		{"m-00003-of-00003.gguf", "m", 3, true},
		{"m-00004-of-00003.gguf", "", 0, false}, // past the last part
		{"m-00001-of-00001.gguf", "", 0, false}, // one part is not a split
		{"m-00000-of-00002.gguf", "", 0, false},
		{"m-1-of-2.gguf", "", 0, false},
		{"m.gguf", "", 0, false},
	} {
		prefix, _, total, ok := splitGGUF(c.file)
		if ok != c.ok || prefix != c.prefix || total != c.total {
			t.Errorf("%s: %q %d %v", c.file, prefix, total, ok)
		}
	}
	if got := HFFileURL("http://hub", "org/repo", "", "Q4 K/m.gguf"); got != "http://hub/org/repo/resolve/main/Q4%20K/m.gguf" {
		t.Errorf("a folder's slash stays a slash, each segment escaped: %s", got)
	}
}

// The control plane keeps a model by the file its plan names, which for a
// split model is one part: every part of it is kept.
func TestPruneKeepsEveryPartOfASplitModelInUse(t *testing.T) {
	dir := t.TempDir()
	old := time.Now().Add(-100 * time.Hour)
	var parts []string
	for n := 1; n <= 3; n++ {
		parts = append(parts, cached(t, dir, splitPart("m", n, 3), 16, true, old))
	}
	other := cached(t, dir, splitPart("other", 1, 2), 16, true, old)
	if _, err := Prune(PruneRequest{Dir: dir, Keep: []string{"Q4/m-00001-of-00003.gguf"}}); err != nil {
		t.Fatal(err)
	}
	for _, p := range parts {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s pruned: the endpoint serving it would restart into a partial model", filepath.Base(p))
		}
	}
	if _, err := os.Stat(other); !os.IsNotExist(err) {
		t.Fatal("a split model nobody keeps survived")
	}
}
