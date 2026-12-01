package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// T33.9: on the way out only the slots that hold a prompt are saved; on start
// every saved slot file is restored into its slot once the engine answers.
func TestTheSlotCacheSavesHeldSlotsAndRestoresThem(t *testing.T) {
	var mu sync.Mutex
	var actions []string
	eng := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/health":
			w.WriteHeader(200)
		case r.URL.Path == "/slots" && r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`[{"id":0,"n_prompt_tokens":4096},{"id":1,"n_prompt_tokens":0},{"id":2,"n_prompt_tokens":12}]`))
		case strings.HasPrefix(r.URL.Path, "/slots/") && r.Method == http.MethodPost:
			mu.Lock()
			actions = append(actions, r.URL.Path+"?"+r.URL.RawQuery)
			mu.Unlock()
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(404)
		}
	}))
	defer eng.Close()
	dir := slotCacheDir(t.TempDir(), "org/model:Q4")
	if !strings.HasSuffix(dir, string(os.PathSeparator)) || strings.Contains(filepath.Base(filepath.Clean(dir)), "/") {
		t.Fatalf("dir %q", dir)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	s := &Server{}
	s.slotCache.Store(&slotCacheState{dir: dir, base: eng.URL})
	s.SaveSlots(context.Background())
	if strings.Join(actions, " ") != "/slots/0?action=save /slots/2?action=save" {
		t.Fatalf("saved %v", actions)
	}
	actions = nil
	for _, f := range []string{"slot-0.bin", "slot-2.bin", "notes.txt"} {
		_ = os.WriteFile(filepath.Join(dir, f), []byte("x"), 0o644)
	}
	s.restoreSlots(context.Background(), &slotCacheState{dir: dir, base: eng.URL})
	if strings.Join(actions, " ") != "/slots/0?action=restore /slots/2?action=restore" {
		t.Fatalf("restored %v", actions)
	}
	if (&Server{}).slotCache.Load() != nil {
		t.Fatal("off by default")
	}
	if !(EngineFlags{"slot_cache": "on"}).slotCacheOn() || (EngineFlags{"slot_cache": "off"}).slotCacheOn() {
		t.Fatal("flag")
	}
}
