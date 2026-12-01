package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// llama.cpp slot cache (PLAN T33.9). With the worker flag `slot_cache: on`,
// llama-server is started with --slot-save-path on the models volume (one
// directory per model), the worker saves every slot that holds a prompt on the
// way out — after its goodbye, before the engine is stopped — and restores the
// saved slots once the engine answers again. A restart or a park then does not
// throw away a long system prompt's prefill. Best-effort both ways: a slot that
// cannot be saved or restored costs one cold prefill, never a failed start.

// slotCacheState is the running llama-server's cache: where it saves and how
// to reach it. nil when the cache is off.
type slotCacheState struct {
	dir  string // with a trailing slash: llama-server joins it to a file name as text
	base string // http://host:port
}

// slotSaveTimeout bounds the whole save on the way out, far inside a pod's
// default 30 s grace period (the goodbye takes up to 3 s before it).
const slotSaveTimeout = 15 * time.Second

var unsafeDirChars = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// slotCacheDir is the save directory for model under modelsDir.
func slotCacheDir(modelsDir, model string) string {
	return filepath.Join(modelsDir, "slots", unsafeDirChars.ReplaceAllString(model, "_")) + string(os.PathSeparator)
}

// slotCacheOn says whether the plan turned the cache on.
func (f EngineFlags) slotCacheOn() bool {
	v, _ := f.get("slot_cache")
	return strings.EqualFold(strings.TrimSpace(v), "on")
}

// SaveSlots saves every slot that holds a prompt (T33.9). Called once, on the
// way out, while llama-server still runs.
func (s *Server) SaveSlots(ctx context.Context) {
	sc := s.slotCache.Load()
	if sc == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), slotSaveTimeout)
	defer cancel()
	var slots []struct {
		ID      int `json:"id"`
		NPrompt int `json:"n_prompt_tokens"`
	}
	if err := slotGetJSON(ctx, sc.base+"/slots", &slots); err != nil {
		s.logf("slot cache: list slots: %v — nothing saved", err)
		return
	}
	saved := 0
	for _, sl := range slots {
		if sl.NPrompt <= 0 {
			continue
		}
		if err := slotAction(ctx, sc.base, sl.ID, "save"); err != nil {
			s.logf("slot cache: save slot %d: %v", sl.ID, err)
			continue
		}
		saved++
	}
	s.logf("slot cache: saved %d slot(s) to %s", saved, sc.dir)
}

// restoreSlots waits for the engine to answer, then restores each saved slot
// file into its slot (T33.9). Runs once per launch, in the background.
func (s *Server) restoreSlots(ctx context.Context, sc *slotCacheState) {
	entries, err := os.ReadDir(sc.dir)
	if err != nil || len(entries) == 0 {
		return
	}
	deadline := time.Now().Add(15 * time.Minute) // a multi-GB load first
	for !slotHealthy(ctx, sc.base) {
		if time.Now().After(deadline) || ctx.Err() != nil {
			s.logf("slot cache: the engine never answered — no slot restored")
			return
		}
		time.Sleep(2 * time.Second)
	}
	restored := 0
	for _, e := range entries {
		id, ok := slotFileID(e.Name())
		if !ok {
			continue
		}
		if err := slotAction(ctx, sc.base, id, "restore"); err != nil {
			s.logf("slot cache: restore slot %d: %v", id, err)
			continue
		}
		restored++
	}
	s.logf("slot cache: restored %d slot(s) from %s", restored, sc.dir)
}

// slotFileName is the file a slot saves to; slotFileID reads it back.
func slotFileName(id int) string { return "slot-" + strconv.Itoa(id) + ".bin" }

func slotFileID(name string) (int, bool) {
	if !strings.HasPrefix(name, "slot-") || !strings.HasSuffix(name, ".bin") {
		return 0, false
	}
	id, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(name, "slot-"), ".bin"))
	return id, err == nil && id >= 0
}

func slotAction(ctx context.Context, base string, id int, action string) error {
	body := strings.NewReader(fmt.Sprintf(`{"filename":%q}`, slotFileName(id)))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/slots/%d?action=%s", base, id, action), body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return fmt.Errorf("%s: HTTP %d: %s", action, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}

func slotGetJSON(ctx context.Context, url string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", url, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(v)
}

func slotHealthy(ctx context.Context, base string) bool {
	hctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(hctx, http.MethodGet, base+"/health", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}
