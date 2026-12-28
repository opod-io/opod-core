package agent

import (
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/opod-io/opod-core/internal/fetch"
)

// Sampling defaults (PLAN T16.9, feature pd_handoff): the model's own
// generation_config.json, which vLLM applies to every request that does not
// set a field itself. The leader asks before it splits a request across a
// prefill/decode pair, because vLLM's decode answers differently after a
// remote prefill whenever a repetition penalty is on (vLLM #63693) — and for
// a request that names none, the penalty in force is this file's.
//
// Read from the directory the engine loads (modelSource, the same lookup its
// launcher uses), so it is the file of the bytes being served. A model the
// engine pulls by repo name is in the Hugging Face hub cache instead, at the
// commit its branch pointed to when it was pulled (hubSnapshot): an endpoint's
// first start serves from there, and answering "not known" kept a new
// prefill/decode pair from splitting anything until its first rollout. A model
// in neither place is "not known": the leader then does not split, which is
// always correct.

// SamplingDefaults is the worker's answer. Known is false when the worker
// cannot read the served model's configuration; RepetitionPenalty is then 0.
type SamplingDefaults struct {
	Known             bool    `json:"known"`
	RepetitionPenalty float64 `json:"repetition_penalty,omitempty"`
}

// samplingDefaultsOf reads the served model's defaults. A directory with no
// generation_config.json is known: the engine's own default applies, which
// is no penalty.
func (s *Server) samplingDefaultsOf(model string) SamplingDefaults {
	native := model
	if s.Aliases != nil {
		native = s.Aliases.Native(model)
	}
	dir := s.modelSource(native)
	hub := !filepath.IsAbs(dir)
	if hub {
		var ok bool
		if dir, ok = hubSnapshot(hubCacheDir(), native, s.ModelRevision); !ok {
			return SamplingDefaults{}
		}
	}
	b, err := os.ReadFile(filepath.Join(dir, "generation_config.json"))
	if errors.Is(err, fs.ErrNotExist) {
		// The hub library pulls file by file, so one that is missing may only be
		// late. It marks a file the repo does not have under .no_exist.
		if hub {
			marker := filepath.Join(dir, "..", "..", ".no_exist", filepath.Base(dir), "generation_config.json")
			if _, err := os.Stat(marker); err != nil {
				return SamplingDefaults{}
			}
		}
		return SamplingDefaults{Known: true, RepetitionPenalty: 1}
	}
	if err != nil {
		return SamplingDefaults{}
	}
	var gc struct {
		RepetitionPenalty *float64 `json:"repetition_penalty"`
	}
	if json.Unmarshal(b, &gc) != nil {
		return SamplingDefaults{}
	}
	if gc.RepetitionPenalty == nil {
		return SamplingDefaults{Known: true, RepetitionPenalty: 1}
	}
	return SamplingDefaults{Known: true, RepetitionPenalty: *gc.RepetitionPenalty}
}

// hubCacheDir is where the Hugging Face hub library keeps what it pulls: the
// engine's process reads the same variables.
func hubCacheDir() string {
	if d := os.Getenv("HF_HUB_CACHE"); d != "" {
		return d
	}
	if d := os.Getenv("HF_HOME"); d != "" {
		return filepath.Join(d, "hub")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".cache", "huggingface", "hub")
}

// hubSnapshot is the hub cache's directory of repo (<org>/<name>) at revision:
// a commit, or the branch or tag refs/<revision> records the commit of; "" is
// main, as the library reads it.
func hubSnapshot(cache, repo, revision string) (string, bool) {
	org, name, ok := strings.Cut(repo, "/")
	if cache == "" || !ok || org == "" || name == "" || strings.ContainsAny(repo, "\\") || strings.Contains(repo, "..") || strings.Contains(name, "/") {
		return "", false
	}
	if revision = strings.TrimSpace(revision); revision == "" {
		revision = "main"
	}
	if fetch.ValidRevision(revision) != nil {
		return "", false
	}
	root := filepath.Join(cache, "models--"+org+"--"+name)
	commit := revision
	if b, err := os.ReadFile(filepath.Join(root, "refs", filepath.FromSlash(revision))); err == nil {
		commit = strings.TrimSpace(string(b))
	}
	dir := filepath.Join(root, "snapshots", filepath.Base(commit))
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		return "", false
	}
	return dir, true
}

// samplingDefaults serves GET /v1/sampling-defaults?model=<id>.
func (s *Server) samplingDefaults(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
		return
	}
	model := r.URL.Query().Get("model")
	if model == "" {
		http.Error(w, "model required", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.samplingDefaultsOf(model))
}
