package agent

import (
	"os"
	"path/filepath"
	"testing"
)

// A model the engine pulled by repo name sits in the Hugging Face hub cache.
// The worker reads the served model's defaults there: "not known" kept a new
// prefill/decode pair from splitting anything (PLAN T16.14, found live).
func TestSamplingDefaultsOfAModelTheEnginePulledItself(t *testing.T) {
	hub := filepath.Join(t.TempDir(), "hub")
	write := func(path, body string) {
		t.Helper()
		p := filepath.Join(hub, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	none := func(repo, sha string) { write("models--"+repo+"/snapshots/"+sha+"/config.json", "{}") }

	write("models--org--plain/refs/main", "aaa\n")
	write("models--org--plain/snapshots/aaa/generation_config.json", `{"temperature":0.6}`)
	write("models--org--plain/snapshots/bbb/generation_config.json", `{"repetition_penalty":1.3}`)
	write("models--org--penalty/refs/main", "aaa")
	write("models--org--penalty/snapshots/aaa/generation_config.json", `{"repetition_penalty":1.1}`)
	write("models--org--nofile/refs/main", "aaa")
	none("org--nofile", "aaa")
	write("models--org--nofile/.no_exist/aaa/generation_config.json", "")
	write("models--org--late/refs/main", "aaa")
	none("org--late", "aaa")

	t.Setenv("HF_HUB_CACHE", hub)
	for _, c := range []struct {
		name, model, revision string
		want                  SamplingDefaults
	}{
		{"no penalty named", "org/plain", "", SamplingDefaults{Known: true, RepetitionPenalty: 1}},
		{"the pinned commit, not main", "org/plain", "bbb", SamplingDefaults{Known: true, RepetitionPenalty: 1.3}},
		{"a commit that was not pulled", "org/plain", "ccc", SamplingDefaults{}},
		{"the model's own penalty", "org/penalty", "", SamplingDefaults{Known: true, RepetitionPenalty: 1.1}},
		{"the repo has no such file", "org/nofile", "", SamplingDefaults{Known: true, RepetitionPenalty: 1}},
		{"the file has not arrived yet", "org/late", "", SamplingDefaults{}},
		{"never pulled", "org/absent", "", SamplingDefaults{}},
		{"not a repo name", "a-catalog-id", "", SamplingDefaults{}},
		{"a path out of the cache", "../plain", "", SamplingDefaults{}},
	} {
		s := &Server{ModelsDir: t.TempDir(), ModelRevision: c.revision}
		if got := s.samplingDefaultsOf(c.model); got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}

	// HF_HOME is what the worker images set.
	t.Setenv("HF_HUB_CACHE", "")
	t.Setenv("HF_HOME", filepath.Dir(hub))
	if got := (&Server{ModelsDir: t.TempDir()}).samplingDefaultsOf("org/plain"); !got.Known {
		t.Errorf("HF_HOME/hub was not read: %+v", got)
	}
}
