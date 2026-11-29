package agent

import (
	"reflect"
	"strings"
	"testing"
)

// T33.2: the catalog's reasoning parser reaches vLLM and SGLang; off, an
// extra that names one, a non-token name and an engine with no such flag
// add nothing.
func TestReasoningParserArgsPerEngine(t *testing.T) {
	for _, c := range []struct {
		engine, parser, mode, extra string
		want                        []string
	}{
		{"vllm", "deepseek_r1", "", "", []string{"--reasoning-parser", "deepseek_r1"}},
		{"sglang", "deepseek-r1", "auto", "", []string{"--reasoning-parser", "deepseek-r1"}},
		{"vllm", "qwen3", "off", "", nil},
		{"vllm", "qwen3", "OFF", "", nil},
		{"vllm", "qwen3", "", "--reasoning-parser=mine", nil},
		{"vllm", "qwen3; rm", "", "", nil},
		{"vllm", "", "", "", nil},
		{"llamacpp", "qwen3", "", "", nil},
	} {
		if got := ReasoningParserArgs(c.engine, c.parser, c.mode, c.extra); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%+v: got %v", c, got)
		}
	}
}

func TestTheLaunchCarriesTheCatalogsReasoningParser(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	hook := func(id, engine string) string {
		if id != "qwen3-8b" {
			return ""
		}
		return "qwen3"
	}
	v, err := (&Server{ReasoningParser: hook}).vllmCmdline("Qwen/Qwen3-8B", "qwen3-8b", "127.0.0.1", 8000)
	if err != nil || !strings.Contains(v, "'--reasoning-parser' 'qwen3'") {
		t.Errorf("vllm: %v\n%s", err, v)
	}
	s, err := (&Server{ReasoningParser: hook}).sglangCmdline("Qwen/Qwen3-8B", "qwen3-8b", "127.0.0.1", 30000)
	if err != nil || !strings.Contains(s, "'--reasoning-parser' 'qwen3'") {
		t.Errorf("sglang: %v\n%s", err, s)
	}
	off, err := (&Server{ReasoningParser: hook, EngineFlags: EngineFlags{"reasoning": "off"}}).vllmCmdline("Qwen/Qwen3-8B", "qwen3-8b", "127.0.0.1", 8000)
	if err != nil || strings.Contains(off, "reasoning-parser") {
		t.Errorf("off: %v\n%s", err, off)
	}
	other, _ := (&Server{ReasoningParser: hook}).vllmCmdline("x/y", "llama-3.1-8b", "127.0.0.1", 8000)
	if strings.Contains(other, "reasoning-parser") {
		t.Errorf("a model the catalog names no parser for: %s", other)
	}
	if got := strings.Join(EngineFlags{"reasoning": "off"}.LlamaServerArgs(), " "); !strings.Contains(got, "--reasoning-format none") {
		t.Errorf("llama.cpp off: %q", got)
	}
	if got := strings.Join(EngineFlags{"reasoning": "auto"}.LlamaServerArgs(), " "); strings.Contains(got, "reasoning-format") {
		t.Errorf("llama.cpp auto is its own default: %q", got)
	}
}
