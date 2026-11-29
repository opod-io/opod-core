package models

import (
	"slices"
	"testing"
)

// T33.2: every reasoning_parser in the bundled catalog is a name the pinned
// engine accepts (vLLM v0.33.0 vllm/reasoning/__init__.py, SGLang v0.5.21
// ReasoningParser.DetectorMap) and sits on a reasoning model — a misspelt
// name stops the engine at start.
func TestTheCatalogsReasoningParsersAreTheEnginesNames(t *testing.T) {
	known := map[string][]string{
		"vllm":   {"deepseek_r1", "deepseek_v3", "deepseek_v4", "glm45", "glm47", "openai_gptoss", "kimi_k2", "qwen3", "mimo", "step3", "nemotron_v3"},
		"sglang": {"deepseek-r1", "deepseek-v3", "deepseek-v4", "glm45", "gpt-oss", "kimi_k2", "qwen3", "mimo", "step3", "nemotron_3"},
	}
	entries, err := BundledCatalog()
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		for engine, p := range e.ReasoningParser {
			n++
			if !slices.Contains(known[engine], p) {
				t.Errorf("%s: %s reasoning parser %q is not one of the pin's", e.ID, engine, p)
			}
			if ReasoningParser(&e, engine) != p {
				t.Errorf("%s: names a reasoning parser without the reasoning capability", e.ID)
			}
		}
	}
	if n == 0 {
		t.Fatal("no entry names a reasoning parser")
	}
	if ReasoningParser(&Entry{ReasoningParser: map[string]string{"vllm": "qwen3"}}, "vllm") != "" {
		t.Error("a non-reasoning model gets no parser")
	}
}
