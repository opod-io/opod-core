package catalog

import (
	"testing"

	"gopkg.in/yaml.v3"
)

// PLAN T33.11: hidden_size is read from every embedded entry that records it,
// and never stands in for heads × head_dim where those disagree (Qwen3-8B:
// 32 heads × 128 = 4096 = hidden; Gemma-4 12B is not that product).
func TestHiddenSizeIsRecordedAndDecoded(t *testing.T) {
	recorded := 0
	for _, name := range Names() {
		b, err := Read(name)
		if err != nil {
			t.Fatal(err)
		}
		var e Entry
		if err := yaml.Unmarshal(b, &e); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if e.Architecture.HiddenSize < 0 {
			t.Errorf("%s: hidden_size %d", name, e.Architecture.HiddenSize)
		}
		if e.Architecture.HiddenSize > 0 {
			recorded++
		}
		if e.ID == "qwen3-8b" && e.Architecture.HiddenSize != 4096 {
			t.Errorf("qwen3-8b hidden_size = %d, want 4096 (Qwen/Qwen3-8B config.json)", e.Architecture.HiddenSize)
		}
	}
	if recorded < 40 {
		t.Errorf("only %d entries record hidden_size: the catalog fills it from each model's config.json", recorded)
	}
}
