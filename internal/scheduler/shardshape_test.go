package scheduler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/store"
)

// PLAN T24.167: a shape the backend cannot run is refused BEFORE the model's
// serving gang is torn down. Until then llama.cpp's --tp and a vLLM/SGLang
// split that did not match the gang were judged inside formGang, after
// replacePrior had already stopped every gang of the model.
func TestARefusedShapeLeavesTheServingGangAlone(t *testing.T) {
	llama := models.Entry{ID: "big-model", Source: models.SourceSpec{Type: "huggingface", Repo: "vendor/Big-GGUF", File: "big.gguf"},
		Sharding: models.ShardingSpec{Required: true, DefaultShards: 2}}
	noWeights := llama
	noWeights.Source = models.SourceSpec{Type: "file"}
	vllm := vllmEntry()
	for _, c := range []struct {
		name  string
		entry models.Entry
		par   Parallelism
		says  []string
	}{
		{"llama.cpp with a tensor split", llama, Parallelism{TP: 2}, []string{"tp=2", "llama.cpp RPC", "drop --tp", "sharding.engine vllm or sglang"}},
		{"llama.cpp with no weights", noWeights, Parallelism{}, []string{"names no weights", "source.path"}},
		{"vLLM tp that does not divide the gang", vllm, Parallelism{TP: 3}, []string{"tp=3", "tensor sizes that fit: 1, 2"}},
		{"vLLM tp × pp over the gang", vllm, Parallelism{TP: 2, PP: 2}, []string{"tp=2 × pp=2", "tensor sizes that fit: 1, 2"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w0, w1 := newFakeWorker(t, 0), newFakeWorker(t, 0)
			o, _, nodes := sglangFixture(t, w0, w1)
			ctx := context.Background()
			serving := store.Shard{ID: "s-serving", ModelID: c.entry.ID, GangID: store.DefaultGangID, Role: "coordinator",
				NodeID: nodes[0].ID, Address: nodes[0].Address, ProcessID: "s-serving", Status: "ready", CreatedAt: time.Now(), LastSeen: time.Now()}
			if err := o.Store.Shards().Create(ctx, serving); err != nil {
				t.Fatal(err)
			}

			err := o.CreateSharded(ctx, c.entry, "", 0, []string{nodes[0].ID, nodes[1].ID}, c.par)
			if !errors.Is(err, ErrUnplaceable) {
				t.Fatalf("want a refusal (ErrUnplaceable, a 409), got %v", err)
			}
			for _, s := range c.says {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("the refusal does not say %q: %v", s, err)
				}
			}
			rows, _ := o.Store.Shards().GetByModel(ctx, c.entry.ID)
			if len(rows) != 1 || rows[0].ID != serving.ID {
				t.Errorf("the serving gang's rows changed: %+v", rows)
			}
			for i, w := range []*startedProcs{w0, w1} {
				if n := len(w.commands()); n != 0 {
					t.Errorf("worker %d: a refused create started %d processes", i, n)
				}
				w.mu.Lock()
				stopped := append([]string(nil), w.stopped...)
				w.mu.Unlock()
				if len(stopped) != 0 {
					t.Errorf("worker %d: a refused create stopped %v", i, stopped)
				}
			}
		})
	}
}

// The same check answers the CLI's --dry-run without a worker or a network.
func TestCheckShardShapePassesWhatTheBackendsRun(t *testing.T) {
	llama := models.Entry{ID: "m", Source: models.SourceSpec{Type: "file", Path: "/models/m.gguf"}, Sharding: models.ShardingSpec{Required: true}}
	sglang := vllmEntry()
	sglang.Sharding.Engine = "sglang"
	for _, c := range []struct {
		name  string
		entry models.Entry
		parts int
		par   Parallelism
	}{
		{"llama.cpp layers", llama, 3, Parallelism{}},
		{"vLLM default split", vllmEntry(), 2, Parallelism{}},
		{"vLLM tensor across both", vllmEntry(), 2, Parallelism{TP: 2}},
		{"SGLang pipeline", sglang, 2, Parallelism{PP: 2}},
		{"two GPUs a part", vllmEntry(), 2, Parallelism{TP: 4, DevicesPerRank: 2}},
	} {
		if err := CheckShardShape(c.entry, c.parts, c.par); err != nil {
			t.Errorf("%s: refused a shape the backend runs: %v", c.name, err)
		}
	}
	if got := fittingTP(2, 2); got != "2, 4" {
		t.Errorf("fittingTP(2 parts × 2) = %q, want \"2, 4\"", got)
	}
}
