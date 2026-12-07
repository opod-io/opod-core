package agent

import (
	"testing"

	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// PLAN T33.11: vLLM 0.33.0's startup profile, as the design-partner cell's
// workers printed it, becomes the heartbeat's EngineMemory — a served start
// and a start that failed on the KV cache, and a relaunch that starts over.
func TestEngineMemoryReadsVLLMsStartupProfile(t *testing.T) {
	served := []string{
		`(APIServer pid=88) INFO 12-06 13:52:07 [startup.py:96] non-default args: {'model_tag': 'Qwen/Qwen3-0.6B', 'max_num_seqs': 256}`,
		`(EngineCore pid=180) INFO 12-06 13:52:30 [model_runner.py:428] Model loading took 1.12 GiB memory and 2.897554 seconds`,
		`(EngineCore pid=180) INFO 12-06 13:52:53 [gpu_worker.py:772] Available KV cache memory: 0.95 GiB`,
		`(EngineCore pid=180) INFO 12-06 13:52:58 [gpu_worker.py:1003] CUDA graph pool memory: 0.18 GiB (actual), 0.32 GiB (estimated), difference: 0.13 GiB (74.2%).`,
		`(EngineCore pid=180) INFO 12-06 13:52:58 [gpu_worker.py:1066] Free memory on device (5.81/7.66 GiB) on startup. Desired GPU memory utilization is (0.41, 3.14 GiB). Actual usage is 1.36 GiB for consumed memory (weights + non-torch), 0.83 GiB for peak activation, and 0.18 GiB for CUDAGraph memory. Replace gpu_memory_utilization config with ` + "`--kv-cache-memory=666562233`" + ` (0.62 GiB) to fit`,
	}
	failed := []string{
		`(EngineCore pid=220) INFO 12-05 12:55:03 [model_runner.py:428] Model loading took 2.5 GiB memory and 3.622846 seconds`,
		`(EngineCore pid=220) INFO 12-05 12:55:30 [gpu_worker.py:772] Available KV cache memory: -0.38 GiB`,
		`(EngineCore pid=220) ERROR 12-05 12:55:30 [core.py:1584] ValueError: No available memory for the cache blocks. Try increasing ` + "`gpu_memory_utilization`",
	}
	var e engineMemory
	if e.get() != nil {
		t.Fatal("no figure before the engine prints one")
	}
	for _, l := range failed {
		e.observeVLLM(l)
	}
	if got, want := *e.get(), (nodeapi.EngineMemory{WeightsGiB: 2.5, KVGiB: -0.38, Failed: true}); got != want {
		t.Errorf("failed start: %+v, want %+v", got, want)
	}
	for _, l := range served { // the supervisor's relaunch: a new record, not the old refusal
		e.observeVLLM(l)
	}
	want := nodeapi.EngineMemory{PoolGiB: 3.14, WeightsGiB: 1.12, ConsumedGiB: 1.36, ActivationGiB: 0.83, GraphsGiB: 0.18, KVGiB: 0.95}
	if got := *e.get(); got != want {
		t.Errorf("served start: %+v, want %+v", got, want)
	}
	e.reset()
	if e.get() != nil {
		t.Error("a launch forgets the last process's figure")
	}
	var nilMem *engineMemory
	if nilMem.get() != nil {
		t.Error("nil is safe")
	}
}
