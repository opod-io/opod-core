package agent

import (
	"regexp"
	"strconv"
	"sync"

	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// What vLLM says its card's memory went to when it starts (PLAN T33.11). The
// control plane sizes a vLLM worker with a formula fitted to a handful of
// cell runs; this is the measured figure it learns from instead, read from the
// engine's own startup profile and carried on the heartbeat
// (nodeapi.EngineState.Memory).
//
// The lines, as vLLM 0.33.0 prints them (gpu_worker.py, model_runner.py):
//
//	Model loading took 1.12 GiB memory and 2.897554 seconds
//	Available KV cache memory: 0.95 GiB              (negative on a failed start)
//	Free memory on device (5.81/7.66 GiB) on startup. Desired GPU memory
//	utilization is (0.41, 3.14 GiB). Actual usage is 1.36 GiB for consumed
//	memory (weights + non-torch), 0.83 GiB for peak activation, and 0.18 GiB
//	for CUDAGraph memory. …
//	ValueError: No available memory for the cache blocks. …
//
// A start that fails on the KV cache prints the first two and the refusal,
// never the "Actual usage" line — and a failed start is the one a planner
// most needs to learn from, so every line is read on its own.
var (
	reVLLMWeights = regexp.MustCompile(`Model loading took (-?[0-9.]+) GiB`)
	reVLLMKV      = regexp.MustCompile(`Available KV cache memory: (-?[0-9.]+) GiB`)
	reVLLMPool    = regexp.MustCompile(`Desired GPU memory utilization is \([0-9.]+, (-?[0-9.]+) GiB\)`)
	reVLLMUsage   = regexp.MustCompile(`Actual usage is (-?[0-9.]+) GiB for consumed memory.*?, (-?[0-9.]+) GiB for peak activation, and (-?[0-9.]+) GiB for CUDAGraph memory`)
	reVLLMNoKV    = regexp.MustCompile(`No available memory for the cache blocks`)
)

// engineMemory keeps the last start's figures. reset is called on every
// launch, so a figure never outlives the engine process that printed it.
type engineMemory struct {
	mu  sync.Mutex
	m   nodeapi.EngineMemory
	set bool
}

func (e *engineMemory) reset() {
	e.mu.Lock()
	e.m, e.set = nodeapi.EngineMemory{}, false
	e.mu.Unlock()
}

// observeVLLM reads one line of vLLM's output (a ProcessSpec.OnLine).
func (e *engineMemory) observeVLLM(line string) {
	num := func(s string) float64 { f, _ := strconv.ParseFloat(s, 64); return f }
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case reVLLMUsage.MatchString(line):
		m := reVLLMUsage.FindStringSubmatch(line)
		e.m.ConsumedGiB, e.m.ActivationGiB, e.m.GraphsGiB = num(m[1]), num(m[2]), num(m[3])
		if p := reVLLMPool.FindStringSubmatch(line); p != nil {
			e.m.PoolGiB = num(p[1])
		}
	case reVLLMKV.MatchString(line):
		e.m.KVGiB = num(reVLLMKV.FindStringSubmatch(line)[1])
	case reVLLMWeights.MatchString(line):
		// The first line of every start, so a supervisor's relaunch (a
		// context refit, a crash) begins a new record rather than keeping the
		// last start's refusal.
		e.m = nodeapi.EngineMemory{WeightsGiB: num(reVLLMWeights.FindStringSubmatch(line)[1])}
	case reVLLMNoKV.MatchString(line):
		e.m.Failed = true
	default:
		return
	}
	e.set = true
}

// get is the heartbeat's figure: nil until the engine printed one.
func (e *engineMemory) get() *nodeapi.EngineMemory {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.set {
		return nil
	}
	m := e.m
	return &m
}
