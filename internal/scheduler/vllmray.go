package scheduler

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/opod-io/opod-core/internal/agent"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/store"
)

func (o *Orchestrator) createShardedVLLMRay(ctx context.Context, entry models.Entry, gangID string, workers []store.Node, par Parallelism, ports *portAllocator) error {
	if len(workers) < 1 {
		return fmt.Errorf("vllm-ray sharding needs at least one worker")
	}

	// Ray's ports are allocated per node, not fixed. A host can now carry parts
	// of two gangs of one model (build item 6), and two Ray daemons on it would
	// otherwise fight over the same GCS port and the same worker range — the
	// second to start dies, and its gang never forms.
	const gcsPortBase, rayWorkerPortBase, rayWorkerPortSpan = 6379, 10002, 100
	// GPUs per part (build item 5): the control plane says how many devices
	// each rank pod holds; Ray is told the same number, and the split below is
	// checked against parts × devices.
	split, err := par.resolve(len(workers))
	if err != nil {
		return fmt.Errorf("parallelism: %w", err)
	}
	gpusPerRank := strconv.Itoa(split.DevicesPerRank)
	var created []store.Shard
	head := workers[0]
	headHost := hostOf(head.Address)
	if headHost == "" {
		return fmt.Errorf("ray head node %s has no advertised address", head.ID)
	}
	gcsPort := ports.take(head.ID, gcsPortBase)
	headWorkerPort := ports.takeRange(head.ID, rayWorkerPortBase, rayWorkerPortSpan)

	// 1. Ray HEAD on workers[0]. `--block` keeps the launching process alive and
	//    tied to the cluster so the supervisor can monitor/restart it (a bare
	//    `ray start` daemonizes and exits, which the supervisor would read as a
	//    crash). HealthPort lets the worker confirm the GCS port is listening.
	headSpec := agent.ProcessSpec{
		ID:      gangShardID(entry.ID, gangID, "ray-head"),
		Command: "/bin/sh",
		Args: []string{"-lc", rayCommand(
			"start", "--head",
			// Declare the GPU explicitly. Ray's autodetect registered ZERO GPUs on a
			// joining worker (observed on one worker: the node joined, `ray status`
			// showed it Active, and the cluster still reported 1 GPU total), so vLLM
			// waited forever for a placement group of [{GPU:1},{GPU:1}] that could
			// never be satisfied. Every node on the Ray path in this fleet is
			// single-GPU; stating it beats discovering it.
			"--num-gpus", gpusPerRank,
			"--node-ip-address", headHost,
			"--port", strconv.Itoa(gcsPort),
			"--ray-client-server-port", "10001",
			"--dashboard-host", "0.0.0.0",
			"--min-worker-port", strconv.Itoa(headWorkerPort),
			"--max-worker-port", strconv.Itoa(headWorkerPort+rayWorkerPortSpan),
			"--block",
		)},
		Env:            distEnv(headHost),
		HealthPort:     gcsPort,
		HealthHost:     headHost,
		GangHead:       net.JoinHostPort(headHost, strconv.Itoa(gcsPort)),
		Restart:        true,
		MaxRestarts:    3,
		RestartBackoff: 2 * time.Second,
	}
	if _, err := o.callWorkerStart(ctx, head, headSpec); err != nil {
		return fmt.Errorf("start ray head on %s: %w", head.ID, err)
	}
	o.Log.Info("ray head started", "model", entry.ID, "node", head.ID, "gcs", headHost+":"+strconv.Itoa(gcsPort))
	// Every rank is a shard row (role "rank") so /admin/v1/shards lists the
	// whole gang and RemoveSharded stops every Ray daemon — a gang torn down
	// by name must leave no process behind on a node it shared (D10).
	headRow := store.Shard{ID: gangShardID(entry.ID, gangID, "rank-0"), ModelID: entry.ID, GangID: gangID, Role: "rank", NodeID: head.ID,
		Address: headHost + ":" + strconv.Itoa(gcsPort), ProcessID: headSpec.ID, Status: "ready", CreatedAt: time.Now(), LastSeen: time.Now()}
	if err := o.Store.Shards().Create(ctx, headRow); err != nil {
		_ = o.callWorkerStop(ctx, head, headSpec.ID)
		return fmt.Errorf("persist ray head row: %w", err)
	}
	created = append(created, headRow)

	// 2. Ray WORKERS join the head's GCS.
	for rank, w := range workers[1:] {
		wHost := hostOf(w.Address)
		if wHost == "" {
			o.Log.Warn("ray worker has no advertised address — skipping", "node", w.ID)
			continue
		}
		// Keyed by RANK, never by node: a gang may put two parts on one host
		// (build item 5, k parts per node), and a node-keyed id made the second
		// part collide with the first on the same process id.
		wPort := ports.takeRange(w.ID, rayWorkerPortBase, rayWorkerPortSpan)
		wSpec := agent.ProcessSpec{
			ID:      gangShardID(entry.ID, gangID, fmt.Sprintf("ray-worker-%d", rank+1)),
			Command: "/bin/sh",
			Args: []string{"-lc", rayCommand(
				"start",
				"--num-gpus", gpusPerRank, // see the head spec — autodetect cannot be trusted here
				"--address", headHost+":"+strconv.Itoa(gcsPort),
				"--node-ip-address", wHost,
				"--min-worker-port", strconv.Itoa(wPort),
				"--max-worker-port", strconv.Itoa(wPort+rayWorkerPortSpan),
				"--block",
			)},
			// The Ray daemon's env is inherited by the RayWorkerProc it spawns —
			// that child is the one that opens the Gloo mesh socket, so the
			// interface pin has to be here, not just on the head's vLLM process.
			Env:            distEnv(wHost),
			GangHead:       net.JoinHostPort(headHost, strconv.Itoa(gcsPort)),
			Restart:        true,
			MaxRestarts:    3,
			RestartBackoff: 2 * time.Second,
		}
		if _, err := o.callWorkerStart(ctx, w, wSpec); err != nil {
			o.rollback(ctx, created)
			return fmt.Errorf("join ray worker %s to head: %w", w.ID, err)
		}
		o.Log.Info("ray worker joined", "model", entry.ID, "node", w.ID, "head", headHost)
		row := store.Shard{ID: gangShardID(entry.ID, gangID, fmt.Sprintf("rank-%d", len(created))), ModelID: entry.ID, GangID: gangID, Role: "rank", NodeID: w.ID,
			Address: wHost, ProcessID: wSpec.ID, Status: "ready", CreatedAt: time.Now(), LastSeen: time.Now()}
		if err := o.Store.Shards().Create(ctx, row); err != nil {
			_ = o.callWorkerStop(ctx, w, wSpec.ID)
			o.rollback(ctx, created)
			return fmt.Errorf("persist ray rank row: %w", err)
		}
		created = append(created, row)
	}

	o.Log.Info("ray cluster up", "model", entry.ID, "nodes", len(workers), "head", head.ID)

	// PHASE 2: launch `vllm serve` on the HEAD, bound to the Ray cluster. vLLM
	// auto-detects Ray and distributes the model — tensor-parallel within each node
	// (× --tensor-parallel-size) and pipeline-parallel across nodes (× the number of
	// Ray nodes). Serve under the CATALOG id (--served-model-name) so the router
	// needs no name translation, and bind the head's advertised address so the
	// leader can dial it. No HealthPort: vLLM's cross-node load is slow (minutes),
	// so the launch is not blocked on readiness; the coordinator row is stored
	// "starting" and the leader's gang readiness loop (leader/gangready.go) moves
	// it to ready when the API answers.
	const vllmPort = 9100
	if split.TP > split.DevicesPerRank {
		o.Log.Warn("tensor-parallel ACROSS MACHINES — all-reduce twice per layer over the network; "+
			"expect it to be latency-bound",
			"model", entry.ID, "tp", split.TP, "pp", split.PP, "nodes", len(workers))
	}
	gpusPerNode := split.TP // vLLM's tensor group; equals the devices of one part unless TP was asked to span parts
	pp := split.PP
	model := entry.Source.Repo
	if model == "" {
		model = entry.Source.Path
	}
	if model == "" {
		model = entry.ID
	}
	// Cross-machine TP cannot afford CUDA-graph capture: every one of the ~51
	// captures replays the full forward pass, and with TP the all-reduces inside it
	// traverse the overlay — measured at 132 SECONDS per capture (≈1h46m before the
	// first token). Eager mode skips capture entirely: slower per token, but the
	// server actually comes up. PP is unaffected (its captures are node-local).
	eager := split.TP > split.DevicesPerRank && len(workers) > 1
	if eager {
		o.Log.Info("cross-machine TP: skipping CUDA-graph capture (--enforce-eager)",
			"model", entry.ID, "tp", split.TP)
	}
	overrides, extra := agent.EngineFlags(par.Flags).VLLMShellOverrides()
	// The head's engine publishes its prefix-cache events to the head's
	// worker when that worker subscribes (T26.22); vLLM's scheduler, and so
	// its cache, lives on the head alone.
	kvArgs := ""
	if kvEventsOn(head) {
		kvArgs = agent.KVEventsArgs("vllm", extra)
	}
	vllmCmd := vllmGangCommand(vllmGang{
		Model: model, ServedAs: entry.ID, Host: headHost, Port: vllmPort,
		TP: gpusPerNode, PP: pp, Eager: eager,
		ToolArgs: append(agent.ToolParserArgs("vllm", models.ToolParser(&entry, "vllm"), par.Flags["extra"]),
			agent.ReasoningParserArgs("vllm", models.ReasoningParser(&entry, "vllm"), par.Flags["reasoning"], par.Flags["extra"])...),
		Overrides: overrides, Extra: extra, KVEvents: kvArgs,
	})
	vllmSpec := agent.ProcessSpec{
		ID:      gangShardID(entry.ID, gangID, "vllm-ray"),
		Command: "/bin/sh",
		Args:    []string{"-lc", vllmCmd},
		Env: mergeEnv(distEnv(headHost), map[string]string{
			"VLLM_WORKER_MULTIPROC_METHOD": "spawn",
			// Loading + distributing the model across nodes over the overlay is slow;
			// give the engine much longer than vLLM's 600s default before it aborts.
			"VLLM_ENGINE_READY_TIMEOUT_S": "2400",
		}),
		// No auto-restart: a crashed vLLM leaves stale Ray actors that poison the
		// next attempt (ActorHandleNotFound across sessions). One clean try; the
		// operator recreates the Ray cluster to retry.
		Restart:   false,
		ServeAddr: net.JoinHostPort(headHost, strconv.Itoa(vllmPort)),
		KVEvents:  kvArgs != "", // the head's worker subscribes
	}
	if _, err := o.callWorkerStart(ctx, head, vllmSpec); err != nil {
		o.rollback(ctx, created)
		return fmt.Errorf("launch vllm serve on ray head %s: %w", head.ID, err)
	}

	// Register the head's vLLM endpoint as the model's COORDINATOR so the router's
	// shardCoordinator() dials it (mirrors the llama.cpp coordinator; the endpoint
	// is OpenAI-compatible either way).
	coordRec := store.Shard{
		ID: gangShardID(entry.ID, gangID, "vllm-ray-coord"), ModelID: entry.ID, GangID: gangID, Role: "coordinator",
		NodeID: head.ID, Address: fmt.Sprintf("%s:%d", headHost, vllmPort),
		ProcessID: vllmSpec.ID, Status: "starting", ConfigJSON: `{"engine":"vllm"}`, // the router picks the driver by it
		CreatedAt: time.Now(), LastSeen: time.Now(),
	}
	if err := o.Store.Shards().Create(ctx, coordRec); err != nil {
		_ = o.callWorkerStop(ctx, head, vllmSpec.ID)
		o.rollback(ctx, created)
		return fmt.Errorf("persist vllm-ray coordinator: %w", err)
	}
	// The router routes to the coordinator (the head); a placement row is what
	// /v1/models and the router read, exactly as for the llama.cpp gang.
	if err := o.Store.Placements().Upsert(ctx, store.Placement{NodeID: "local", ModelID: entry.ID, Status: "ready", LastSeen: time.Now()}); err != nil {
		o.Log.Warn("placement upsert failed for vllm-ray model", "model", entry.ID, "err", err)
	}
	o.Log.Info("vllm-ray coordinator up (PHASE 2)", "model", entry.ID,
		"endpoint", coordRec.Address, "tp", gpusPerNode, "pp", pp,
		"note", "vLLM is loading across the Ray cluster — the coordinator reads starting until its API answers")
	return nil
}

// rayCommand is the `exec ray …` line a login shell runs — like `vllm serve`
// (agent.launchVLLM), because the `ray` entry point lives on the image's login
// PATH (/usr/local/bin), which the agent's own environment does not carry: a
// bare exec found nothing ("ray": executable file not found, design-partner
// cell 2026-09-14). Every argument is a flag, a number or an address; single
// quotes are enough.
func rayCommand(args ...string) string {
	quoted := make([]string, 0, len(args)+1)
	quoted = append(quoted, "exec ray")
	for _, a := range args {
		quoted = append(quoted, "'"+strings.ReplaceAll(a, "'", `'\''`)+"'")
	}
	return strings.Join(quoted, " ")
}

// quoteArgs is args as single-quoted shell words, each after a space: "" for
// none, so a caller appends it to a command line unconditionally.
func quoteArgs(args []string) string {
	var b strings.Builder
	for _, a := range args {
		b.WriteString(" '" + strings.ReplaceAll(a, "'", `'\''`) + "'")
	}
	return b.String()
}

// vllmGang is what a Ray gang's COORDINATOR needs to build its serve command —
// the head node's `vllm serve`, which drives every part through Ray. It is a
// struct so the command is a pure function of it and can be tested without an
// orchestrator, a cluster or a worker, exactly like sglangGang.
type vllmGang struct {
	Model    string // the engine's native model name (repo or path)
	ServedAs string // the catalog id the leader dispatches under
	Host     string
	Port     int
	TP       int  // devices per node — vLLM's tensor group
	PP       int  // pipeline stages, one per part
	Eager    bool // skip CUDA-graph capture (cross-machine TP)
	// ToolArgs turn on the model's tool-call and reasoning parsers
	// (agent.ToolParserArgs, PLAN T19.25; agent.ReasoningParserArgs, T33.2);
	// none = the catalog names no parser for it.
	ToolArgs []string
	// Overrides and Extra are the gang's flags by the rule a worker's take
	// (agent.EngineFlags.VLLMShellOverrides): max_model_len, kv_cache_dtype,
	// pp_layer_partition and extra — which carries a KV tier's size (PLAN
	// T26.6). A Ray gang read none of them until 2026-11-06, so a plan's
	// context, KV cache type and tier never reached its engine.
	Overrides string
	Extra     string
	// KVEvents is the publisher flags (agent.KVEventsArgs) when the head's
	// worker subscribes to the engine's KV events; "" = it does not.
	KVEvents string
}

// vllmGangCommand is the `vllm serve` line the Ray head runs under a login
// shell.
//
// The fraction comes from the PART's VRAM budget, computed on the machine by
// the one rule every start path uses (agent.MemFractionShell), and the budget
// line runs BEFORE the exec because it writes the $U that the flag reads.
//
// A hard-coded 0.85 here started a part at 85% of the CARD rather than the
// budget its plan gave it. On a dedicated whole-card part the two numbers
// coincide and nothing shows; on a PACKED card the part takes memory the ledger
// promised to another endpoint, and the ledger is then wrong rather than merely
// optimistic. This is the same defect sglang.go carried until 2026-09-22 — where
// it cost an outage, a part on an 8 GB card dying with 512 KiB free — in the one
// start path that fix did not reach. A per-worker VRAM budget that one start
// path ignores is not a budget.
func vllmGangCommand(g vllmGang) string {
	eager := ""
	if g.Eager {
		eager = " --enforce-eager"
	}
	pre := agent.MemFractionShell("vllm")
	if g.Overrides != "" {
		pre += g.Overrides + " "
	}
	extra := ""
	if g.Extra != "" {
		extra = " " + g.Extra
	}
	if g.KVEvents != "" {
		extra += " " + g.KVEvents
	}
	return pre + fmt.Sprintf(
		// Served under the catalog id AND the repo name, like agent.launchVLLM:
		// the leader resolves a catalog id to the engine's native name at
		// dispatch, so a coordinator that served the id alone answered 404
		// "model does not exist" (design-partner cell, 2026-09-14).
		"exec vllm serve '%s' --served-model-name '%s' '%s' --distributed-executor-backend ray "+
			"--tensor-parallel-size %d --pipeline-parallel-size %d --host %s --port %d "+
			"--trust-remote-code --gpu-memory-utilization "+agent.MemFractionVar+eager,
		shellQuote(g.Model), shellQuote(g.ServedAs), shellQuote(g.Model),
		g.TP, g.PP, g.Host, g.Port) + extra + quoteArgs(g.ToolArgs)
}
