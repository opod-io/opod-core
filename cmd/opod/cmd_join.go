package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/opod-io/opod-core/internal/kvevents"

	"github.com/opod-io/opod-core/internal/agent"
	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/mesh"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/pkg/nodeapi"

	"gopkg.in/yaml.v3"
)

// cmdJoin connects this machine to an existing Opod cluster as a worker.
//
// Usage:
//
//	opod join "http://leader:8080?token=sk-orc-..."
//	OPOD_JOIN_TOKEN=sk-orc-... opod join http://leader:8080
//
// workerBaseEnv is what every engine process this worker launches sees in
// addition to its own environment: the device it may use and the VRAM budget
// (from the flags, else from the environment contract). Set on the
// supervisor, never os.Setenv on the worker process itself — the worker's
// own code reads config.Env; only the engines read these.
func workerBaseEnv(gpuIndex, vramBudget string) map[string]string {
	env := map[string]string{}
	if gpuIndex != "" {
		env["OPOD_GPU_INDEX"] = gpuIndex
		for _, k := range []string{"CUDA_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES", "ONEAPI_DEVICE_SELECTOR"} {
			if os.Getenv(k) != "" {
				continue // an operator's own pin wins
			}
			if k == "ONEAPI_DEVICE_SELECTOR" {
				env[k] = "level_zero:" + gpuIndex
			} else {
				env[k] = gpuIndex
			}
		}
	}
	if vramBudget != "" {
		env["OPOD_VRAM_BUDGET_GB"] = vramBudget
	}
	return env
}

func cmdJoin(args []string) {
	if wantsHelp(args) {
		showHelp(helpSpec{
			name:    "join",
			summary: "join this machine to an existing opod cluster as a worker",
			usage:   "opod join \"<leader-url>[?token=<token>]\" [--gpu <index>] [--vram-budget <GB>]",
			flagLines: []string{
				"--gpu I                 pin this worker's engine to device I (default: every device)",
				"--vram-budget GB        cap the engine's memory to GB (default: the whole device)",
			},
			examples: []string{
				"opod join \"http://leader.local:8080?token=sk-orc-...\"",
				"opod join \"https://opod.example.com?token=sk-orc-...\"",
				"opod join \"http://leader:8080?token=sk-orc-...\" --gpu 1 --vram-budget 20",
				"OPOD_JOIN_TOKEN=sk-orc-... opod join https://opod.example.com",
			},
			notes: []string{
				"Generate the token on the leader: `opod token create --node`",
				"The token in the URL is visible to anyone who can list processes; a URL without one joins with",
				"  OPOD_JOIN_TOKEN (or auth.join_token) from the environment instead, which is how an image should pass it.",
				"--gpu <i> pins this worker's engine to one device (CUDA_VISIBLE_DEVICES / HIP_VISIBLE_DEVICES).",
				"--vram-budget <GB> caps the engine's VRAM (vLLM --gpu-memory-utilization = budget / device) so",
				"  several workers can share a device under a capacity ledger. Env: OPOD_VRAM_BUDGET_GB.",
				"⚠️  Tokens grant access. Only join on a trusted network (LAN or Tailscale).",
			},
		})
	}
	// Flags may come before or after the URL, as --gpu 1 or --gpu=1.
	fs := flag.NewFlagSet("join", flag.ContinueOnError)
	gpuFlag := fs.String("gpu", "", "pin this worker's engine to one device index (default: every device)")
	vramFlag := fs.Int("vram-budget", 0, "cap the engine's memory, in GB (default: the whole device)")
	ordered, err := reorderFlagsFirst(args, map[string]bool{"--gpu": true, "-gpu": true, "--vram-budget": true, "-vram-budget": true})
	if err != nil {
		dieUsageOf("join", "%v", err)
	}
	parseFlags(fs, "join", ordered)
	switch fs.NArg() {
	case 0:
		dieUsageOf("join", "name the leader: opod join \"<leader-url>?token=<token>\" (quoted: ? is a glob in zsh)")
	case 1:
	default:
		dieUsageOf("join", "join takes one leader URL (got %q)", strings.Join(fs.Args(), " "))
	}
	leader, token, err := parseJoinTarget(fs.Arg(0))
	if err != nil {
		dieUsageOf("join", "%v", err)
	}
	// Placement hints for the engines this worker will supervise. They reach
	// every engine launcher (vLLM, llama.cpp, …) through the supervisor's base
	// environment — one contract; a manager sets the same variables on the
	// pod instead, and the flags win over them.
	gpuIndex, vramBudget := *gpuFlag, ""
	if *vramFlag > 0 {
		vramBudget = strconv.Itoa(*vramFlag)
	}

	cfg := loadConfigOrExit()
	log := newLogger(cfg)
	env := cfg.Env // the environment contract, parsed once (config.Env)
	token = joinCredential(token, cfg.Auth.JoinToken)
	warnCleartextJoin(leader, token)
	if token == "" {
		// No token in the URL or the environment: the worker's certificate (OPOD_NODE_CERT/KEY) is the
		// credential the leader sees, and its mTLS gate needs no shared secret
		// (nodeMtls=require is exactly a leader that refuses one). The token
		// has a second job, though: it is the secret the LEADER signs its calls
		// to THIS worker's API with (the register request hands it over as the
		// worker token). That job is per process and needs no operator, so a
		// certificate join mints its own and sends it to the leader over the
		// mTLS-protected register — a pod under `require` then carries no
		// join token at all (PLAN T7.3).
		if env.NodeCert == "" || env.NodeKey == "" {
			die("no join token (?token= in the URL, or OPOD_JOIN_TOKEN) and no worker certificate (OPOD_NODE_CERT/OPOD_NODE_KEY): one or the other identifies this worker")
		}
		token = generateCallbackSecret()
	}
	if gpuIndex == "" {
		gpuIndex = env.GPUIndex
	}
	if vramBudget == "" {
		vramBudget = env.VRAMBudgetGB
	}

	// T31.6: how long a stop lets the work on this worker finish. A value it
	// would not understand is refused, like the role below: a manager that
	// meant "drain" must not get "stop at once" in silence.
	drain, err := agent.ParseDrain(env.DrainSeconds)
	if err != nil {
		die("%v", err)
	}

	caps := agent.Detect()
	switch role := strings.TrimSpace(env.WorkerRole); role {
	case "", "prefill", "decode":
		caps.Role = role
	default:
		die("OPOD_WORKER_ROLE %q: use prefill or decode, or leave it unset", role)
	}
	// ADR-089: the KV cache tier the manager started the engine with. The
	// leader reads it to score a sibling's prefix as a peer hit; a value it
	// would not understand is refused here rather than silently routed as none.
	switch tier := strings.TrimSpace(env.KVTier); tier {
	case "", "cpu", "peer":
		caps.KVTier = tier
	default:
		die("OPOD_KV_TIER %q: use cpu or peer, or leave it unset", tier)
	}
	// T26.22: the leader starts a gang headed here with the engine's KV-events
	// publisher only when this worker subscribes.
	caps.KVEvents = env.KVEvents
	caps.GangPart = gangPartFromEnv(env.GangPart)
	// R15.17: the plan revision this process serves. A manager that splits
	// traffic between revisions sets it; a bad value is ignored rather than
	// fatal, because a worker that will not start is worse than one the leader
	// simply cannot weight.
	if rev := strings.TrimSpace(env.PlanRevision); rev != "" {
		if n, err := strconv.Atoi(rev); err == nil && n > 0 {
			caps.PlanRevision = n
		} else {
			warn("OPOD_PLAN_REVISION %q is not a positive number — this worker joins the unversioned group", rev)
		}
	}
	addr, err := mesh.NewLAN().Address(8081) // workers default to :8081
	if err != nil {
		warn("could not determine local address: %v", err)
		addr = "0.0.0.0:8081"
	}
	// Honor an explicit advertise address. The auto-detected LAN IP is the
	// container/host default-route address (e.g. docker's 172.17.0.x), which the
	// leader can't reach for NAT'd/overlay workers. When the worker is on an
	// overlay or has multiple NICs, OPOD_ADVERTISE_ADDR pins the address the
	// leader should dial (e.g. the tailnet IP:8081).
	if adv := strings.TrimSpace(env.AdvertiseAddr); adv != "" {
		addr = adv
		log.Info("using advertised address from OPOD_ADVERTISE_ADDR", "addr", addr)
	}
	// OPOD_BIND_ADDR (T10.22): what this host listens on when the advertised
	// address is not its own. The leader keeps dialling addr.
	listen, bindHost, err := bindAddress(addr, env.BindAddr)
	if err != nil {
		die("%v", err)
	}
	if bindHost == "0.0.0.0" || bindHost == "::" {
		warn("OPOD_BIND_ADDR %s listens on every interface: gang processes bind it too, and llama.cpp's rpc-server has no authentication — firewall its ports", env.BindAddr)
	}
	if bindHost != "" {
		caps.BindHost = bindHost
		log.Info("listening on OPOD_BIND_ADDR; the leader dials the advertised address", "listen", listen, "advertised", addr)
	}
	// Keep a STABLE identity across container recreates/restarts so we don't
	// orphan a "stale · no heartbeat" registration on the leader every time.
	// Precedence: OPOD_NODE_ID env (deterministic — a manager sets one per
	// slot) > a persisted node.yaml from a prior run > the pod's name (POD_NAME,
	// which any Kubernetes manifest can inject and which is stable for a
	// StatefulSet-like slot and at worst per pod) > a fresh random id. The
	// POD_NAME rung exists because in a pod DataDir is not a volume, so the
	// node.yaml rung never fires and a random id per restart is what a
	// hand-rolled or third-party worker would otherwise get (PLAN T15.15).
	nodeID := nodeIDFrom(env.NodeID, readPersistedNodeID(filepath.Join(cfg.DataDir, "node.yaml")), env.PodName)

	// Record this join. Only node_id is read back (readPersistedNodeID, the
	// next `opod join`); the other fields are a record for the operator.
	// The join token is not written: it is a credential, and only node_id is
	// ever read back.
	nodeCfg := NodeConfig{
		NodeID:    nodeID,
		LeaderURL: leader,
		Address:   addr,
		JoinedAt:  time.Now().UTC().Format(time.RFC3339),
	}
	if err := nodeCfg.Save(filepath.Join(cfg.DataDir, "node.yaml")); err != nil {
		warn("could not persist node config: %v", err)
	}

	// Local engine — the worker proxies its inference requests to this.
	eng := newEngineFromConfig(cfg)
	caps.Engine = engines.Canonical(eng.Name()) // registered with the hardware: the leader learns what a load does here
	// One alias table, written by the load handler and read by the heartbeat.
	aliases := &agent.Aliases{}

	// The leader may speak TLS with a certificate the control plane minted
	// (OPOD_LEADER_CA names it); the client trusts exactly that. And with
	// OPOD_NODE_CERT/KEY this worker presents its OWN certificate, which is what
	// identifies it to a leader running node mTLS (R9.6) — the join token stays
	// the credential everywhere else.
	leaderClient, err := agent.NewLeaderClientWithIdentity(env.LeaderCA, env.NodeCert, env.NodeKey, 10*time.Second)
	if err != nil {
		die("%v", err)
	}
	// Prefix-cache block events (feature "kv_block_events"): one translator,
	// fed by the server's subscriber and drained by the agent's heartbeat.
	var blocks *kvevents.Translator
	if env.KVEvents {
		blocks = kvevents.NewTranslator()
	}
	join := &agent.JoinState{}        // the leader's last answer: written by the heartbeat, served on /readyz
	warm := agent.NewWarmup(eng, log) // ready means a generation answered (T32.60): the heartbeat and /readyz both read it
	a := &agent.Agent{
		Join:              join,
		Warm:              warm,
		Blocks:            blocks,
		NodeID:            nodeID,
		LeaderURL:         leader,
		Token:             token,
		Address:           addr,
		Capabilities:      caps,
		Engine:            eng,
		Aliases:           aliases,
		HTTP:              leaderClient,
		HeartbeatInterval: agent.DefaultHeartbeatInterval,
		Log:               log,
	}

	// Worker HTTP server — leader will call into here for inference AND
	// for launching/stopping shard processes (rpc-server etc).
	sup := agent.NewSupervisor(log)
	sup.BaseEnv = workerBaseEnv(gpuIndex, vramBudget)
	// The heartbeat's engine state (feature "engine_liveness") is read off THIS
	// supervisor — it is the only thing that knows the engine process crashed,
	// because the pod stays Running and the container reports nothing.
	//
	// It was never wired. The Agent above was built before the supervisor
	// existed, so `Procs` stayed nil, `engineState` returned nil on every
	// heartbeat and the field was never sent — while the leader advertised the
	// feature, ingested it, and counted zero. Found on the design-partner cell
	// 2026-09-27 by crash-looping an engine on purpose (a flag llama.cpp does
	// not take) and watching the endpoint sit at "converging" with an empty
	// lastError for ten minutes, which is the exact defect the feature exists
	// to end.
	a.Procs = sup
	adapters, adaptersErr := agent.ParseAdapters(env.Adapters)
	srv := &agent.Server{
		Engine:     eng,
		Token:      token,
		Supervisor: sup,
		// Models dir is shared with local engine storage — leader's GGUF
		// distribution writes here under sha256-verified filenames so
		// sharded models don't require manually scp'd weights.
		ModelsDir: cfg.Storage.ModelsDir,
		// llama.cpp runs on the CPU unless told to offload; the worker has to
		// know whether it is holding a card to make that call.
		Accelerated: agent.AcceleratorPresent(caps, env.Accelerator),
		Aliases:     aliases,
		EngineFlags: agent.ParseEngineFlags(env.EngineFlags),
		Adapters:    adapters,
		AdaptersErr: adaptersErr,
		SleepMode:   env.SleepMode,
		KVEvents:    env.KVEvents,
		Blocks:      blocks,
		HFToken:     env.HFToken,
		HFEndpoint:  env.HFEndpoint,
		HFHome:      env.HFHome, HFHubCache: env.HFHubCache,
		// R15.16: the version this worker serves, pinned by the manager.
		ModelRevision: env.ModelRevision,
		ModelSHA256:   env.ModelSHA256,
		Log:           log,
		Drain:         drain,
		Join:          join,
		Warm:          warm,
	}
	// The tool-call parser a vLLM or SGLang launch needs for its model is the
	// catalog's word (T19.25). An unreadable catalog costs only the parser: the
	// engine then starts with none, as it always did.
	if entries, err := loadCatalog(cfg); err == nil {
		srv.ToolParser = func(id, engine string) string { return models.ToolParser(models.FindByID(entries, id), engine) }
		srv.ReasoningParser = func(id, engine string) string { return models.ReasoningParser(models.FindByID(entries, id), engine) }
	} else {
		warn("catalog unreadable (%v) — vLLM and SGLang start with no tool-call parser", err)
	}
	// The heartbeat's slot count falls back to what this server put on the
	// engine's launch line (ADR-091) when the engine cannot state its own.
	a.LaunchedSlots = srv.LaunchedSlots
	a.EngineMemory = srv.EngineMemory
	defer sup.StopAll()

	note(os.Stdout, "joining %s as %s", leader, nodeID)
	note(os.Stdout, "address: %s (set OPOD_ADVERTISE_ADDR if the leader cannot reach this address)", addr)
	a.OnRegister = announceRegister(leader, nodeID)
	note(os.Stdout, "hardware: %s/%s · %d GB RAM", caps.OS, caps.Arch, caps.RAMGB)

	// Bind before anything else starts (T24.160). The agent loop below
	// registers at once, and a server that bound in its own goroutine could
	// lose that race: the leader then held a node that died on EADDRINUSE
	// without ever serving. A taken port now stops the join here, unregistered.
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		if errors.Is(err, syscall.EADDRINUSE) {
			die("port %s is in use — another opod join on this host? stop it, or give this worker another port with OPOD_ADVERTISE_ADDR (and OPOD_BIND_ADDR)", listen)
		}
		if errors.Is(err, syscall.EADDRNOTAVAIL) {
			die("cannot listen on %s: this host does not own that address — set OPOD_BIND_ADDR to one it owns, or 0.0.0.0", listen)
		}
		die("cannot listen on %s: %v", listen, err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(2)

	// T10.7: the model this worker exists to serve (OPOD_LOAD_MODEL), loaded
	// by the worker itself once its engine answers. The container entrypoint
	// used to do it with `curl -H "Authorization: Bearer $OPOD_JOIN_TOKEN"`
	// against this process's own API — the one caller of /v1/model/load that
	// could not sign HMAC, because a shell cannot, and so the one thing that
	// kept the bearer path open. Nothing about the load needed HTTP.
	if req, ok := selfLoadRequest(cfg, srv); ok {
		go srv.SelfLoad(ctx, req)
	}

	// Heartbeat loop. On the way out it says goodbye (T11.2): the engine dies
	// with this process, and a leader that only learns it by silence goes on
	// routing into a dead engine for the heartbeat bound — which is a 502 to a
	// caller, the one error class a client cannot act on. The goodbye goes at
	// once; the server below then drains (T31.6), and the engine stops only
	// after both (the deferred StopAll).
	var fatalMu sync.Mutex
	var fatal error // the first reason the worker stopped on its own
	stopWith := func(err error) {
		fatalMu.Lock()
		if fatal == nil {
			fatal = err
		}
		fatalMu.Unlock()
		cancel()
	}
	go func() {
		defer wg.Done()
		defer a.Goodbye(ctx)
		if err := a.Loop(ctx); err != nil && err != context.Canceled {
			log.Error("agent loop exited", "err", err)
			stopWith(err)
		}
	}()

	// Worker HTTP server, on the listener bound above.
	go func() {
		defer wg.Done()
		if err := srv.Start(ctx, ln); err != nil && err != context.Canceled {
			log.Error("worker server exited", "err", err)
			stopWith(err)
		}
	}()

	wg.Wait()
	// The llama.cpp slot cache is written while the engine still runs: after
	// the goodbye, before the engines stop (T33.9).
	srv.SaveSlots(ctx)
	if fatal != nil {
		// A stop the worker chose is a failure, never "shutdown complete" and
		// exit 0. die skips the deferred StopAll, so the engines stop here.
		sup.StopAll()
		die("worker stopped: %v", fatal)
	}
	ok(os.Stdout, "worker shutdown complete")
}

// announceRegister turns each register outcome into the line a person reads:
// "registered" once per success after a failure (or the first time), and one
// line per kind of failure rather than one per attempt.
func announceRegister(leader, nodeID string) func(int, error) {
	registered, last := false, ""
	return func(code int, err error) {
		if errors.Is(err, context.Canceled) {
			return // the worker is stopping: not a fact about the leader
		}
		if err == nil {
			if !registered {
				ok(os.Stdout, "registered with leader %s as %s — it is placeable after its first heartbeat (≤5 s)", leader, nodeID)
			}
			registered, last = true, ""
			return
		}
		registered = false
		kind, line := "other", fmt.Sprintf("the leader at %s answered %d: %v", leader, code, err)
		switch code {
		case 0:
			kind, line = "unreachable", fmt.Sprintf("cannot reach the leader at %s (%v) — check the URL and the firewall", leader, err)
		case http.StatusUnauthorized, http.StatusForbidden:
			kind, line = "refused", fmt.Sprintf("the leader at %s refused the join token — mint one on the leader: opod token create --node", leader)
		}
		if kind != last {
			warn("%s", line)
			last = kind
		}
	}
}

// selfLoadRequest is the load OPOD_LOAD_MODEL asks for: the catalog entry's
// repo and file unless the manager overrode them (OPOD_LOAD_REPO /
// OPOD_LOAD_FILE), and by path when the whole file is already cached and the
// version is not pinned (Server.LoadBody). A catalog the worker cannot read is
// a warning, not a refusal: with a repo and a file given it does not need one,
// and without them the leader can still place a model on this worker.
func selfLoadRequest(cfg *config.Config, srv *agent.Server) (agent.LoadRequest, bool) {
	id := strings.TrimSpace(cfg.Env.LoadModel)
	if id == "" {
		return agent.LoadRequest{}, false
	}
	repo, file := strings.TrimSpace(cfg.Env.LoadRepo), strings.TrimSpace(cfg.Env.LoadFile)
	if repo == "" {
		entries, err := loadCatalog(cfg)
		if err != nil {
			warn("OPOD_LOAD_MODEL=%s: catalog unreadable (%v) — loading by id alone", id, err)
		}
		for _, e := range entries {
			if e.ID == id {
				repo, file = e.Source.Repo, e.Source.File
				break
			}
		}
	}
	return srv.LoadBody(id, repo, file), true
}

func parseJoinTarget(raw string) (leader, token string, err error) {
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", "", fmt.Errorf("invalid URL: %w", err)
	}
	q := u.Query()
	// The token is optional here: the caller falls back to the environment
	// (joinCredential), and a worker with a certificate (R9.6) needs none.
	token = q.Get("token")
	u.RawQuery = ""
	leader = strings.TrimRight(u.String(), "/")
	return leader, token, nil
}

// joinCredential is the join token a worker presents: the URL's ?token= when
// the operator typed one, else the configured token (OPOD_JOIN_TOKEN or
// auth.join_token). A URL token is visible to anyone who can list processes,
// so an image passes the token through the environment and leaves the URL
// bare; the URL form stays for a person at a shell. "" = no token, which only
// a worker with a certificate may join with (see cmdJoin).
func joinCredential(urlToken, configured string) string {
	if urlToken != "" {
		return urlToken
	}
	return configured
}

// warnCleartextJoin warns when the join token would travel in cleartext to a
// non-local leader — it should go over https (or a private tailnet) for
// anything but localhost. A bare host was upgraded to http:// by
// parseJoinTarget, so it is warned about too.
func warnCleartextJoin(leader, token string) {
	u, err := url.Parse(leader)
	if err != nil || token == "" || u.Scheme != "http" {
		return
	}
	if host := u.Hostname(); host != "localhost" && host != "127.0.0.1" && host != "::1" {
		warn("joining %s over cleartext http — the join token will be sent unencrypted; prefer https for non-local leaders", host)
	}
}

// generateCallbackSecret is the per-process secret a certificate join gives the
// leader for its calls back into this worker (see cmdJoin). 32 random bytes:
// it never leaves the register body and nobody types it.
func generateCallbackSecret() string {
	buf := make([]byte, 32)
	_, _ = rand.Read(buf)
	return "sk-orc-cb-" + base64.RawURLEncoding.EncodeToString(buf)
}

func generateNodeID() string {
	buf := make([]byte, 6)
	_, _ = rand.Read(buf)
	return "n_" + base64.RawURLEncoding.EncodeToString(buf)
}

// nodeIDFrom is the identity precedence: an explicit id, a persisted one, the
// pod's name, and only then a random one.
func nodeIDFrom(explicit, persisted, podName string) string {
	if v := strings.TrimSpace(explicit); v != "" {
		return v
	}
	if v := strings.TrimSpace(persisted); v != "" {
		return v
	}
	if v := strings.TrimSpace(podName); v != "" {
		return "n_" + v
	}
	return generateNodeID()
}

// readPersistedNodeID is the node id a prior run wrote, or "".
func readPersistedNodeID(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var prev NodeConfig
	if yaml.Unmarshal(b, &prev) != nil {
		return ""
	}
	return prev.NodeID
}

// NodeConfig is the per-worker config saved at ~/.opod/node.yaml.
type NodeConfig struct {
	NodeID    string `yaml:"node_id"`
	LeaderURL string `yaml:"leader_url"`
	Address   string `yaml:"address"`
	JoinedAt  string `yaml:"joined_at"`
}

func (n *NodeConfig) Save(path string) error {
	data, err := yaml.Marshal(n)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

// loadNodeConfig is intentionally unexported and currently unused; it's the
// piece a future "worker resumes from saved state on `opod up`" feature
// would call. Marked with `var _` so go vet / unused linters don't object.
//
//nolint:unused
func loadNodeConfig(path string) (*NodeConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var n NodeConfig
	if err := yaml.Unmarshal(data, &n); err != nil {
		return nil, err
	}
	return &n, nil
}

var _ = loadNodeConfig // reserve for v0.5 worker resume

// bindAddress is the address the worker listens on and the host its gang
// processes bind (PLAN T10.22). bind "" keeps the advertised address for both
// (host ""). A bind with no port takes the advertised port. A wildcard is
// taken only when stated — never as a fallback — because it puts the
// unauthenticated llama.cpp RPC port on every interface; the caller warns.
func bindAddress(advertised, bind string) (listen, host string, err error) {
	bind = strings.TrimSpace(bind)
	if bind == "" {
		return advertised, "", nil
	}
	h, p, splitErr := net.SplitHostPort(bind)
	if splitErr != nil {
		h, p = strings.Trim(bind, "[]"), ""
	}
	if h == "" {
		return "", "", fmt.Errorf("OPOD_BIND_ADDR %q names no host: name an address this host owns, or 0.0.0.0 to listen on every interface", bind)
	}
	if p == "" {
		_, ap, aErr := net.SplitHostPort(advertised)
		if aErr != nil {
			return "", "", fmt.Errorf("OPOD_BIND_ADDR %q has no port and the advertised address %q has none to take", bind, advertised)
		}
		p = ap
	}
	return net.JoinHostPort(h, p), h, nil
}

// gangPartFromEnv is OPOD_GANG_PART as the worker registers it (T33.15): the
// place in a gang the manager rendered this worker for, which the leader's heal
// orders the gang by. A bad value is ignored, like a bad revision: the worker
// then states no place.
func gangPartFromEnv(raw string) string {
	part := strings.TrimSpace(raw)
	if part == "" {
		return ""
	}
	if _, _, _, ok := nodeapi.ParseGangPart(part); !ok {
		warn("OPOD_GANG_PART %q is not <gang>/<index>, <gang>/@<node> or <gang>/* — this worker states no place in its gang", part)
		return ""
	}
	return part
}
