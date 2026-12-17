package agent

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/opod-io/opod-core/internal/kvevents"
	"github.com/opod-io/opod-core/pkg/nodeapi"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/engines"
)

// Agent is the per-node loop on a worker. It registers with the leader on
// startup, then sends a heartbeat at HeartbeatInterval carrying the list of
// models currently loaded on the local engine.
type Agent struct {
	NodeID    string
	LeaderURL string
	Token     string
	Address   string
	// OnRegister, when set, hears every register attempt — the first one and
	// each re-register: code 0 with a nil err is "registered", code 0 with an
	// err is a call that reached no leader, any other code is the leader's
	// answer. `opod join` turns it into the lines a person reads; the JSON log
	// stays as it is.
	OnRegister func(code int, err error)
	// BootID names THIS process (R10.1): minted once per agent start and sent
	// on register and every heartbeat, so the leader tells a recreated pod
	// or a restarted container from the incarnation it recorded work on —
	// the node id alone is stable across both. Empty = minted by Loop.
	BootID       string
	Capabilities Capabilities
	Engine       engines.Engine // local engine; queried for loaded_models
	// Warm gates loaded_models on the engine's first generation (warmup.go,
	// PLAN T32.60). nil = no gate: a model is reported once listed.
	Warm *Warmup
	// engineVersion is the engine's own version, read once it serves (PLAN
	// T29.5): the image fixes the binary, so it is the worker's for its life.
	engineVersion string
	// Aliases translates the engine's native model names into the ids this
	// worker was asked to load, so the leader's placements are keyed by the
	// identity the plan named. Shared with the Server; nil is safe.
	Aliases *Aliases
	// Procs is the supervisor that launched this worker's engine, if one did.
	// It is the ONLY party that can say what the engine process is doing: the
	// leader sees a heartbeat, the platform sees a container that is running,
	// and neither sees an engine that came up, failed and was relaunched four
	// times. nil = nothing of ours launched an engine here, and the heartbeat
	// says nothing about one rather than claiming health.
	Procs *Supervisor
	// Blocks is the prefix-cache translator the Server feeds (feature
	// "kv_block_events"); nil = the worker reports no blocks.
	Blocks *kvevents.Translator
	// blocksPushed: the leader takes batches on their own call (kvpush.go,
	// feature "kv_block_stream"), so the heartbeat carries none.
	blocksPushed atomic.Bool
	// LaunchedSlots is the slot count the worker launched its engine with
	// (Server.LaunchedSlots), reported when the engine cannot state its own
	// (engines.SlotReporter). nil = this worker launched nothing.
	LaunchedSlots func() int
	// EngineMemory is the launched engine's startup memory profile
	// (Server.EngineMemory, PLAN T33.11). nil = this worker launched nothing.
	EngineMemory func() *nodeapi.EngineMemory
	// Join records the leader's answer to every register and heartbeat; the
	// Server serves it on /readyz. nil = not recorded.
	Join *JoinState

	HTTP              *http.Client
	HeartbeatInterval time.Duration
	Log               *slog.Logger
}

// engineWatchPoll and engineWatchMax bound how the loop waits for a
// relaunched engine to list a model before its early heartbeat (Loop): asked
// locally twice a second, for at most ten minutes (a large vLLM load); past
// that the timed heartbeat reports it as before.
const (
	engineWatchPoll = 500 * time.Millisecond
	engineWatchMax  = 10 * time.Minute
)

// engineListsAModel: the engine answers its model list with at least one
// model — the moment a heartbeat makes the worker servable again.
func (a *Agent) engineListsAModel(ctx context.Context) bool {
	if a.Engine == nil {
		return false
	}
	lctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	m, err := a.Engine.List(lctx)
	return err == nil && len(m) > 0
}

// engineSleeps: the engine's own word that it sleeps (build item 13). An
// engine that cannot say is awake.
func (a *Agent) engineSleeps(ctx context.Context) bool {
	sl, ok := a.Engine.(engines.Sleeper)
	if !ok || a.Engine == nil {
		return false
	}
	sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	sleeping, err := sl.Sleeping(sctx)
	return err == nil && sleeping
}

// MaxRefusedRegisters is how many consecutive re-registers the leader may
// refuse (401/403) before the worker exits (R10.2). A heartbeat 401 is
// answered by a re-register with the token this process started with — the
// path that survives a stateless leader restart and must stay cheap. When
// the re-register ITSELF is refused this many times (≈30 s at the default
// interval) the token is dead: rotated, or minted by an endpoint that no
// longer exists. Only a restart re-reads the mounted Secret, so one exit
// replaces a 401 storm that would never end.
const MaxRefusedRegisters = 6

// NewBootID mints the identity of one agent process.
func NewBootID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("t%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// Register POSTs node info to /admin/v1/nodes/register on the leader.
func (a *Agent) Register(ctx context.Context) error {
	_, err := a.register(ctx)
	return err
}

// register is one attempt, initial or a re-register, and the one place every
// outcome passes: OnRegister hears each.
func (a *Agent) register(ctx context.Context) (int, error) {
	code, err := a.registerOnce(ctx)
	if a.OnRegister != nil {
		a.OnRegister(code, err)
	}
	return code, err
}

func (a *Agent) registerOnce(ctx context.Context) (int, error) {
	body, _ := json.Marshal(map[string]any{
		"id":            a.NodeID,
		"hostname":      a.Capabilities.Hostname,
		"os":            a.Capabilities.OS,
		"arch":          a.Capabilities.Arch,
		"ram_gb":        a.Capabilities.RAMGB,
		"address":       a.Address,
		"hardware_json": mustJSON(a.Capabilities),
		"boot_id":       a.BootID,
	})
	code, err := a.post(ctx, "/admin/v1/nodes/register", body)
	a.Join.note("register", code, err)
	return code, err
}

// Heartbeat sends a lightweight ping to keep the leader informed we're alive,
// including the list of models the local engine currently has loaded so the
// leader can update its placements table.
//
// Returns the HTTP status code so Loop can react differently to 401/404.
func (a *Agent) Heartbeat(ctx context.Context) (int, error) {
	var loaded []string
	if a.Engine != nil {
		// best-effort — a slow engine shouldn't block the heartbeat
		listCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if m, err := a.Engine.List(listCtx); err == nil {
			loaded = a.Aliases.Resolve(m)
			// Listed is not yet servable: until the engine has answered one
			// generation (warmup.go) the report is "nothing loaded" — a
			// definite report, so the leader holds no routable row for it.
			// A sleeping engine is not warmed, the request would wake it.
			if len(m) > 0 && !a.engineSleeps(ctx) && !a.Warm.Observe(m) {
				loaded = []string{}
			}
		} else if engineNotRunning(err) {
			a.Warm.Reset() // the next engine to come up has generated nothing yet
			// Nothing listens where the engine would: a definite report — nothing is
			// loaded — not the absence of one. "No report" (nil) is for an engine that
			// did not answer in time or answered with an error. The difference
			// matters: the leader takes a worker with no report for too long out of
			// rotation, and a worker whose engine is launched BY a load (vLLM, SGLang,
			// llama.cpp), or a llama.cpp RPC part (an rpc-server, never an engine),
			// has nothing listening by design.
			loaded = []string{}
		}
	}
	hb := map[string]any{
		"id":            a.NodeID,
		"loaded_models": loaded,
		"boot_id":       a.BootID,
	}
	// loaded_models is what this worker answers a request for. For an engine
	// that keeps installed models and loads one on its first request (Ollama)
	// that is more than what is in memory, so such an engine ALSO says which of
	// them are resident right now — sent even when empty, omitted when the
	// engine cannot tell the two apart (then everything listed is resident).
	if rl, ok := a.Engine.(engines.ResidentLister); ok && a.Engine != nil {
		rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if resident, err := rl.Resident(rctx); err == nil {
			names := make([]string, 0, len(resident))
			for _, m := range resident {
				names = append(names, m.Name)
			}
			hb["resident_models"] = a.Aliases.Resolve(names)
		}
		cancel()
	}
	// Sleep tier (build item 13): the engine's own word on whether it sleeps.
	if sl, ok := a.Engine.(engines.Sleeper); ok && a.Engine != nil {
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if sleeping, err := sl.Sleeping(sctx); err == nil && sleeping {
			hb["sleeping"] = true
		}
		cancel()
	}
	// What the engine PROCESS is doing (feature "engine_liveness"). A worker
	// whose engine crash-loops still heartbeats, still holds its card, and to
	// anything counting workers is capacity — it is not, and this is where that
	// gets said.
	if st := engineState(a.Procs); st != nil {
		st.Version = a.engineVersionOf(ctx, st)
		if a.EngineMemory != nil {
			st.Memory = a.EngineMemory() // the engine's own startup memory profile (T33.11)
		}
		hb["engine"] = st
	}
	// Load signals (build item 14) ride the same heartbeat; best-effort too.
	if lr, ok := a.Engine.(engines.LoadReporter); ok && a.Engine != nil {
		lctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if ld, err := lr.Load(lctx); err == nil {
			hb["load"] = ld
		}
		cancel()
	}
	// How many requests the engine serves at once (feature "slot_admission",
	// ADR-091): the leader dispatches to this worker only below it. The
	// engine's own word wins; the number on the launch line is the fallback;
	// with neither the field is omitted and the leader treats the worker as
	// unbounded — and says so.
	if n := a.slots(ctx); n > 0 {
		hb["slots"] = n
	}
	// What changed in the engine's prefix cache since the last heartbeat, as
	// block hashes (feature "kv_block_events"). Drained only when the post
	// below is about to be made: a batch that is never sent is a gap the
	// leader detects by its sequence and answers by starting over.
	if a.Blocks != nil && !a.blocksPushed.Load() {
		if kb := a.Blocks.Drain(); kb != nil {
			hb["kv_blocks"] = kb
		}
	}
	body, _ := json.Marshal(hb)
	code, err := a.post(ctx, "/admin/v1/nodes/heartbeat", body)
	a.Join.note("heartbeat", code, err)
	// Also when the batches go on their own call (kvpush.go): a leader that
	// restarted holds nothing for this worker, and an idle worker sends no
	// batch that would earn the 409 — the resync makes its next one whole.
	if err != nil && a.Blocks != nil {
		// The batch drained above did not land, or landed on a leader that
		// does not know this worker (a 404 after a leader restart): either way
		// the leader's set for us is gone or has a hole. The next heartbeat
		// carries everything held, not only what changed — a hot block the
		// engine never stores again (the system prompt every request starts
		// with) would otherwise stay missing and no chain would ever match it.
		a.Blocks.Resync()
	}
	return code, err
}

// Goodbye is the worker's last heartbeat: it says the engine is STOPPED before
// the process exits, so the leader takes this worker out of rotation NOW rather
// than after the heartbeat bound (T11.2, ADR-065).
//
// It exists because of a window every park and every rolling update has: the
// pod gets SIGTERM, the engine (or an RPC part) dies with it, and the worker
// goes on heartbeating through the grace period with its last good report. For
// those seconds the leader believes the capacity is there, routes a request
// into a dead process, and answers the caller 502 — the one error class a
// client cannot act on. Nobody but the worker can know; the leader sees a
// heartbeat, and Kubernetes sees a container that is still Running.
//
// Best-effort and bounded: it runs on the way out, so a leader that does not
// answer must not hold the process open. Failing it costs exactly what we had
// before — the heartbeat bound.
func (a *Agent) Goodbye(ctx context.Context) {
	if a.HTTP == nil || a.NodeID == "" || a.LeaderURL == "" {
		return
	}
	body, err := json.Marshal(map[string]any{
		"id":            a.NodeID,
		"loaded_models": []string{}, // a definite report: nothing is loaded any more
		"boot_id":       a.BootID,
		"engine": nodeapi.EngineState{
			State:  nodeapi.EngineStopped,
			Since:  time.Now().UTC().Format(time.RFC3339),
			Detail: "worker shutting down",
		},
	})
	if err != nil {
		return
	}
	// Its own short deadline, and detached from the context that is already
	// cancelled — this is called BECAUSE the process was told to stop.
	sayCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), goodbyeTimeout)
	defer cancel()
	if code, err := a.post(sayCtx, "/admin/v1/nodes/heartbeat", body); err != nil {
		a.Log.Warn("goodbye not delivered — the leader will notice by the heartbeat bound instead",
			"node", a.NodeID, "code", code, "err", err)
		return
	}
	a.Log.Info("said goodbye to the leader", "node", a.NodeID)
}

// goodbyeTimeout is deliberately far inside a pod's default 30 s grace period:
// a shutdown must not wait on a leader that is itself restarting.
const goodbyeTimeout = 3 * time.Second

// DefaultHeartbeatInterval is how often a worker heartbeats its leader. A
// restarted leader whose registry lives in memory knows every live worker
// again within a few of these (internal/leader/nodes.go).
const DefaultHeartbeatInterval = 5 * time.Second

// Loop blocks running register + periodic heartbeat until ctx is done.
//
// Status-code handling:
//   - 401 / 403 on a heartbeat: re-register with the token this process
//     holds (a leader restart answers 401 until its auth warms up). When the
//     re-register is refused MaxRefusedRegisters times in a row the token is
//     dead → return an error so the supervisor restarts the process and it
//     re-reads its Secret (R10.2). Never exit over one 401.
//   - 404: node was forgotten by the leader → try to re-register.
//   - other (network errors, 5xx): exponential backoff up to 15 s.
func (a *Agent) Loop(ctx context.Context) error {
	if a.HTTP == nil {
		a.HTTP = &http.Client{Timeout: 10 * time.Second}
	}
	if a.HeartbeatInterval == 0 {
		a.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if a.BootID == "" {
		a.BootID = NewBootID()
	}
	refused := 0 // consecutive refused re-registers
	go a.pushBlocks(ctx)
	if err := a.Register(ctx); err != nil {
		a.Log.Warn("register failed", "err", err)
	} else {
		a.Log.Info("registered with leader", "leader", a.LeaderURL, "node", a.NodeID)
	}
	backoff := a.HeartbeatInterval
	t := time.NewTimer(backoff)
	defer t.Stop()
	// The engine process changed what a heartbeat says (Supervisor.Changes).
	// The leader refuses the model until a heartbeat says it is loaded again,
	// and the timed one is up to an interval away (PLAN T8.22), so:
	//   - a restart back-off or a crashloop: beat now — "restarting" is news;
	//   - a process that is up again: an engine is started with no readiness
	//     probe (vLLM binds only after its load), so "running" is not
	//     "loaded". Ask the engine itself until it lists a model, then beat —
	//     a beat sent before would tell the leader the engine serves nothing.
	// Firing the timer early keeps one path for the beat and its error
	// handling. nil channels (no supervisor, no watch) never fire.
	var changes <-chan struct{}
	if a.Procs != nil {
		changes = a.Procs.Changes()
	}
	beatNow := func() {
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		t.Reset(0)
	}
	var watch <-chan time.Time
	var watchUntil time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changes:
			if a.Procs.anyRunning() {
				watchUntil = time.Now().Add(engineWatchMax)
				watch = time.After(engineWatchPoll)
				continue
			}
			beatNow()
			continue
		case <-a.Warm.Done():
			beatNow() // the warm-up returned: report the models now, not at the next tick
			continue
		case <-watch:
			watch = nil
			switch {
			case a.engineListsAModel(ctx):
				beatNow()
			case time.Now().Before(watchUntil) && a.Procs.anyRunning():
				watch = time.After(engineWatchPoll)
			}
			continue
		case <-t.C:
			code, err := a.Heartbeat(ctx)
			if err == nil {
				refused = 0
				backoff = a.HeartbeatInterval
				t.Reset(backoff)
				continue
			}
			switch code {
			case http.StatusUnauthorized, http.StatusForbidden:
				// 401/403 can be TRANSIENT during a leader restart (auth still
				// warming up, or the node row not reloaded yet). Re-register and
				// keep trying — a transient blip self-heals. Only a re-register
				// that is itself refused, MaxRefusedRegisters times running,
				// proves the token dead (R10.2).
				a.Log.Warn("heartbeat unauthorized; re-registering", "code", code, "err", err)
				rcode, rerr := a.register(ctx)
				switch {
				case rerr == nil:
					refused = 0
				case rcode == http.StatusUnauthorized || rcode == http.StatusForbidden:
					refused++
					a.Log.Warn("re-register refused", "code", rcode, "err", rerr, "refused", refused, "max", MaxRefusedRegisters)
					if refused >= MaxRefusedRegisters {
						return fmt.Errorf("join token refused %d times in a row: the token this worker started with is dead (rotated, or minted by an endpoint that is gone) — exiting so a restart reads the current one", refused)
					}
				default:
					a.Log.Warn("re-register failed", "err", rerr)
				}
				backoff = a.HeartbeatInterval
			case http.StatusNotFound:
				a.Log.Warn("heartbeat 404; re-registering", "err", err)
				if rerr := a.Register(ctx); rerr != nil {
					a.Log.Warn("re-register failed", "err", rerr)
				}
				backoff = a.HeartbeatInterval
			default:
				a.Log.Warn("heartbeat failed", "code", code, "err", err, "next_backoff", backoff)
				// Cap the reconnect backoff low so a worker rejoins within seconds
				// of the leader coming back — not up to a minute later (which made
				// workers linger "stale" long after a leader restart).
				if backoff < 15*time.Second {
					backoff *= 2
				}
			}
			t.Reset(backoff)
		}
	}
}

// post returns the HTTP status code (0 if the request never reached upstream)
// and an error if one occurred.
//
// Two auth headers are stamped:
//   - Authorization: Bearer <token>     — legacy, accepted by the leader's
//     existing auth middleware for register / heartbeat scope=node tokens
//   - X-Opod-Auth: HMAC               — replaces transmitting the token in
//     clear text for any leader that prefers HMAC verification
//
// The leader's handler verifies HMAC first when the header is present and
// falls back to bearer only if HMAC verification fails (transition mode).
// In a future release the bearer header on these endpoints will go away.
func (a *Agent) post(ctx context.Context, path string, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.LeaderURL+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+a.Token) // legacy / register path
	auth.SignRequest(req, a.NodeID, a.Token)
	resp, err := a.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, fmt.Errorf("%s %s: %s: %s", req.Method, path, resp.Status, string(b))
	}
	return resp.StatusCode, nil
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// engineNotRunning: the connection was refused — no process listens on the
// engine's address. A timeout is NOT this: a hung engine may hold a model.
func engineNotRunning(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

// engineState summarises the supervisor's view of the engine process for the
// heartbeat. nil = nothing of ours launched an engine here (a llama.cpp RPC
// part, a worker whose engine is started by the platform), which is a
// different thing from a healthy engine and is sent as nothing at all.
// engineVersionOf is the engine's version once it has said it: asked only
// while the engine serves, and kept once read (PLAN T29.5). Best-effort and
// bounded like every other part of the heartbeat.
func (a *Agent) engineVersionOf(ctx context.Context, st *nodeapi.EngineState) string {
	if a.engineVersion != "" || st.State != nodeapi.EngineServing {
		return a.engineVersion
	}
	vr, ok := a.Engine.(engines.Versioner)
	if !ok || a.Engine == nil {
		return ""
	}
	vctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if v, err := vr.Version(vctx); err == nil {
		a.engineVersion = v
	}
	return a.engineVersion
}

func engineState(procs *Supervisor) *nodeapi.EngineState {
	if procs == nil {
		return nil
	}
	var worst *ProcessInfo
	for _, p := range procs.List() {
		if worst == nil || engineSeverity(p.Status) > engineSeverity(worst.Status) {
			worst = p
		}
	}
	if worst == nil {
		return nil
	}
	st := &nodeapi.EngineState{Restarts: worst.Restarts, Since: worst.StartedAt.UTC().Format(time.RFC3339), Detail: worst.ExitErr}
	switch worst.Status {
	case "running":
		st.State = nodeapi.EngineServing
	case "starting":
		st.State = nodeapi.EngineStarting
	case "crashloop":
		st.State = nodeapi.EngineCrashLooping
	case "failed", "stopped":
		st.State = nodeapi.EngineStopped
		if worst.RestartPending {
			// Exited, and the supervisor relaunches it when the back-off ends:
			// stopped means it will not come back, which this one will.
			st.State = nodeapi.EngineRestarting
		}
	default:
		return nil // a status this build does not know is no statement, not a verdict
	}
	// A process the supervisor restarted more than once is crash-looping in
	// every sense that matters to a reader, even while the current attempt is
	// up: capacity that keeps disappearing is not capacity.
	if st.State == nodeapi.EngineServing && worst.Restarts > 1 {
		st.State = nodeapi.EngineCrashLooping
	}
	return st
}

// engineSeverity orders process statuses so the worst one speaks for the
// worker: one dead engine beside three healthy ones is what a reader needs.
func engineSeverity(status string) int {
	switch status {
	case "crashloop":
		return 4
	case "failed":
		return 3
	case "stopped":
		return 2
	case "starting":
		return 1
	default:
		return 0
	}
}

// slots is the engine's slot count: its own word, else the launch line's.
func (a *Agent) slots(ctx context.Context) int {
	if sr, ok := a.Engine.(engines.SlotReporter); ok && a.Engine != nil {
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		n, ok := sr.Slots(sctx)
		cancel()
		if ok && n > 0 {
			return n
		}
	}
	if a.LaunchedSlots != nil {
		return a.LaunchedSlots()
	}
	return 0
}
