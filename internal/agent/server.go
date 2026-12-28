// Worker HTTP server. Started by `opod join` so the leader can reach this
// node's local inference engine via the mesh. Bound to the agent's tailnet /
// LAN address — not 0.0.0.0 — so only mesh members can connect.
//
// The exposed surface is OpenAI-compatible passthrough to the local engine,
// authenticated with the worker token (the same secret the leader uses for
// outbound calls to this worker). The leader's RoutingEngine talks to this
// endpoint exactly the way it would talk to a standalone vLLM/MLX server.
package agent

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opod-io/opod-core/internal/kvevents"
	"github.com/opod-io/opod-core/pkg/nodeapi"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/fetch"
)

// Server is the worker's HTTP surface.
type Server struct {
	Engine     engines.Engine
	Token      string // shared secret; same value the leader stores in node.worker_token
	Supervisor *Supervisor
	// ModelsDir is the writable root for GGUFs uploaded by the leader's
	// sharding orchestrator (see /v1/process/upload). If empty, upload is
	// refused with 503. Set by `opod join` from cfg.Storage.ModelsDir.
	ModelsDir string
	// Accelerated is true when this worker holds a GPU. llama.cpp needs to be
	// told to use it; see EngineFlags.llamaOffloadArgs.
	Accelerated bool
	// Aliases ties the engine's native model names to the ids this worker was
	// asked to load them under; the heartbeat reports the ids. Shared with the
	// Agent — see aliases.go for why the worker owns this and not the leader.
	Aliases *Aliases

	// What `opod join` was told through the environment contract
	// (config.Env), parsed once there and handed here — the server never
	// reads the process environment itself.
	EngineFlags EngineFlags // OPOD_ENGINE_FLAGS, parsed (ParseEngineFlags)
	Adapters    []Adapter   // OPOD_ADAPTERS, parsed (ParseAdapters); AdaptersErr says why a value was ignored
	AdaptersErr error
	SleepMode   bool // OPOD_SLEEP_MODE: vLLM starts with sleep mode on
	// KVEvents (OPOD_KV_EVENTS): vLLM publishes its prefix-cache events and
	// the worker translates them into block hashes for its heartbeat. Blocks
	// is where they accumulate; nil = the feature is off.
	KVEvents   bool
	Blocks     *kvevents.Translator
	HFToken    string // HF_TOKEN for the worker's own pulls
	HFEndpoint string // HF_ENDPOINT ("" = the public Hub)
	HFHome     string // HF_HOME, where an engine's own pulls land (hubCacheDir)
	HFHubCache string // HF_HUB_CACHE, the cache directory itself
	// Log is where the worker's own load (SelfLoad) reports; nil = slog's
	// default. The HTTP surface answers its caller and needs none.
	Log *slog.Logger
	// launchedSlots is the slot count on the line of the engine this worker
	// last launched (EngineFlags.LaunchSlots); 0 = none launched, or the line
	// named none. The heartbeat reports it when the engine cannot say itself.
	launchedSlots atomic.Int64
	// engineMem is the launched engine's startup memory profile (T33.11).
	engineMem engineMemory
	// slotCache is the running llama-server's slot cache (slotcache.go, T33.9); nil = off.
	slotCache atomic.Pointer[slotCacheState]
	// toolsRefused is why the engine this worker last launched cannot serve a
	// request that offers tools (a string; "" or unset = it can, or this
	// worker launched nothing). noteToolParser sets it; toolparser.go.
	toolsRefused atomic.Value
	// ModelRevision / ModelSHA256 pin the model VERSION this worker serves
	// (R15.16): the Hub revision to fetch and the digest the file must hash to.
	// Empty revision = "main", which moves between pulls; a manager that cares
	// which bytes are served sets both.
	ModelRevision string
	ModelSHA256   string
	// ToolParser names the tool-call parser engine needs for the model with
	// this catalog id, "" when none is known or the model calls no tools
	// (toolparser.go, PLAN T19.25). The worker wires it from its catalog; nil
	// = no catalog, and vLLM and SGLang start with no parser, as before.
	ToolParser func(modelID, engine string) string
	// ReasoningParser names the reasoning parser engine needs for the model
	// with catalog id modelID, or "" (reasoning.go, PLAN T33.2). Wired from the
	// catalog like ToolParser; nil = no parser.
	ReasoningParser func(modelID, engine string) string

	// adapterSet is what this worker holds as LoRA variants (adapters.go).
	adaptersOnce sync.Once
	adapterSet   *adapterState
	// loraLaunched is the LoRA sizing of this worker's own vLLM launch
	// (adapters.go); nil until it launches one.
	loraLaunched atomic.Pointer[loraLaunch]
	// launched is the engine process this worker started for a model, nil when
	// it started none; launchGen counts launches and unloads, so work that
	// waits on one launch notices it was replaced (unload.go).
	launched  atomic.Pointer[launchedEngine]
	launchGen atomic.Int64

	// Drain (OPOD_DRAIN_SECONDS, ParseDrain) bounds how long a stop lets the
	// work already on this worker finish before Start returns and the engine
	// goes (drain.go, T31.6). 0 = stop at once.
	Drain time.Duration
	// Join is the Agent's record of the leader's last answer, for /readyz.
	// nil = this server runs without an agent, and /readyz says not joined.
	Join *JoinState
	// Warm is the engine's warm-up (warmup.go): /readyz is not ready until the
	// engine has answered one generation. nil = no gate.
	Warm *Warmup

	loadCache loadCache // the last engine sample GET /v1/load served (loadroute.go)
	// gang is set once the leader started a process here (/v1/process/start):
	// this worker is a gang member, reached by peers on its processes' own
	// ports, so its stop also waits for them (waitForPeers).
	gang atomic.Bool

	http *http.Server
}

// Start serves on ln until ctx is done, then drains. The caller binds ln
// first, so a taken port fails before anything else starts (T24.160: opod
// join registered with its leader and then died on EADDRINUSE). Returns the
// serve error or nil on graceful shutdown.
func (s *Server) Start(ctx context.Context, ln net.Listener) error {
	if s.Supervisor == nil {
		s.Supervisor = NewSupervisor(nil)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.healthz)
	mux.HandleFunc("/readyz", s.readyz)
	mux.HandleFunc("/v1/models", s.auth(s.listModels))
	mux.HandleFunc("/v1/chat/completions", s.auth(s.chatCompletions))
	mux.HandleFunc("/v1/embeddings", s.auth(s.embeddings))              // the leader talks to a worker over the OpenAI wire — both shapes, not just chat
	mux.HandleFunc("/v1/rerank", s.auth(s.rerank))                      // and rerank (ADR-084): a route the worker does not expose is a 404 the leader cannot explain
	mux.HandleFunc("/v1/sampling-defaults", s.auth(s.samplingDefaults)) // the served model's own sampling defaults (T16.9's penalty gate)
	mux.HandleFunc("/v1/model/load", s.auth(s.modelLoad))               // leader-side placement: pull+load a model on this worker
	mux.HandleFunc("/v1/model/unload", s.auth(s.modelUnload))           // its counterpart: the model leaves this worker (unload.go, feature worker_unload)
	mux.HandleFunc("/v1/model/sleep", s.auth(s.modelSleep))             // sleep tier (build item 13): engine drops its GPU working set, process stays
	mux.HandleFunc("/v1/model/resume", s.auth(s.modelResume))
	mux.HandleFunc(nodeapi.PathLoad, s.auth(s.load))            // a router's fresh load sample (feature "load_pull", ADR-109)
	mux.HandleFunc(nodeapi.PathTokenize, s.auth(s.tokenize))    // the leader has no tokenizer (feature "kv_block_events")   // wake it (sub-second on vLLM)
	mux.HandleFunc("/v1/adapters", s.auth(s.adaptersList))      // LoRA variants held (adapters.go, feature lora)
	mux.HandleFunc("/v1/adapters/load", s.auth(s.adaptersLoad)) // load one into the engine, served as <base>:<name>
	mux.HandleFunc("/v1/adapters/unload", s.auth(s.adaptersUnload))
	mux.HandleFunc("/v1/process/start", s.auth(s.processStart))
	mux.HandleFunc("/v1/process/stop", s.auth(s.processStop))
	mux.HandleFunc("/v1/process/list", s.auth(s.processList))
	mux.HandleFunc("/v1/process/get", s.auth(s.processGet)) // readiness poll for the 202 from /start
	mux.HandleFunc("/v1/process/logs", s.auth(s.processLogs))
	mux.HandleFunc("/v1/process/file", s.auth(s.fileCheck))          // HEAD: does this GGUF exist with matching sha?
	mux.HandleFunc("/v1/process/upload", s.auth(s.fileUpload))       // POST: stream a GGUF up
	mux.HandleFunc(nodeapi.PathProcessFetch, s.auth(s.processFetch)) // POST: pull a GGUF from the Hub into this worker's models dir (a gang's coordinator, T33.14)
	// The leader's traceparent becomes the parent of the request's context, so
	// this worker's call to its engine carries the same trace on (T32.7). The
	// worker exports no spans itself.
	return s.serve(ctx, ln, engines.ContinueTrace(mux))
}

// serve serves on ln until ctx is done, then drains (drain.go).
func (s *Server) serve(ctx context.Context, ln net.Listener, h http.Handler) error {
	s.http = &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 30 * time.Second,
		// A keep-alive connection nobody uses is closed (PLAN T10.32). Longer
		// than every caller's own idle timeout (90 s at most: Go's default
		// transport, httpsafe; the router's pool keeps 2 s), so a caller never
		// reuses a connection this server has just closed — a POST that met
		// that race would not be retried.
		IdleTimeout: 2 * time.Minute,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- s.http.Serve(ln) }()
	select {
	case <-ctx.Done():
		s.drain(ln.Addr().String())
		return nil
	case err := <-errCh:
		if err != nil && err != http.ErrServerClosed {
			return fmt.Errorf("worker serve on %s: %w", ln.Addr(), err)
		}
		return nil
	}
}

// drain is the stop (drain.go): no new connection is taken, the requests
// already running finish, and a gang member waits for its peers — all under one
// bound that starts now. A request still running when the bound passes is cut:
// the manager's grace period is longer than the bound, so the bound is ours to
// spend, not Kubernetes'.
func (s *Server) drain(listen string) {
	deadline := time.Now().Add(s.Drain)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if err := s.http.Shutdown(ctx); err != nil {
		_ = s.http.Close()
		s.logger().Warn("drain bound passed with requests still running on this worker — cut them", "bound", s.Drain)
	}
	if !s.gang.Load() {
		return
	}
	port := 0
	if _, p, err := net.SplitHostPort(listen); err == nil {
		port, _ = strconv.Atoi(p)
	}
	if held := waitForPeers(deadline, port); held > 0 {
		s.logger().Warn("drain bound passed with gang peers still connected — stopping the processes anyway", "bound", s.Drain, "connections", held)
	}
}

// auth gates every worker endpoint: the caller must sign the request as the
// node with this worker's token —
//
//	X-Opod-Auth: v=1,id=...,ts=...,sig=...
//
// (internal/auth). The token itself never travels and is never accepted: the
// worker's API is plain HTTP inside the cluster, so a token sent as a bearer
// would cross the network in clear text on every call. The bearer fallback
// this replaced was kept "for one transition release" in 2026-09; every
// caller has signed since 2026-09-21 (PLAN T10.24).
func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.Token == "" {
			http.Error(w, "worker has no token configured", http.StatusUnauthorized)
			return
		}
		if r.Header.Get(auth.HMACHeader) == "" {
			http.Error(w, "unauthorized: sign the request as the node ("+auth.HMACHeader+"); a bearer token is not accepted", http.StatusUnauthorized)
			return
		}
		// Worker only knows its own token, so the lookup ignores nodeID.
		if _, err := auth.VerifyRequest(r, func(string) (string, error) {
			return s.Token, nil
		}); err != nil {
			http.Error(w, "unauthorized (hmac): "+err.Error(), http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	if err := s.Engine.Health(r.Context()); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprintf(w, "engine: %v", err)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok")
}

// readyz is this worker's readiness (feature "worker_readyz", T24.34): its
// leader accepted its last register or heartbeat AND its engine answers. The
// leader routes only to a worker it accepted, so a worker it refuses is not
// capacity, however healthy its engine. `?join=only` drops the engine half for
// a gang part, whose engine its leader starts later (/v1/process/start).
// /healthz stays the engine alone: a startup check that restarts the pod must
// not fire because the leader is restarting.
func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if ok, why := s.Join.Joined(); !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "not joined: "+why)
		return
	}
	if r.URL.Query().Get("join") != "only" {
		if err := s.Engine.Health(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, "engine: %v", err)
			return
		}
		if ok, why := s.Warm.Ready(); !ok {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, why)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok")
}

func (s *Server) listModels(w http.ResponseWriter, r *http.Request) {
	models, err := s.Engine.List(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	type obj struct {
		ID     string `json:"id"`
		Object string `json:"object"`
	}
	type list struct {
		Object string `json:"object"`
		Data   []obj  `json:"data"`
	}
	out := list{Object: "list"}
	for _, m := range models {
		out.Data = append(out.Data, obj{ID: m, Object: "model"})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// chatCompletions accepts an OpenAI-format chat request and proxies it to the
// local engine. Streaming and non-streaming both supported (the engine's Chat
// returns a channel either way; we re-emit it as SSE for stream=true).
// embeddings is the worker half of ADR-025. The driver implements embeddings
// once for every OpenAI-compatible engine, but a worker only ever ANSWERS the
// routes this server exposes — and it exposed chat alone, so an embeddings
// endpoint served perfectly on a local engine and 404'd the moment a leader
// routed to a worker (found on the design-partner cell: the leader's own error
// was "vllm POST /v1/embeddings: 404 page not found", which points at the
// wrong thing entirely).
func (s *Server) embeddings(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var req struct {
		Model string          `json:"model"`
		Input json.RawMessage `json:"input"` // OpenAI: a string, or an array of strings
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	inputs, err := decodeEmbedInput(req.Input)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ee, ok := s.Engine.(engines.EmbedEngine)
	if !ok {
		http.Error(w, "engine "+s.Engine.Name()+" does not produce embeddings", http.StatusNotImplemented)
		return
	}
	res, err := ee.Embed(r.Context(), engines.EmbedRequest{Model: s.Aliases.Native(req.Model), Inputs: inputs})
	if err != nil {
		writeEngineFailure(w, err)
		return
	}
	// The OpenAI shape, in the caller's order (ADR-025).
	data := make([]map[string]any, 0, len(res.Vectors))
	for i, v := range res.Vectors {
		data = append(data, map[string]any{"object": "embedding", "index": i, "embedding": v})
	}
	out := map[string]any{"object": "list", "model": req.Model, "data": data}
	if res.Usage != nil {
		out["usage"] = map[string]any{"prompt_tokens": res.Usage.PromptTokens, "total_tokens": res.Usage.PromptTokens}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// rerank is the worker half of ADR-084: the leader dials a worker through the
// vLLM driver, which posts to /v1/rerank, and the worker answers from its own
// engine in the shape vLLM answers — so the leader reads a worker and an
// engine the same way. An engine with no rerank route is a named 501, never a
// 404 or a 502.
func (s *Server) rerank(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var req struct {
		Model     string   `json:"model"`
		Query     string   `json:"query"`
		Documents []string `json:"documents"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request", "invalid body: "+err.Error())
		return
	}
	re, ok := s.Engine.(engines.RerankEngine)
	if !ok {
		writeOpenAIError(w, http.StatusNotImplemented, "rerank_not_supported",
			"engine "+s.Engine.Name()+" does not serve rerank")
		return
	}
	res, err := re.Rerank(r.Context(), engines.RerankRequest{
		Model: s.Aliases.Native(req.Model), Query: req.Query, Documents: req.Documents,
	})
	if err != nil {
		var up *engines.UpstreamError
		switch {
		case errors.Is(err, engines.ErrRerankNotSupported):
			writeOpenAIError(w, http.StatusNotImplemented, "rerank_not_supported", err.Error())
		case errors.As(err, &up) && up.Status >= 400 && up.Status < 500:
			// The caller's mistake as the engine saw it (an unknown model, a
			// model that is not a reranker): relayed with its status so the
			// leader can relay it again. An OpenAI-shaped answer goes back as
			// the engine wrote it, as writeEngineFailure does, so its type
			// (exceed_context_size_error) and words reach the caller.
			if json.Valid([]byte(up.Body)) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(up.Status)
				_, _ = io.WriteString(w, up.Body)
				return
			}
			writeOpenAIError(w, up.Status, "upstream_"+strconv.Itoa(up.Status), err.Error())
		default:
			http.Error(w, "engine: "+err.Error(), http.StatusBadGateway)
		}
		return
	}
	results := make([]map[string]any, 0, len(res.Results))
	for _, x := range res.Results {
		results = append(results, map[string]any{"index": x.Index, "relevance_score": x.Score})
	}
	out := map[string]any{"model": req.Model, "results": results}
	if res.Usage != nil {
		out["usage"] = map[string]any{"prompt_tokens": res.Usage.PromptTokens, "total_tokens": res.Usage.TotalTokens}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// writeOpenAIError answers an OpenAI-shaped error, the shape the leader relays
// with its status instead of reading it as a fault of its own.
func writeOpenAIError(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"type": typ, "message": msg}})
}

// decodeEmbedInput accepts both spellings OpenAI allows.
func decodeEmbedInput(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("input required")
	}
	var one string
	if err := json.Unmarshal(raw, &one); err == nil {
		if one == "" {
			return nil, fmt.Errorf("input required")
		}
		return []string{one}, nil
	}
	var many []string
	if err := json.Unmarshal(raw, &many); err != nil {
		return nil, fmt.Errorf("input must be a string or an array of strings")
	}
	if len(many) == 0 {
		return nil, fmt.Errorf("input required")
	}
	return many, nil
}

// workerChatRequest is the chat body a worker reads from its leader.
type workerChatRequest struct {
	Model string `json:"model"`
	// Typed, not map[string]string: the leader's body builder now sends
	// `tool_calls` on an assistant turn, which is an ARRAY, and a
	// map[string]string decode fails the whole request with "cannot
	// unmarshal array into Go value of type string" (review finding,
	// 2026-10-05). The worker is the normal path, so that would have been
	// every tool loop under the control plane.
	Messages []struct {
		Role string `json:"role"`
		// A string, or content parts when the turn carries images (T16.2):
		// decoded as a string, an image turn failed the whole request.
		Content    json.RawMessage `json:"content"`
		ToolCalls  json.RawMessage `json:"tool_calls,omitempty"`
		ToolCallID string          `json:"tool_call_id,omitempty"`
	} `json:"messages"`
	System      string   `json:"system,omitempty"`
	Stream      bool     `json:"stream,omitempty"`
	Temperature *float32 `json:"temperature,omitempty"`
	TopP        *float32 `json:"top_p,omitempty"`
	MaxTokens   *int     `json:"max_tokens,omitempty"`
	Stop        []string `json:"stop,omitempty"`
	// The leader re-serialises a chat through the OpenAI body builder
	// before it reaches this worker, so anything the builder sends and
	// this struct does not name is dropped HERE — one hop short of the
	// engine, invisibly. response_format is carried for that reason
	// (T10.14); the same applies to every field added to the builder.
	ResponseFormat json.RawMessage `json:"response_format,omitempty"`
	Tools          json.RawMessage `json:"tools,omitempty"`
	ToolChoice     json.RawMessage `json:"tool_choice,omitempty"`
	// CacheSalt is the leader's (T26.8). Named here so it never rides Extra:
	// this worker's own driver decides whether its engine takes one.
	CacheSalt string `json:"cache_salt,omitempty"`
	// KVTransfer is the leader's prefill/decode handoff (T16.9). Named here,
	// like the salt, so it never rides Extra: the leader reserves the key
	// against callers (T16.18) and is the only one that sends it.
	KVTransfer json.RawMessage `json:"kv_transfer_params,omitempty"`
}

// workerChatKeys are the keys workerChatRequest consumes. Every other key the
// leader sent is the caller's, carried on to the engine (engines.ChatRequest.
// Extra, PLAN T17.1) — the leader merged them into the body it sent, and this
// hop is where a field the struct does not name used to vanish.
var workerChatKeys = engines.JSONFieldNames(workerChatRequest{})

func (s *Server) chatCompletions(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}
	var req workerChatRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	extra, err := engines.ExtraFields(raw, workerChatKeys)
	if err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(req.Messages) == 0 {
		http.Error(w, "messages required", http.StatusBadRequest)
		return
	}
	if why := s.toolsRefusal(req.Tools, req.ToolChoice); why != "" {
		writeOpenAIError(w, http.StatusBadRequest, "unsupported_request", why)
		return
	}
	msgs := make([]engines.Message, 0, len(req.Messages))
	for _, m := range req.Messages {
		text, images := engines.ParseContent(m.Content)
		msgs = append(msgs, engines.Message{
			Role: m.Role, Content: text, Images: images,
			ToolCalls: m.ToolCalls, ToolCallID: m.ToolCallID,
		})
	}
	engReq := engines.ChatRequest{
		Model:       s.Aliases.Native(req.Model), // an adapter id "<base>:<name>" is vLLM's "<name>"
		System:      req.System,
		Messages:    msgs,
		Temperature: req.Temperature,
		TopP:        req.TopP,
		MaxTokens:   req.MaxTokens,
		Stop:        req.Stop,
		Stream:      true,

		ResponseFormat: req.ResponseFormat,
		Tools:          req.Tools,
		ToolChoice:     req.ToolChoice,
		Extra:          extra,
		CacheSalt:      req.CacheSalt,
		KVTransfer:     req.KVTransfer,
	}
	// The prefill step of a handoff (T16.9): one non-streamed answer, so the
	// engine's kv_transfer_params come back with it — vLLM sends them on no
	// stream. Every other request streams, as always.
	if !req.Stream && engines.HasJSON(req.KVTransfer) {
		s.chatOnce(w, r, engReq, req.Model)
		return
	}
	stream, err := s.Engine.Chat(r.Context(), engReq)
	if err != nil {
		// A field this engine cannot honour is the CALLER's problem, not a
		// bad gateway: answer 400 in the OpenAI shape so the leader relays it
		// verbatim (api.upstreamPassthrough) and the caller reads the field
		// name rather than "502 engine" (T10.8).
		if errors.Is(err, engines.ErrUnsupportedRequest) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
				"type": "unsupported_request", "message": err.Error(),
			}})
			return
		}
		writeEngineFailure(w, err)
		return
	}
	if engines.HasJSON(req.KVTransfer) {
		stream = kvLoadGuard(stream)
	}

	if req.Stream {
		writeSSE(w, r, stream, req.Model)
	} else {
		writeAggregate(w, stream, req.Model)
	}
}

// chatOnce answers the prefill step of a handoff from one non-streamed engine
// call, in the OpenAI shape plus the engine's kv_transfer_params. An engine
// that cannot answer without a stream is refused by name: the leader then
// sends the request unsplit (T16.9's fall-back), never a silent stream.
func (s *Server) chatOnce(w http.ResponseWriter, r *http.Request, req engines.ChatRequest, model string) {
	one, ok := s.Engine.(engines.OneShotChatter)
	if !ok {
		writeOpenAIError(w, http.StatusBadRequest, "unsupported_request", "this worker's engine answers no prefill step: it has no non-streamed chat")
		return
	}
	ans, err := one.ChatOnce(r.Context(), req)
	if err != nil {
		writeEngineFailure(w, err)
		return
	}
	body := map[string]any{
		"object":  "chat.completion",
		"model":   model,
		"choices": []map[string]any{{"index": 0, "message": map[string]any{"role": "assistant", "content": ans.Text}, "finish_reason": ans.FinishReason}},
	}
	if u := ans.Usage; u != nil {
		body["usage"] = usageBody(u)
	}
	if engines.HasJSON(ans.KVTransfer) {
		body["kv_transfer_params"] = ans.KVTransfer
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}

// errKVLoadFailed is what a decode step's engine said by saying nothing.
var errKVLoadFailed = errors.New("kv load failed: the engine ended the decode step with no token and no finish reason — vLLM's answer to a KV transfer it could not complete (a lost transfer, or a prefill engine whose compatibility hash differs)")

// kvLoadGuard watches a DECODE step's stream (T16.9). vLLM fails a KV load it
// cannot complete (kv_load_failure_policy: fail) by ending the stream with no
// token and no finish_reason, and writeSSE would write that as a clean "stop"
// — so the caller got an empty answer and the leader saw a success (the
// design-partner cell, 2026-10-26: a prefill worker restarted onto its
// snapshot, its NIXL compatibility hash no longer matched, and every split
// answered ""). A stream like that ends here in an error instead, before any
// token, which the leader serves whole on this worker.
func kvLoadGuard(in <-chan engines.StreamEvent) <-chan engines.StreamEvent {
	out := make(chan engines.StreamEvent, 16)
	go func() {
		defer close(out)
		produced := false
		for ev := range in {
			if ev.Done && ev.Reason == "" && !produced {
				out <- engines.StreamEvent{Err: errKVLoadFailed}
				for range in { // drain: the producer must never block
				}
				return
			}
			if ev.Delta != "" || ev.Reasoning != "" || engines.HasJSON(ev.ToolCalls) {
				produced = true
			}
			out <- ev
		}
	}()
	return out
}

// writeEngineFailure answers a request whose engine call failed before any
// answer: 502, as always. An engine that could not be reached at all — its
// process dead or restarting — is said in a typed body
// (engines.EngineUnreachableType) so the leader reads it as "nothing
// answered" and asks a sibling worker, instead of an engine error it must
// show. A leader older than the type still reads a 502; every other failure
// keeps the plain-text body an older leader has always read.
func writeEngineFailure(w http.ResponseWriter, err error) {
	if errors.Is(err, engines.ErrUnreachable) {
		writeOpenAIError(w, http.StatusBadGateway, engines.EngineUnreachableType, "engine: "+err.Error())
		return
	}
	// The engine refused the request itself (engines.ClientStatus): its own
	// status and answer go back as they are, so the leader relays the caller's
	// error as the caller's (its upstreamPassthrough) instead of a 502 —
	// a 7,739-token prompt against a 2,048-token slot reached the caller as
	// `502 upstream_error` (design-partner cell, 2026-10-18).
	if status, ok := engines.ClientStatus(err); ok {
		var up *engines.UpstreamError
		errors.As(err, &up)
		if json.Valid([]byte(up.Body)) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, up.Body)
			return
		}
		writeOpenAIError(w, status, "invalid_request_error", up.Body)
		return
	}
	http.Error(w, "engine: "+err.Error(), http.StatusBadGateway)
}

// inBandError is the error object of the chunk that ends a stream whose
// engine failed after the 200. Its type tells the leader what happened
// (engines.StreamBrokenType): the engine's stream broke in transport — the
// leader may still ask a sibling if nothing had been sent — or the engine sent
// an error of its own, relayed with the engine's own message and type, which
// the leader shows and never replays. A leader older than the type ignores
// the whole chunk, as it always did.
func inBandError(err error) map[string]any {
	var own *engines.StreamErroredError
	switch {
	case errors.Is(err, engines.ErrStreamBroken):
		return map[string]any{"message": err.Error(), "type": engines.StreamBrokenType}
	case errors.As(err, &own) && own.Type != "":
		return map[string]any{"message": own.Message, "type": own.Type}
	case errors.As(err, &own):
		return map[string]any{"message": own.Message}
	}
	return map[string]any{"message": err.Error()}
}

func writeSSE(w http.ResponseWriter, r *http.Request, stream <-chan engines.StreamEvent, model string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	flusher, _ := w.(http.Flusher)
	id := fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	created := time.Now().Unix()

	sendChunk := func(payload map[string]any) {
		b, _ := json.Marshal(payload)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
		if flusher != nil {
			flusher.Flush()
		}
	}
	var buf, chunk []byte // reused across every delta of this stream (T15.13)

	// initial role chunk
	sendChunk(map[string]any{
		"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
		"choices": []map[string]any{{
			"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil,
		}},
	})

	defer func() {
		// drain in background so engine producer never blocks
		go func() {
			for range stream {
			}
		}()
	}()

	for ev := range stream {
		if r.Context().Err() != nil {
			return
		}
		if ev.Err != nil {
			sendChunk(map[string]any{"error": inBandError(ev.Err)})
			return
		}
		if ev.Done {
			reason := ev.Reason
			if reason == "" {
				reason = "stop"
			}
			final := map[string]any{
				"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
				"choices": []map[string]any{{
					"index": 0, "delta": map[string]any{}, "finish_reason": reason,
				}},
			}
			if ev.Usage != nil {
				final["usage"] = usageBody(ev.Usage)
			}
			sendChunk(final)
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		if ev.Reasoning != "" {
			// The reasoning parser's output (T33.2), as reasoning_content —
			// the leader reads either name.
			sendChunk(map[string]any{
				"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{"reasoning_content": ev.Reasoning}}},
			})
		}
		if engines.HasJSON(ev.ToolCalls) {
			// Forwarded as the engine sent them — the leader merges or relays
			// (T10.8). The map form is right here: a tool-call fragment is
			// rare next to a token, so the fast appender buys nothing.
			sendChunk(map[string]any{
				"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
				"choices": []map[string]any{{
					"index": 0,
					"delta": map[string]any{"tool_calls": ev.ToolCalls},
				}},
			})
		}
		if engines.HasJSON(ev.Logprobs) {
			// The caller asked for logprobs (T17.1): they ride on the chunk
			// beside the content they describe. The map form, because the fast
			// appender below has no field for them.
			delta := map[string]any{}
			if ev.Delta != "" {
				delta["content"] = ev.Delta
			}
			sendChunk(map[string]any{
				"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
				"choices": []map[string]any{{"index": 0, "delta": delta, "logprobs": ev.Logprobs}},
			})
			continue
		}
		if ev.Delta != "" {
			// The per-token chunk, appended by hand into one reused buffer
			// (engines.AppendChatDeltaChunk, PLAN T15.13): the map form above
			// is kept for the role and final chunks, which run once. The
			// leader parses these bytes; it does not compare them.
			buf = engines.AppendSSEData(buf[:0], engines.AppendChatDeltaChunk(chunk[:0], id, created, model, ev.Delta))
			chunk = chunk[:0]
			_, _ = w.Write(buf)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
	if r.Context().Err() == nil { // closed with no end and nobody left: cut short
		sendChunk(map[string]any{"error": inBandError(engines.StreamUnfinished("engine"))})
	}
}

// LoadRequest is one model load: the body of the worker's own
// /v1/model/load, and the same thing a worker asks of ITSELF when its manager
// named a model in the environment (SelfLoad, selfload.go).
type LoadRequest struct {
	ID         string `json:"id"`
	OllamaName string `json:"ollama_name"`
	Repo       string `json:"repo"`
	File       string `json:"file"` // GGUF file inside the repo (multi-file repos)
	Path       string `json:"path"`
	Pin        bool   `json:"pin"`
}

// ErrLoadBadRequest is the one load failure that is the caller's fault (400);
// every other one is the engine's or the fetch's (502).
var ErrLoadBadRequest = errors.New("bad load request")

func (s *Server) modelLoad(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var req LoadRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	name, err := s.LoadModel(r.Context(), req)
	if err != nil {
		code := http.StatusBadGateway
		if errors.Is(err, ErrLoadBadRequest) {
			code = http.StatusBadRequest
		}
		http.Error(w, err.Error(), code)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "ready", "model": name})
}

// LoadModel makes THIS worker pull a model into its own engine and warm-load
// it (when the engine supports warm loading), returning the engine-native name
// it is resident under. It is the whole of the load: the alias note, the pull,
// the per-engine launch for the engines that have no persistent server, and
// the warm load for the engines that do. Both callers go through here — the
// HTTP route above (the leader-side placement primitive: the leader's
// orchestrator POSTs so a non-sharded model can be pinned to a specific
// worker) and SelfLoad (the worker's own manager named the model in its
// environment) — so there is one load path and not two that drift. Once
// resident, the worker reports the model in its next heartbeat and the leader
// reconciles the placement: a load only has to make the model resident, and
// touches no store.
//
// The caller sends the model's catalog source fields (not a pre-resolved name)
// so the worker resolves the engine-native name against ITS OWN engine —
// correct for a heterogeneous fleet where the worker's engine differs from the
// leader's. Primitive fields (rather than models.Entry) keep this package free
// of an import cycle (models imports agent).
func (s *Server) LoadModel(ctx context.Context, req LoadRequest) (string, error) {
	if req.ID == "" {
		return "", fmt.Errorf("%w: id required", ErrLoadBadRequest)
	}
	name := engines.NativeName(s.Engine.Name(), engines.Source{
		ID: req.ID, OllamaName: req.OllamaName, Repo: req.Repo, Path: req.Path,
	})
	// Remember which id this native name is, before anything can fail: the
	// heartbeat has to report the id even if the engine is still warming.
	s.Aliases.Note(name, req.ID)

	// Pull weights (may take minutes; for llama-server/vLLM the driver Pull is
	// a no-op and the model is fetched at engine launch / load).
	if err := s.Engine.Pull(ctx, name, nil); err != nil {
		return "", fmt.Errorf("pull: %w", err)
	}
	// vLLM has NO persistent server and its driver never starts one — the model
	// only becomes resident once `vllm serve <model>` is running. Launch it here
	// under the supervisor so leader-side placement actually serves. Fire-and-
	// forget (no readiness gate): vLLM binds its port only after a multi-minute
	// model load, so we let it warm up in the background — requests 503 until
	// ready, then the heartbeat reports the model and the leader reconciles.
	// SGLang and TensorRT-LLM pose the same problem: one model per process, a
	// port that binds only after the weights load (launchers.go).
	if l, ok := launcherFor(s.Engine.Name()); ok {
		if err := l.launch(s, name, req.ID); err != nil {
			return "", fmt.Errorf("%s: %w", l.process, err)
		}
		s.noteLaunch(l.process, req.ID, name)
		if l.adapters && s.AdaptersErr == nil && len(s.Adapters) > 0 {
			go s.loadAdaptersWhenReady(req.ID, s.Adapters, s.launchGen.Add(1))
		}
	}
	// llama.cpp whole-model placement (for load-balancing replicas): launch a
	// whole llama-server for this model. Like vLLM, the driver never starts one
	// on its own for a non-sharded placement (only the shard orchestrator does),
	// so `model add --node a,b,c` would otherwise leave nothing serving.
	if strings.HasPrefix(s.Engine.Name(), "llamacpp") || strings.HasPrefix(s.Engine.Name(), "llama-cpp") {
		if err := s.launchLlamaServer(name, req.Repo, req.File, req.Path, req.ID); err != nil {
			return "", fmt.Errorf("llama-server: %w", err)
		}
		s.noteLaunch("llama-server", req.ID, name)
	}
	// Warm-load into memory when the engine can (ollama). Engines that can't
	// (vLLM/MLX/llama-server) don't implement Loader — the Pull above is enough
	// and they become resident on first use; treat that as success.
	if l, ok := s.Engine.(engines.Loader); ok {
		if err := l.Load(ctx, name, req.Pin); err != nil && !errors.Is(err, engines.ErrUnloadNotSupported) {
			return "", fmt.Errorf("load: %w", err)
		}
	}
	return name, nil
}

// launchVLLM (re)starts `vllm serve <model>` on the host:port the vLLM driver
// probes, replacing any model already being served (exclusive placement). It
// does NOT wait for readiness: vLLM binds its port only after a lengthy model
// load, so gating here would time out — the supervisor starts it in the
// background (restarting on crash) and the model becomes servable when vLLM
// finishes warming up, observed via the engine's /v1/models on the next heartbeat.
func (s *Server) launchVLLM(model, servedName string) error {
	if err := s.resolveSpecDraft("vllm"); err != nil {
		return err
	}
	host, port := s.engineAddr(8000)
	cmdline, err := s.vllmCmdline(model, servedName, host, port)
	if err != nil {
		return err
	}
	s.launchedSlots.Store(int64(s.EngineFlags.LaunchSlots("vllm")))
	s.noteToolParser("vllm", cmp.Or(servedName, model))
	_ = s.Supervisor.Stop("vllm-serve") // exclusive: one model per worker
	s.engineMem.reset()                 // a figure never outlives the process that printed it (T33.11)
	env := map[string]string{"VLLM_WORKER_MULTIPROC_METHOD": "spawn"}
	if len(s.Adapters) > 0 {
		env["VLLM_ALLOW_RUNTIME_LORA_UPDATING"] = "True" // the /v1/load_lora_adapter route
	}
	if s.sleepModeArgs() != "" {
		env["VLLM_SERVER_DEV_MODE"] = "1" // exposes /sleep, /wake_up, /is_sleeping
	}
	s.startKVEvents()
	_, err = s.Supervisor.Start(context.Background(), ProcessSpec{
		ID:          "vllm-serve",
		Command:     "/bin/sh",
		Args:        []string{"-lc", cmdline},
		Env:         env,
		ServeAddr:   net.JoinHostPort(host, strconv.Itoa(port)),
		Restart:     true,
		MaxRestarts: 3,
		Adapt:       vllmFitContext(s.EngineFlags, cmdline),
		OnLine:      s.engineMem.observeVLLM,
	})
	if err == nil {
		s.noteLoRALaunch()
	}
	return err
}

// vllmCmdline is the shell line launchVLLM runs.
//
// Launch via a login shell with `exec`, NOT a bare exec.Command: vLLM's
// multiprocessing worker-spawn hangs before loading when launched directly by
// the (multithreaded, new-process-group, null-stdin) supervisor, but starts
// fine from a shell — so mirror the shell invocation and let exec replace sh
// with vllm so the supervisor still monitors the real PID. Flags:
//
//	--trust-remote-code       many HF repos (MiMo, some Qwen) ship custom code
//	--gpu-memory-utilization  0.90 default OOMs on KV-cache right after loading
//	                          weights (grabs ~full VRAM then exits); 0.85 leaves headroom
//
// VLLM_WORKER_MULTIPROC_METHOD=spawn avoids fork-in-multithreaded-parent deadlocks.
// --served-model-name <catalog id>: vLLM otherwise serves under the HF repo
// name; serving under the catalog id means the model routes end-to-end by id
// (heartbeat placement, router, and this worker's proxy all agree) with no
// name translation. Falls back to the repo name when the id is empty.
//
// --tensor-parallel-size: split the model across ALL GPUs on this box (TP
// belongs inside one machine — a fat NVLink/PCIe link). Auto-detect the count
// (NVIDIA via nvidia-smi, else /dev/dri render nodes for AMD/Intel) so a
// multi-GPU worker uses every GPU instead of vLLM's default of 1. Needs the
// container launched with a large --shm-size for the per-GPU
// worker processes' shared memory.
// vLLM requires tensor-parallel-size to DIVIDE the model's attention-head
// count (almost always a power of 2), and to be <= the GPU count. So pick the
// largest power of 2 <= detected GPUs (5 GPUs -> TP=4, not 5 which would fail
// "heads (32) must be divisible by 5"). Detect via nvidia-smi, else /dev/dri.
// --gpu-memory-utilization: 0.85 by default. When the worker was given a
// per-worker VRAM budget (OPOD_VRAM_BUDGET_GB, set by a control plane or by
// hand — `opod join --vram-budget`), the fraction is budget / device VRAM
// (clamped 0.05–0.95) so several workers can share one device under a
// ledger instead of each grabbing 85% of it. The device size is the
// manager's OPOD_CARD_MIB, else nvidia-smi's; with neither the default stands
// (MemFractionShell).
// Plan flags (OPOD_ENGINE_FLAGS) may pin TP / utilisation and add the
// capacity knobs the control plane exposes (max_model_len, kv dtype, …).
//
// --revision: a worker that pins a model version and has no prefetched
// snapshot of it lets vLLM pull — at that revision, not at the branch head
// (pinnedSource).
func (s *Server) vllmCmdline(model, servedName, host string, port int) (string, error) {
	source, revArgs, err := s.pinnedSource(model)
	if err != nil {
		return "", err
	}
	if servedName == "" {
		servedName = model
	}
	flagOverrides, flagArgs := s.EngineFlags.vllmShellOverrides()
	// LoRA slots (adapters.go): only when the plan configures adapters, so an
	// endpoint without any runs the engine exactly as before.
	adapters, adErr := s.Adapters, s.AdaptersErr
	if adErr != nil {
		s.logf("%v — adapters ignored", adErr)
	}
	if la := vllmLoRAArgs(len(adapters), MaxAdapterRank(adapters)); la != "" {
		flagArgs = strings.TrimSpace(flagArgs + " " + la)
	}
	if ta := s.toolParserArgs("vllm", servedName); ta != "" {
		flagArgs = strings.TrimSpace(flagArgs + " " + ta)
	}
	if ra := s.reasoningParserArgs("vllm", servedName); ra != "" {
		flagArgs = strings.TrimSpace(flagArgs + " " + ra)
	}
	// MemFractionShell is CONCATENATED, never part of the format: it contains an
	// awk `printf "%.2f"`, which Sprintf would read as a verb of its own and
	// shift every argument after it.
	cmdline := gpuCountShell + MemFractionShell("vllm") + fmt.Sprintf(
		"%s "+
			"exec vllm serve '%s' %s --served-model-name '%s' '%s' --host %s --port %d "+
			"--trust-remote-code --gpu-memory-utilization \"$U\" --tensor-parallel-size \"$TP\" %s %s",
		flagOverrides, source, revArgs, servedName, model, host, port, flagArgs, strings.TrimSpace(s.sleepModeArgs()+" "+s.vllmKVEventsArgs(flagArgs)))
	return cmdline, nil
}

// vllmMaxLenHint is vLLM's own refusal when the memory left after the weights
// cannot hold the KV cache of the model's full context: "… the estimated
// maximum model length is 66352. Try increasing gpu_memory_utilization …".
var vllmMaxLenHint = regexp.MustCompile(`estimated maximum model length is (\d+)`)

// vllmFitContext returns the Adapt hook for the vLLM launch: when the plan did
// not pin max_model_len and vLLM refused to start because the budget cannot
// hold the model's full context, relaunch with the length vLLM computed (a
// little under it, on a 256 boundary). A budget that holds the weights but
// not a 131k-token context is the common case under a VRAM ledger
// (llama-3.1-8b at 24 GB: 16 GiB of KV wanted, 8 GiB left — 2026-09-13), and
// the honest answer is a shorter context, logged, not a crash loop. A pinned
// max_model_len is the operator's choice and is never overridden.
func vllmFitContext(flags EngineFlags, cmdline string) func([]string) ([]string, bool) {
	if _, pinned := flags.posInt("max_model_len", 512, 1<<22); pinned {
		return nil
	}
	return func(tail []string) ([]string, bool) {
		if n, ok := vllmFittedLen(tail); ok {
			return []string{"-lc", cmdline + " --max-model-len " + strconv.Itoa(n)}, true
		}
		return nil, false
	}
}

// vllmFittedLen reads vLLM's hint out of its last lines and returns the
// context length to relaunch with: 90% of the estimate, rounded down to 256.
func vllmFittedLen(tail []string) (int, bool) {
	for i := len(tail) - 1; i >= 0; i-- {
		m := vllmMaxLenHint.FindStringSubmatch(tail[i])
		if m == nil {
			continue
		}
		n, err := strconv.Atoi(m[1])
		if err != nil {
			return 0, false
		}
		n = (n * 9 / 10) / 256 * 256
		if n < 512 {
			return 0, false
		}
		return n, true
	}
	return 0, false
}

// modelSource is what a safetensors engine is pointed at. When the models
// directory holds a complete snapshot of the repo at this worker's pinned
// revision (`opod fetch --snapshot`, run ahead of the launch), the engine loads
// that directory: no pull inside the launch path, and the revision the plan
// pinned is the one served. Otherwise it is the repo name, and the engine
// pulls it itself as it always has.
func (s *Server) modelSource(model string) string {
	if dir, ok := fetch.SnapshotPath(s.ModelsDir, model, s.ModelRevision); ok {
		s.logf("serving %s from its prefetched snapshot %s", model, dir)
		return dir
	}
	return model
}

// pinnedSource is modelSource plus the engine arguments that keep a pinned
// revision pinned. A snapshot directory IS the revision, so it needs none.
// A repo name the engine pulls for itself does: without `--revision` the
// engine resolves the branch head, and a worker told to serve one version
// would quietly serve whatever the repo holds today. vLLM and SGLang spell
// the flag the same way. A revision that cannot be passed safely refuses the
// launch — serving the wrong bytes is worse than not serving.
func (s *Server) pinnedSource(model string) (source, revArgs string, err error) {
	source = s.modelSource(model)
	rev := strings.TrimSpace(s.ModelRevision)
	if source != model || rev == "" {
		return source, "", nil
	}
	if err := fetch.ValidRevision(rev); err != nil {
		return "", "", fmt.Errorf("model %s: %w", model, err)
	}
	return source, "--revision " + shellQuoteAll([]string{rev}), nil
}

// launchSGLang (re)starts SGLang's server for one model, on the host:port the
// driver probes. It mirrors launchVLLM because the two engines pose the same
// problem — one model per process, a port that binds only after a long load —
// and differ only in flag names:
//
//	--tp-size              how many cards (auto-detected, same power-of-two rule)
//	--mem-fraction-static  how much of each (from the worker's VRAM budget;
//	                       absent without one, and SGLang sizes itself)
//	--served-model-name    serve under the catalog id, so routing needs no
//	                       name translation anywhere in the fleet
//
// SGLang has no sleep mode, so there is no equivalent of vLLM's dev-mode flags.
func (s *Server) launchSGLang(model, servedName string) error {
	if err := s.resolveSpecDraft("sglang"); err != nil {
		return err
	}
	host, port := s.engineAddr(30000)
	cmdline, err := s.sglangCmdline(model, servedName, host, port)
	if err != nil {
		return err
	}
	s.launchedSlots.Store(int64(s.EngineFlags.LaunchSlots("sglang")))
	s.noteToolParser("sglang", cmp.Or(servedName, model))
	_ = s.Supervisor.Stop("sglang-serve") // exclusive: one model per worker
	s.startKVEvents()
	_, err = s.Supervisor.Start(context.Background(), ProcessSpec{
		ID:          "sglang-serve",
		Command:     "/bin/sh",
		Args:        []string{"-lc", cmdline},
		ServeAddr:   net.JoinHostPort(host, strconv.Itoa(port)),
		Restart:     true,
		MaxRestarts: 3,
		Explain:     sglangMemFractionExplain,
	})
	return err
}

// sglangMemFractionHint is SGLang's own refusal when its static memory share
// is too small, most often with a speculative draft on a small card:
// "… Raise --mem-fraction-static above 0.532 (minimum viable = …)".
var sglangMemFractionHint = regexp.MustCompile(`Raise --mem-fraction-static above ([0-9]*\.?[0-9]+)`)

// sglangMemFractionExplain turns that refusal into the setting an operator
// changes: the worker's engine flag mem_fraction_static, at the next
// hundredth above SGLang's minimum. The share is not raised by itself (Hadi,
// 2026-11-10, PLAN T29.19): more for the static share is less for requests'
// KV cache on that card, so it is the operator's call.
func sglangMemFractionExplain(tail []string) string {
	for i := len(tail) - 1; i >= 0; i-- {
		m := sglangMemFractionHint.FindStringSubmatch(tail[i])
		if m == nil {
			continue
		}
		floor, err := strconv.ParseFloat(m[1], 64)
		if err != nil || floor <= 0 || floor >= 1 {
			return ""
		}
		want := math.Floor(floor*100)/100 + 0.01 // strictly above, on a hundredth
		if want >= 1 {
			return ""
		}
		return fmt.Sprintf("SGLang needs a larger static memory share than it was given: set the engine flag mem_fraction_static to %.2f or more (SGLang asks for more than %s; a speculative draft model takes part of the card), or give the worker a larger card", want, m[1])
	}
	return ""
}

// sglangCmdline is the shell line launchSGLang runs; `--revision` follows the
// same rule as vLLM's (pinnedSource).
func (s *Server) sglangCmdline(model, servedName, host string, port int) (string, error) {
	source, revArgs, err := s.pinnedSource(model)
	if err != nil {
		return "", err
	}
	if servedName == "" {
		servedName = model
	}
	flagOverrides, flagArgs := s.EngineFlags.withSelfDraft(source).sglangShellOverrides()
	if ta := s.toolParserArgs("sglang", servedName); ta != "" {
		flagArgs = strings.TrimSpace(flagArgs + " " + ta)
	}
	if ra := s.reasoningParserArgs("sglang", servedName); ra != "" {
		flagArgs = strings.TrimSpace(flagArgs + " " + ra)
	}
	// No budget, no fraction: SGLang then sizes its pool from the card itself
	// (SGLangMemFractionFlag).
	// --enable-metrics: SGLang serves /metrics only when asked, and the driver's
	// Load reads it — without it every load sample failed with a 404 and the
	// worker reported no KV use, queue, throughput or KV pool at all.
	cmdline := gpuCountShell + MemFractionShell("sglang") + fmt.Sprintf(
		"%s "+
			"exec python3 -m sglang.launch_server --model-path '%s' %s --served-model-name '%s' --host %s --port %d "+
			"--trust-remote-code --enable-metrics "+SGLangMemFractionFlag+" --tp-size \"$TP\" %s",
		flagOverrides, source, revArgs, servedName, host, port, strings.TrimSpace(flagArgs+" "+s.sglangKVEventsArgs(flagArgs)))
	return cmdline, nil
}

// launchLlamaServer (re)starts a whole `llama-server` for a non-sharded llama.cpp
// placement, on the host:port the llama.cpp driver probes. Exclusive (one model
// per worker), fire-and-forget (llama-server binds its port only after a possibly
// multi-GB HF pull, so a readiness gate would time out). --alias makes it serve
// under the catalog id so the model routes end-to-end by id with no translation.
func (s *Server) launchLlamaServer(nativeName, repo, file, path, alias string) error {
	host, port := "127.0.0.1", 8080
	if ep, ok := s.Engine.(interface{ Endpoint() string }); ok {
		if u, err := url.Parse(ep.Endpoint()); err == nil {
			if h := u.Hostname(); h != "" {
				host = h
			}
			if p := u.Port(); p != "" {
				if n, err := strconv.Atoi(p); err == nil {
					port = n
				}
			}
		}
	}
	// Before a pull that can be many GB: a worker holding a GPU that llama.cpp
	// cannot reach would serve from the CPU (llamadevices.go).
	if err := s.checkLlamaReachesDevice(context.Background()); err != nil {
		return err
	}
	if err := s.resolveSpecDraft("llamacpp"); err != nil {
		return err
	}
	// Pull the file ourselves (exclusive, atomic — models.FetchGGUF) and hand
	// llama-server a path: its own downloader wrote into the shared node cache
	// beside other workers' and corrupted the file (cell, 2026-09-14).
	if path == "" && repo != "" && file != "" && s.ModelsDir != "" {
		fctx, cancel := context.WithTimeout(context.Background(), 6*time.Hour) // not the request's: a client that gives up must not abort a 40 GB pull
		p, err := fetch.GGUF(fctx, repo, file, s.ModelsDir, fetch.Options{Log: slog.Default(), Token: s.HFToken, Endpoint: s.HFEndpoint,
			Revision: s.ModelRevision, SHA256: s.ModelSHA256})
		cancel()
		if err != nil {
			return fmt.Errorf("fetch %s/%s: %w", repo, file, err)
		}
		path = p
	}
	src := llamaModelSource(nativeName, repo, file, path)
	if alias == "" {
		alias = nativeName
	}
	args := append(src, "--host", host, "--port", strconv.Itoa(port), "--alias", alias, "--metrics") // --metrics: /metrics for the load signals the heartbeat carries
	flags := s.EngineFlags
	args = append(args, flags.llamaArgs()...)                     // plan flags: ctx, ngl, parallel, kv cache type, extra
	args = append(args, flags.llamaOffloadArgs(s.Accelerated)...) // offload to the card this worker reserved, unless the plan pinned ngl
	// slot_cache (T33.9): a save path on the models volume, one per model; the
	// saved slots come back once the engine answers, and SaveSlots writes them
	// on the way out.
	s.slotCache.Store(nil)
	if flags.slotCacheOn() && s.ModelsDir != "" && !flags.extraHasPrefix("--slot-save-path") {
		dir := slotCacheDir(s.ModelsDir, alias)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			s.logf("slot cache: %v — started without it", err)
		} else {
			args = append(args, "--slot-save-path", dir)
			sc := &slotCacheState{dir: dir, base: "http://" + net.JoinHostPort(host, strconv.Itoa(port))}
			s.slotCache.Store(sc)
			go s.restoreSlots(context.Background(), sc)
		}
	}
	s.launchedSlots.Store(int64(flags.LaunchSlots("llamacpp")))
	// The engine's pool is unreadable without its layout (PLAN T23.2); a line
	// whose layout cannot be read leaves the driver untold, and it states none.
	if kl, ok := s.Engine.(engines.KVLayoutSetter); ok {
		if unified, known := flags.llamaKVUnified(); known {
			kl.SetKVUnified(unified)
		}
	}
	_ = s.Supervisor.Stop("llama-server") // exclusive: one model per worker
	// Launch via a login shell + exec, NOT a bare exec.Command: the direct
	// supervisor launch (new process group, null stdin) makes the Intel CPU
	// llama-server SEGFAULT, but it runs fine from a shell (same fix as the vLLM
	// supervisor hang). exec replaces sh so the supervisor still monitors the PID.
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = "'" + strings.ReplaceAll(a, "'", "'\\''") + "'"
	}
	_, err := s.Supervisor.Start(context.Background(), ProcessSpec{
		ID:          "llama-server",
		Command:     "/bin/sh",
		Args:        []string{"-lc", "exec llama-server " + strings.Join(quoted, " ")},
		ServeAddr:   net.JoinHostPort(host, strconv.Itoa(port)),
		Restart:     true,
		MaxRestarts: 5,
	})
	return err
}

// ---- process management endpoints ----
//
// Used by the leader's sharding orchestrator to launch rpc-server (and
// other helper processes) on workers without SSH. All endpoints are
// token-auth'd via the auth middleware.

// processStart spawns the process and returns 202 IMMEDIATELY, without waiting
// for its readiness probe. The caller polls /v1/process/get until the status
// leaves "starting".
//
// It used to call Supervisor.Start, which blocks until healthy — and that is
// unworkable over HTTP. A shard coordinator's ReadyTimeout is 15 minutes or more (a
// real cross-RPC model load) while the leader's client times out in 60s, so the leader
// reported a failed create for a process that was loading fine. Worse, Start was
// handed r.Context(): when the client gave up, the cancelled request context tore
// down the very process it was waiting for.
func (s *Server) processStart(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var spec ProcessSpec
	if err := json.NewDecoder(r.Body).Decode(&spec); err != nil {
		http.Error(w, "invalid body: "+err.Error(), http.StatusBadRequest)
		return
	}
	s.gang.Store(true) // a part (or a gang's head) — its stop waits for peers (drain.go)
	if spec.KVEvents {
		s.startKVEvents() // a gang's head engine publishes here (no-op unless OPOD_KV_EVENTS=1)
	}
	info, err := s.Supervisor.StartAsync(spec)
	if err != nil {
		// Registration errors only (bad spec, duplicate id). A spawn/readiness
		// failure arrives later on the process record as status "failed".
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": err.Error(),
			"info":  info,
		})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(info)
}

// processGet is the readiness poll that pairs with processStart's 202.
func (s *Server) processGet(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if id == "" {
		http.Error(w, "id query param required", http.StatusBadRequest)
		return
	}
	info, ok := s.Supervisor.Get(id)
	if !ok {
		http.Error(w, "process "+id+" not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(info)
}

func (s *Server) processStop(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	if err := s.Supervisor.Stop(req.ID); err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) processList(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.Supervisor.List())
}

func (s *Server) processLogs(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if id == "" {
		http.Error(w, "id query param required", http.StatusBadRequest)
		return
	}
	n := 100
	if v := r.URL.Query().Get("lines"); v != "" {
		_, _ = fmt.Sscanf(v, "%d", &n)
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	for _, line := range s.Supervisor.Logs(id, n) {
		_, _ = io.WriteString(w, line+"\n")
	}
}

// fileCheck answers "do you already have this GGUF?". Used by the leader's
// sharding orchestrator to skip a multi-GB upload when the file is already
// present on the worker (e.g. the worker was a shard host last time too).
//
// Request:  HEAD /v1/process/file?name=<basename>&sha256=<hex>
// Response: 200 OK with header X-File-Path: <abs path on worker>
//
//	404 Not Found    — file missing or sha mismatch
//	503 if no ModelsDir is configured on this worker
//
// `name` must be a bare basename — no path separators. The worker resolves
// it under ModelsDir/<name> to prevent path-escape attacks even with a
// trusted leader.
func (s *Server) fileCheck(w http.ResponseWriter, r *http.Request) {
	if s.ModelsDir == "" {
		http.Error(w, "worker has no models_dir configured", http.StatusServiceUnavailable)
		return
	}
	name := r.URL.Query().Get("name")
	want := strings.ToLower(r.URL.Query().Get("sha256"))
	if name == "" || want == "" {
		http.Error(w, "name and sha256 required", http.StatusBadRequest)
		return
	}
	if strings.ContainsAny(name, "/\\") || name == "." || name == ".." {
		http.Error(w, "name must be a basename", http.StatusBadRequest)
		return
	}
	path := filepath.Join(s.ModelsDir, name)
	got, err := sha256File(path)
	if err != nil || got != want {
		http.Error(w, "missing or sha mismatch", http.StatusNotFound)
		return
	}
	w.Header().Set("X-File-Path", path)
	w.WriteHeader(http.StatusOK)
}

// fileUpload streams a GGUF (or any opaque blob) from the request body into
// ModelsDir/<name>, verifying sha256 on completion. On mismatch the file is
// removed and 422 returned.
//
// Request:  POST /v1/process/upload?name=<basename>&sha256=<hex>
//
//	body: raw file contents (no multipart wrapper — Content-Length
//	      is the size)
//
// Response: 200 OK  {"path": "<abs path>", "sha256": "<hex>", "size": <n>}
//
//	422     {"error": "sha mismatch: got X want Y"}
//	503     if no ModelsDir is configured
//
// The file is written to a unique temp sibling first and renamed on success,
// so an interrupted upload doesn't leave a partial file the leader might
// see and skip on the next check, and two concurrent uploads of the same
// name can't interleave writes into a shared temp path.
func (s *Server) fileUpload(w http.ResponseWriter, r *http.Request) {
	if s.ModelsDir == "" {
		http.Error(w, "worker has no models_dir configured", http.StatusServiceUnavailable)
		return
	}
	defer r.Body.Close()
	name := r.URL.Query().Get("name")
	want := strings.ToLower(r.URL.Query().Get("sha256"))
	if name == "" || want == "" {
		http.Error(w, "name and sha256 required", http.StatusBadRequest)
		return
	}
	if strings.ContainsAny(name, "/\\") || name == "." || name == ".." {
		http.Error(w, "name must be a basename", http.StatusBadRequest)
		return
	}
	if err := os.MkdirAll(s.ModelsDir, 0o755); err != nil {
		http.Error(w, "mkdir models_dir: "+err.Error(), http.StatusInternalServerError)
		return
	}

	finalPath := filepath.Join(s.ModelsDir, name)
	// Unique temp file per request: concurrent uploads of the same name must
	// not share one partial path, or they'd corrupt each other. Renamed over
	// finalPath only after the sha check passes.
	out, err := os.CreateTemp(s.ModelsDir, name+".partial-*")
	if err != nil {
		http.Error(w, "create: "+err.Error(), http.StatusInternalServerError)
		return
	}
	tmpPath := out.Name()

	// No size cap on purpose: multi-GB GGUF uploads are the feature, and the
	// endpoint is token-gated.
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(out, h), r.Body)
	closeErr := out.Close()
	if copyErr != nil {
		_ = os.Remove(tmpPath)
		http.Error(w, "write: "+copyErr.Error(), http.StatusBadGateway)
		return
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		http.Error(w, "close: "+closeErr.Error(), http.StatusInternalServerError)
		return
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != want {
		_ = os.Remove(tmpPath)
		http.Error(w, fmt.Sprintf("sha mismatch: got %s want %s", got, want), http.StatusUnprocessableEntity)
		return
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		http.Error(w, "rename: "+err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"path":   finalPath,
		"sha256": got,
		"size":   n,
	})
}

// sha256File reads path and returns the hex-encoded sha256, or an error if
// the file can't be read.
func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func writeAggregate(w http.ResponseWriter, stream <-chan engines.StreamEvent, model string) {
	defer func() {
		go func() {
			for range stream {
			}
		}()
	}()

	var text, thinking strings.Builder // thinking: the reasoning parser's output (T33.2)
	var tools engines.ToolCallAccumulator
	var logprobs engines.LogprobsAccumulator
	var usage *engines.Usage
	reason := "stop"
	done := false
	for ev := range stream {
		if ev.Err != nil {
			http.Error(w, "engine: "+ev.Err.Error(), http.StatusBadGateway)
			return
		}
		if ev.Done {
			done = true
			usage = ev.Usage
			if ev.Reason != "" {
				reason = ev.Reason
			}
			break
		}
		tools.Add(ev.ToolCalls)
		logprobs.Add(ev.Logprobs)
		text.WriteString(ev.Delta)
		thinking.WriteString(ev.Reasoning)
	}
	if !done {
		http.Error(w, "engine: "+engines.StreamUnfinished("engine").Error(), http.StatusBadGateway)
		return
	}
	// A call with finish_reason "stop" is a call every client ignores, so an
	// engine that sent no reason of its own gets the one its content implies
	// (review finding, 2026-10-05).
	if !tools.Empty() && reason == "stop" {
		reason = "tool_calls"
	}
	if n := tools.Skipped(); n > 0 {
		slog.Warn("tool-call fragments did not parse; the merged answer is incomplete", "skipped", n, "model", model)
	}
	resp := map[string]any{
		"id":      fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano()),
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]any{{
			"index":         0,
			"message":       assistantMessage(text.String(), thinking.String(), &tools),
			"finish_reason": reason,
		}},
	}
	if lp := logprobs.JSON(); lp != nil {
		resp["choices"].([]map[string]any)[0]["logprobs"] = lp
	}
	if usage != nil {
		resp["usage"] = usageBody(usage)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// usageBody is an engine's usage in the OpenAI shape the leader reads. The
// cached count rides in prompt_tokens_details only when the engine reported
// one, so the leader's span can say it (T32.6).
func usageBody(u *engines.Usage) map[string]any {
	m := map[string]any{
		"prompt_tokens":     u.PromptTokens,
		"completion_tokens": u.CompletionTokens,
		"total_tokens":      u.TotalTokens,
	}
	if u.CachedTokens > 0 {
		m["prompt_tokens_details"] = map[string]int{"cached_tokens": u.CachedTokens}
	}
	return m
}

// sleepModeArgs: a manager sets OPOD_SLEEP_MODE=1 on a worker whose plan uses
// the sleep tier; vLLM then starts with sleep mode on (CUDA only — the
// planner keeps the tier off other vendors).
func (s *Server) sleepModeArgs() string {
	if s.SleepMode {
		return "--enable-sleep-mode"
	}
	return ""
}

// modelSleep / modelResume (sleep tier, build item 13). An engine without
// sleep mode answers 501 "unsupported" so the caller parks the pod instead —
// never a fake "sleeping".
func (s *Server) modelSleep(w http.ResponseWriter, r *http.Request) {
	s.sleepCall(w, r, true)
}

func (s *Server) modelResume(w http.ResponseWriter, r *http.Request) {
	s.sleepCall(w, r, false)
}

func (s *Server) sleepCall(w http.ResponseWriter, r *http.Request, sleep bool) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	sl, ok := s.Engine.(engines.Sleeper)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotImplemented)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "unsupported", "engine": s.Engine.Name(), "reason": "engine has no sleep mode; park the pod instead"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	var err error
	if sleep {
		err = sl.Sleep(ctx)
	} else {
		err = sl.Resume(ctx)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	status := "resumed"
	if sleep {
		status = "sleeping"
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"status": status, "engine": s.Engine.Name()})
}

// assistantMessage is the aggregated answer's `message` object: content, and
// `tool_calls` only when the model actually made one. The key is left out
// otherwise rather than sent empty, because a client that sees the key
// reasonably assumes there is a call in it (T10.8).
func assistantMessage(content, reasoning string, tools *engines.ToolCallAccumulator) map[string]any {
	msg := map[string]any{"role": "assistant", "content": content}
	if reasoning != "" {
		msg["reasoning_content"] = reasoning // T33.2
	}
	if calls := tools.Calls(); len(calls) > 0 {
		msg["tool_calls"] = calls
	}
	return msg
}

// LaunchedSlots is the slot count on the launch line of the engine this worker
// last started (ADR-091), 0 when it started none or the line named none.
func (s *Server) LaunchedSlots() int { return int(s.launchedSlots.Load()) }

// EngineMemory is what the engine this worker launched said its card's memory
// went to at start (PLAN T33.11; vLLM only today). nil = nothing said yet.
func (s *Server) EngineMemory() *nodeapi.EngineMemory { return s.engineMem.get() }

// processFetch pulls one GGUF from the Hub into this worker's models directory
// and answers its path (nodeapi.PathProcessFetch). A llama.cpp gang's
// coordinator is the only part that opens the file — the rpc-servers get their
// tensors from it over the network — so the leader asks the coordinator's
// worker to fetch it, instead of pulling the file itself and uploading it to
// every part (PLAN T33.14). The pull is fetch.GGUF, the one a single worker
// makes: a file a manager prefetched into this directory is found, not pulled
// again, and a pull already running is waited for.
//
// The pull runs on its own clock, not the request's: a leader that gives up
// must not abort a 40 GB pull half-way; its next create finds the file whole.
func (s *Server) processFetch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if s.ModelsDir == "" {
		http.Error(w, "worker has no models directory configured: start it with --models-dir (or OPOD_MODELS_DIR)", http.StatusServiceUnavailable)
		return
	}
	var req nodeapi.FetchRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
		http.Error(w, "fetch: body must be {\"repo\", \"file\"}: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.Repo == "" || req.File == "" {
		http.Error(w, "fetch: repo and file are required", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 6*time.Hour)
	defer cancel()
	path, err := fetch.GGUF(ctx, req.Repo, req.File, s.ModelsDir, fetch.Options{Log: slog.Default(), Token: s.HFToken, Endpoint: s.HFEndpoint,
		Revision: s.ModelRevision, SHA256: s.ModelSHA256})
	if err != nil {
		http.Error(w, fmt.Sprintf("fetch %s/%s on this worker: %v", req.Repo, req.File, err), http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(nodeapi.FetchResponse{Path: path})
}
