// Package leader is the leader process's HTTP surface: the OpenAI gateway,
// the /admin/v1 routes an external manager drives, and the protocol adapters.
// It owns the chi router and the *http.Server lifecycle.
package leader

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opod-io/opod-core/internal/api"
	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/internal/cache"
	"github.com/opod-io/opod-core/internal/config"
	"github.com/opod-io/opod-core/internal/engines"
	"github.com/opod-io/opod-core/internal/events"
	"github.com/opod-io/opod-core/internal/lifecycle"
	"github.com/opod-io/opod-core/internal/models"
	"github.com/opod-io/opod-core/internal/router"
	"github.com/opod-io/opod-core/internal/scheduler"
	"github.com/opod-io/opod-core/internal/store"
	"github.com/opod-io/opod-core/internal/usage"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Server is the leader-side HTTP server.
type Server struct {
	// rebuild says whether the worker registry is still being rebuilt after a
	// boot that found it empty (internal/leader/nodes.go).
	rebuild *registryRebuild

	cfg    *config.Config
	store  store.Store
	engine engines.Engine
	cat    []models.Entry
	// catSources is cat as the engines package reads it, built once: it was
	// rebuilt per reported model per heartbeat (models_admin.go, T15.12).
	catSources []engines.Source
	log        *slog.Logger
	http       *http.Server

	router *router.Router
	orch   *scheduler.Orchestrator
	// OnListen, when set, runs once every listener of Start has bound and
	// before any request is served: what `opod up` says "ready" from — never
	// before the port is known to be ours. addr is the main listener's.
	OnListen func(addr string)
	// listener is the bound socket (Start); Addr reads it for tests and for
	// a Listen of ":0".
	listenMu  sync.Mutex
	listener  net.Listener
	lifecycle *lifecycle.Manager
	openaiH   *api.Handler
	load      loadStats
	ttft      ttftWindow // streamed answers' time to first token, for /loadz (ttftwindow.go)
	// metricsH serves /metrics on both listeners: the opod_* names and this
	// leader's vLLM-named aliases (vllmalias.go). Built once, on first use.
	metricsOnce sync.Once
	metricsH    http.Handler
	prefix      *prefixIndex // the blocks each worker's engine holds (prefixindex.go, feature "kv_block_events")
	nodeLoad    sync.Map     // node id → nodeLoadSample: the worker's engine load from its last heartbeat (build item 14)
	gangLoad    sync.Map     // coordinator shard id → nodeLoadSample: a gang's pressure, scraped from the process that holds its KV cache (loadstats.go)
	// slots: node id (or router.GangKey) → int, how many requests that
	// worker's engine (or gang's head) serves at once (ADR-091,
	// admission_slots.go). Absent = ungoverned.
	slots sync.Map
	// gangSlotsAsked: coordinator shard id → gangSlotsAnswer, what a gang's
	// coordinator said about its slots, asked once per address.
	gangSlotsAsked sync.Map
	// gateways is the leader's view of its front doors (T11.1, ADR-063): who
	// has pushed usage lately, and the row ids already recorded so a retry does
	// not bill twice.
	gateways *gatewayFront
	// front is set when THIS process is a gateway (OPOD_ROLE=gateway): the
	// mirror, the pusher and the spend poller it runs instead of owning a
	// registry (T11.1). nil in a leader.
	front *gatewayLoops
	// relayFollow is a door's subscription to its leader's prefix index
	// relay (prefixrelay.go, ADR-130); nil in a leader.
	relayFollow *relayFollower
	// usage holds every finished request's record until a receiver takes it
	// (usagepush.go, feature usage_push). On a gateway the records go to the
	// leader instead and this queue stays empty.
	usage   *usage.Queue
	gangEng sync.Map // coordinator shard id → gangCoordEngine: the driver is kept because tokens_per_s is a rate it holds between samples
	// pull holds the engine load pulled from each worker (loadpull.go,
	// ADR-109); loadRefreshMs is the policy's interval (0 = the default).
	pull          *loadPuller
	loadRefreshMs atomic.Int64
	// enginePriority is routing.engineScheduling "priority" (T33.3): each
	// admitted request carries its class as the engine's `priority`.
	enginePriority atomic.Bool
	// session is routing.session; turns counts each session's recent
	// requests (session.go, ADR-109).
	session sessionPolicy
	turns   sessionTurns
	// nodeEngine: node id → nodeEngineSample, what the worker says its ENGINE
	// PROCESS is doing (feature "engine_liveness"). A worker whose engine
	// crash-loops still heartbeats and still holds its card; this is where that
	// is recorded, so /loadz can say how much of the reported capacity is real.
	nodeEngine sync.Map
	// reconcileNodes marks nodes that registered again (a new incarnation of
	// a known id); their shard rows are checked against the worker's process
	// list on the next heartbeat (nodeservice.go).
	reconcileNodes sync.Map
	plan           planFileState
	authf          authFileState
	policy         policyFileState
	cacheSalt      cacheSaltState // routing.cacheIsolation and the salt key (cachesalt.go)
	admission      admissionState // the slot gate: dispatch while slots are free, hold the rest by class (ADR-091)

	// movePoll / moveSettle shorten a model move's waits (modelmove.go); zero
	// = the orchestrator's defaults. Only tests set them.
	movePoll, moveSettle time.Duration

	// engineSilentTold: nodes whose engine silence has been journalled
	// (node.engine_silent), so it is said once (nodeservice.go).
	engineSilentTold sync.Map
	// servedBefore: node id → map[model]bool, the models a worker last
	// reported loaded. A worker whose engine is down reports nothing loaded,
	// which drops its placements; this is how the 503 still says "its engine
	// is restarting" rather than "no workers are awake" (capacity.go).
	servedBefore sync.Map

	// bus fans out dashboard refresh events. /admin/v1/events streams
	// to subscribed dashboards; producers (addModel, deleteModel, etc.)
	// publish topic strings on state change.
	bus *events.Bus

	// Version is stamped into traces and the access log. Set by callers
	// before Start; defaults to "dev" if unset.
	Version string

	tracerShutdown func(context.Context) error

	// The stop (stopping.go): stop says it has begun; serving is the context
	// of the loops requests depend on, which end after the last request.
	stop       *stopper
	serving    context.Context
	endServing context.CancelFunc
	loops      sync.WaitGroup
}

func NewServer(cfg *config.Config, st store.Store, eng engines.Engine, cat []models.Entry, log *slog.Logger, orch *scheduler.Orchestrator) *Server {
	routed := router.New(eng, st)
	routed.SetLogger(log) // the leader's level and JSON format, not slog.Default()'s

	// Wire catalog-driven fallback chains: when a request to model X fails,
	// retry against X's catalog fallback list in order. The resolver
	// returns the typed chains (generic + per-error-class) so the router
	// can pick the right list after classifying the primary's failure.
	// Closure captures the catalog slice — fresh lookups happen per call
	// so a catalog reload would be observed (catalog hot-reload isn't
	// shipped yet but this leaves room).
	routed.SetFallbackResolver(func(modelID string) router.FallbackChains {
		entry := models.FindByID(cat, modelID)
		if entry == nil {
			return router.FallbackChains{}
		}
		return router.FallbackChains{
			Generic:       entry.Fallback,
			ContextLength: entry.FallbackOnContextLength,
			ContentPolicy: entry.FallbackOnContentPolicy,
		}
	})
	// Latency-aware fallback (Bet #1): opt-in via router.latency_fallback_p95_seconds.
	// Zero (default) leaves behavior unchanged.
	if cfg.Router.LatencyFallbackP95Seconds > 0 {
		routed.SetLatencyConfig(router.LatencyConfig{
			P95Threshold: time.Duration(cfg.Router.LatencyFallbackP95Seconds) * time.Second,
		})
	}
	// Placement cooldown ("penalty box"): a worker that errors N times
	// in a row gets parked for the cooldown duration so pick() skips it.
	// Both knobs must be > 0 to enable.
	if cfg.Router.PlacementAllowedFails > 0 && cfg.Router.PlacementCooldownSeconds > 0 {
		routed.SetPlacementCooldown(
			cfg.Router.PlacementAllowedFails,
			time.Duration(cfg.Router.PlacementCooldownSeconds)*time.Second,
		)
	}
	// Sticky sessions: pin (user_id, model) to its last worker for the
	// TTL so multi-turn chats reuse KV cache. Disabled when ttl == 0.
	if cfg.Router.StickySessionTTLSeconds > 0 {
		routed.SetStickyTTL(time.Duration(cfg.Router.StickySessionTTLSeconds) * time.Second)
	}
	// Heartbeat reaper: never dispatch to a worker that stopped
	// heartbeating (dead pod, partitioned node). Default 30s (workers
	// heartbeat every 5s); heartbeat_max_age_seconds: 0 disables.
	if cfg.Router.HeartbeatMaxAgeSeconds > 0 {
		routed.SetHeartbeatMaxAge(time.Duration(cfg.Router.HeartbeatMaxAgeSeconds) * time.Second)
	}

	openaiH := &api.Handler{
		Engine:  routed,
		Store:   st,
		Catalog: cat,
		Default: cfg.Router.DefaultModel,
	}
	// The router routes by catalog id; hand it the local engine's catalog→native
	// resolver so a request picked to run on THIS leader's engine still gets a
	// name the engine understands. Remote workers resolve on their own side.
	routed.SetLocalResolver(func(catalogID string) string {
		native, err := openaiH.ResolveModel(catalogID)
		if err != nil {
			return catalogID
		}
		return native
	})
	// The request-path policy is one value the handler serves under (P13-8):
	// catalog (label bounding) and the response cache.
	openaiH.SetPolicy(&api.Policy{Catalog: cat, Cache: buildResponseCache(cfg.Observability.ResponseCache, st, log)})
	s := &Server{
		pull:       newLoadPuller(),
		cfg:        cfg,
		store:      st,
		engine:     eng,
		cat:        cat,
		catSources: catalogSourcesOf(cat),
		log:        log,
		router:     routed,
		orch:       orch,
		openaiH:    openaiH,
		gateways:   newGatewayFront(),
		bus:        events.New(),
	}
	// Every streamed answer's time to first token feeds /loadz (T16.3).
	openaiH.OnTTFT = s.observeTTFT
	// A door's records belong to the leader, not to the door (ADR-063).
	s.usage = usage.NewQueue(bootUnix, usageQueueBytes(cfg.Env.UsageQueueMB, log))
	if s.isGateway() {
		openaiH.Usage = s.recordUsageForGateway
	} else {
		openaiH.Usage = s.usage.Add
	}
	// The picker reads the workers' own engine samples (R9.4, load.go); the
	// policy snapshot switches the weights on.
	routed.SetLoadSource(s.loadSignal)
	// The picker never sends a request to a worker whose slots are all in
	// flight while another has one free (ADR-091): the gate admits against
	// the pool's total, the picker lands each admitted request on a free slot.
	routed.SetSlotSource(s.routerSlots)
	// A worker slower than its siblings (router/slow.go) is recorded on the
	// event stream; the policy's routing.slowFactor switches the judgment on.
	routed.SetSlowHook(s.recordSlow)
	// The blocks each worker's engine holds (prefixindex.go): wired always,
	// scored only when the policy gives the weight.
	s.prefix = newPrefixIndex()
	// A worker's own last word on its engine (T11.2): a pod being terminated
	// heartbeats through its grace period with its last good report, and a
	// request routed into that dead engine is a 502 the caller cannot act on.
	routed.SetEngineDown(s.engineGoneWhy)
	// GET /v1/models lists what can be answered for now, by the leader's
	// liveness bound — plus the plan's model while the plan parks it by design.
	openaiH.HeartbeatMaxAge = s.heartbeatMaxAge()
	openaiH.WakesByDesign = func() []string {
		if _, model := s.plan.get(); model != "" && s.plan.sleepsByDesign() {
			return []string{model}
		}
		return nil
	}
	// A request the gate let through that found no worker left by the time
	// the router picked asks the gate again, rather than reporting the
	// leader's own absent engine (PLAN T8.21).
	openaiH.Unavailable = s.unavailable
	s.rebuild = newRegistryRebuild(st, time.Now())
	s.stop = newStopper(cfg.Surfaces.Managed)
	s.serving, s.endServing = context.WithCancel(context.Background())
	return s
}

// buildResponseCache instantiates the configured driver (memory or
// sqlite). Returns nil when disabled — the api package short-circuits
// the cache path on nil.
func buildResponseCache(cfg config.ResponseCacheConfig, st store.Store, log *slog.Logger) cache.Cache {
	if !cfg.Enabled {
		return nil
	}
	ttl := time.Duration(cfg.DefaultTTLSeconds) * time.Second
	switch cfg.Driver {
	case "", "memory":
		return cache.NewMemory(cfg.MaxEntries, ttl)
	case "sqlite":
		return cache.NewSQLite(st.Cache(), ttl)
	default:
		log.Warn("unknown response_cache driver — disabling cache", "driver", cfg.Driver)
		return nil
	}
}

// liftStaleDrains sets every placement left `draining` back to `ready`. A
// placement drain belongs to the leader process that started it — whatever
// was driving it (an eviction, a move) died with that process — and since the
// mark now outlives heartbeats, one left in a file-backed store would keep a
// serving worker out of rotation with nothing alive to end it. The model was
// never unloaded, so it is simply serving again.
func (s *Server) liftStaleDrains(ctx context.Context) {
	n, err := s.store.Placements().ResetStatus(ctx, store.PlacementDraining, "ready")
	if err != nil {
		s.log.Warn("placements left draining by a previous leader process were not lifted", "err", err)
		return
	}
	if n > 0 {
		s.log.Info("lifted placement drains left by a previous leader process", "placements", n)
	}
}

func (s *Server) Start(ctx context.Context) error {
	s.liftStaleDrains(ctx)
	s.StartPlanWatcher(ctx)
	// Heal within the plan (§13 item 3): form a gang the plan declares that
	// has no parts at all. Nothing to heal within without a plan file, and
	// gangSpecs is then empty, so this is a no-op for standalone `opod up`.
	s.StartGangHealer(ctx)
	// A gang whose head is launched ungated (SGLang, vLLM over Ray or expert)
	// reads its coordinator "starting" until the head's API answers.
	s.StartGangReadiness(ctx)
	// Both roles route, so both pull their workers' load (ADR-109).
	s.StartLoadPuller(s.serving)
	s.StartAuthWatcher(ctx)
	s.StartPolicyWatcher(ctx)
	s.StartTrimmer(ctx)
	s.startUsagePush()
	if s.Version == "" {
		s.Version = "dev"
	}
	// Init OTLP tracing (no-op if endpoint not configured).
	shutdown, err := initTracing(ctx, s.cfg.Observability.OTLPEndpoint, s.cfg.Env.OTLPHeaders, s.cfg.Env.TraceSampleRatio, s.Version, s.log)
	if err != nil {
		return fmt.Errorf("init tracing: %w", err)
	}
	s.tracerShutdown = shutdown

	// Wrap chi router with otelhttp so each inbound request gets a span.
	// Even when tracing is disabled (NoopTracerProvider), the wrapper still
	// participates in W3C traceparent propagation — cheap.
	handler := s.stop.wrap(otelhttp.NewHandler(s.routes(), "http.request",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	))

	s.http = &http.Server{
		Addr:              s.cfg.Listen,
		Handler:           handler,
		ReadHeaderTimeout: 30 * time.Second,
	}
	// HTTP/2 beside HTTP/1.1 on the one listener — h2 by ALPN under TLS, h2c in
	// the clear — because gRPC (T19.5) needs it and every other client is unchanged.
	s.http.Protocols = new(http.Protocols)
	s.http.Protocols.SetHTTP1(true)
	s.http.Protocols.SetHTTP2(true)
	s.http.Protocols.SetUnencryptedHTTP2(true)
	// Bind first so a test (or an operator on :0) can read the address, then
	// serve plain or TLS on the one listener: with OPOD_TLS_CERT/KEY the
	// gateway, /admin/v1, /readyz and the join path are all https.
	ln, err := net.Listen("tcp", s.cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.Listen, err)
	}
	s.listenMu.Lock()
	s.listener = ln
	s.listenMu.Unlock()
	scheme := "http"
	if s.cfg.TLSCert != "" && s.cfg.TLSKey != "" {
		scheme = "https"
	}
	// Node mTLS (R9.6): the handshake ASKS for a client certificate and verifies
	// it if one is offered, and the requirement lives on the two node routes
	// instead. One listener serves the gateway as well as the join surface, so
	// demanding a certificate here would refuse every prompt in the fleet in
	// order to secure a join. The CA comes from the watched auth snapshot and is
	// read per handshake through GetConfigForClient, so rotating it does not
	// restart a leader that is serving.
	if scheme == "https" {
		// The keypair is loaded HERE rather than left to ServeTLS, because
		// GetConfigForClient replaces the whole config for a handshake: a
		// returned config that carries only the client-CA pool would have no
		// server certificate to present, and every connection would fail. So
		// the base config owns the certificate and each handshake gets a clone
		// of it with the pool of the moment.
		crt, err := tls.LoadX509KeyPair(s.cfg.TLSCert, s.cfg.TLSKey)
		if err != nil {
			return fmt.Errorf("tls certificate: %w", err)
		}
		// h2 is offered explicitly: a handshake served by GetConfigForClient
		// returns a clone of this config, and a clone without it would answer
		// every gRPC client (T19.5) with HTTP/1.1.
		base := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{crt}, NextProtos: []string{"h2", "http/1.1"}}
		base.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			pol := s.nodeMTLS()
			recordHandshakeMTLSGen(hello.Context(), pol.gen)
			if pol.ClientCAs() == nil {
				return nil, nil // no CA in the snapshot: no client certificate is asked for
			}
			c := base.Clone()
			c.GetConfigForClient = nil // the clone must not recurse
			c.ClientCAs = pol.ClientCAs()
			c.ClientAuth = tls.VerifyClientCertIfGiven
			return c, nil
		}
		s.http.TLSConfig = base
		s.http.ConnContext = withHandshakeMTLSGen
	}
	s.log.Info("listening", "addr", ln.Addr().String(), "scheme", scheme)
	plain, err := s.servePlain(handler)
	if err != nil {
		_ = ln.Close()
		return err
	}
	if plain != nil {
		defer func() { _ = plain.Close() }() // already drained on a stop; closed here when the main listener fails
	}
	stopProbe := s.serveProbes(ctx)
	defer stopProbe()
	if s.OnListen != nil {
		s.OnListen(ln.Addr().String())
	}
	errCh := make(chan error, 1)
	go func() {
		if scheme == "https" {
			errCh <- s.http.ServeTLS(ln, "", "") // the certificate is in TLSConfig, loaded above
			return
		}
		errCh <- s.http.Serve(ln)
	}()
	select {
	case <-ctx.Done():
		return s.shutdown(plain)
	case err := <-errCh:
		if err != nil && err != http.ErrServerClosed {
			return fmt.Errorf("listen: %w", err)
		}
		return nil
	}
}

// shutdown is the stop (stopping.go). plain is nil without a plain listener.
func (s *Server) shutdown(plain *http.Server) error {
	srvs := []*http.Server{s.http}
	if plain != nil {
		srvs = append(srvs, plain)
	}
	s.log.Info("stopping", "accept_for", s.stop.accept, "requests_until", stopRequests)
	httpErr := s.stop.stop(stopRequests, srvs...)
	s.stopLoops()
	if s.tracerShutdown != nil {
		// Best-effort: flush any pending spans. Don't mask the http shutdown
		// error if both fail.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.tracerShutdown(ctx); err != nil {
			s.log.Warn("tracer shutdown", "err", err)
		}
	}
	return httpErr
}

// isGateway reports whether this process is a front door rather than the
// brain. A door serves /v1 and the probe listener, mirrors the leader's
// registry, pushes its usage there and enforces from the snapshot it polls.
func (s *Server) isGateway() bool { return s.cfg.Env.Role == "gateway" }

func (s *Server) routes() http.Handler {
	r := chi.NewRouter()
	// Recoverer first: a panic anywhere downstream is caught, and the
	// accessLog middleware can still record the 500.
	r.Use(middleware.Recoverer)
	r.Use(middleware.RequestID)
	// Stash the kernel-reported peer address BEFORE forwardedClientIP
	// rewrites RemoteAddr from forwarding headers — bootstrapAdminKey must
	// check loopback against the real TCP peer, not a spoofable header.
	r.Use(stashRemoteAddr)
	r.Use(forwardedClientIP)
	r.Use(s.accessLog)

	// Public
	r.Get("/healthz", s.healthz)
	r.Get("/readyz", s.readyz)
	r.Get("/loadz", s.loadz)
	r.Handle("/metrics", s.metrics())

	// No dashboard in core (ADR-022): "/" is a 404. A console is a manager's surface, not core's.

	// /gatewayz is the front-door surface, and it says something different in
	// each role — because the two processes know different things:
	//
	//   on a DOOR    how far behind it is and how big its backlog is (/loadz is
	//                adminapi.Load's typed shape and has no field for either);
	//   on a LEADER  the doors it has heard from and the TOTAL they are
	//                carrying, which is the number a scaler for the doors must
	//                read: a single door sees only its share, and keep-alive
	//                makes that share uneven.
	//
	// Unauthenticated like the other probes, and it carries no key, no model
	// and no customer data — ages, counters and the doors' own names.
	r.Get("/gatewayz", s.gatewayz)

	// OpenAI-compatible + Anthropic-compatible (auth + quota)
	r.Route("/v1", func(r chi.Router) {
		// A stale auth snapshot (ADR-085) is refused before anything counts
		// the request: a refusal by policy is not demand (authstale.go).
		r.Use(s.staleAuthGate)
		// Load accounting next so /loadz sees every inference request,
		// including ones a later middleware rejects.
		r.Use(s.trackLoad)
		// Cap request bodies first so nothing downstream (the dispatch
		// handlers) buffers an unbounded body.
		r.Use(s.limitRequestBody)
		r.Use(auth.MiddlewareFn(s.store.APIKeys(), s.requireKeys))
		// A node key joins workers and nothing else: every GPU host holds one,
		// so it must not spend the fleet's tokens (T10.49).
		r.Use(auth.RequireScopeAny("user", "admin"))
		// No per-key limit runs here: limits, quotas and model access are the
		// owner's gateway's job in front of the endpoint (ADR-111, ADR-112).
		//
		// Stamp a request id on every response so client SDKs and the usage
		// row share one correlation token.
		r.Use(api.ResponseHeadersMiddleware())
		r.Get("/models", s.openaiH.ListModels)
		r.Post("/chat/completions", s.dispatchOpenAIChat)
		r.Post("/embeddings", s.openaiH.Embeddings)
		r.Post("/rerank", s.openaiH.Rerank)
		r.Post("/messages", s.dispatchAnthropicMessages)
		r.Post("/messages/count_tokens", s.dispatchAnthropicCount)
		// OpenAI chat + embeddings, rerank and Anthropic Messages are the whole
		// protocol surface. ADR-022 step 4 (2026-09-07) removed Anthropic
		// Messages, audio and rerank; ADR-084 (2026-10-06) brought rerank back
		// and ADR-092 §1 (2026-10-16) Messages, translated to the chat path
		// (anthropic.go). A new surface arrives by an amendment like those,
		// never by a quiet re-add.
	})

	// Vertex AI's gRPC PredictionService (T19.5) on this same port: each call is
	// re-framed into a POST /v1/chat/completions served by THIS router, so the
	// /v1 chain — keys, limits, the stale-auth gate, /loadz, usage — applies.
	// Leader only: a gateway's /v1 is a copy, and the service is the leader's.
	if !s.isGateway() {
		r.Handle("/"+vertexGRPCService+"/*", newVertexGRPC(r))
	}

	// A Vertex AI custom container (T19.4): its predict and health routes, keyless
	// because Vertex's IAM has already authenticated the caller. Still counted for
	// /loadz and body-capped like /v1.
	if s.cfg.Env.Vertex && !s.isGateway() {
		predict, health := s.vertexRoutes()
		r.Group(func(r chi.Router) {
			r.Use(s.trackLoad)
			r.Use(s.limitRequestBody)
			r.Use(api.ResponseHeadersMiddleware())
			r.Post(predict, s.vertexPredict)
			r.Get(health, s.readyz)
		})
	}

	// A GATEWAY serves /v1 and nothing else (T11.1, ADR-063). The admin surface
	// is the BRAIN's: the worker registry, the join tokens, the shard calls and
	// the plan revision belong to exactly one process, and a door that exposed
	// them would be a second place a worker could join or a gang be torn down.
	// A door still serves the probe listener (/healthz, /readyz, /loadz) so
	// Kubernetes can tell whether it is taking traffic.
	if s.isGateway() {
		return r
	}

	// Admin (admin-only)
	r.Route("/admin/v1", func(r chi.Router) {
		// Cap bodies first — every admin handler json.Decodes r.Body, and a
		// node-scope token (reachable via /nodes/register + /heartbeat) could
		// otherwise stream an unbounded body. Mirrors the /v1 group.
		r.Use(s.limitRequestBody)
		// The admin surface ALWAYS needs a key (the seeded manager token, the
		// local admin key, or a node token): requireKeys only gates the
		// gateway. Before P12-3 the keyless dev shortcut left /admin/v1 open
		// on every managed leader whose endpoint had keys optional.
		// The join path's certificate gate (R9.6), BEFORE the key middleware:
		// a verified worker certificate is the credential, and in `require` a
		// join without one is refused whatever token it carries. Dormant while
		// the auth snapshot says off, which is the default.
		r.Use(s.nodeCertGate)
		r.Use(s.nodeSignatureGate)
		r.Use(auth.MiddlewareFn(s.store.APIKeys(), func() bool { return true }))
		r.Use(s.auditMiddleware)

		// Node lifecycle endpoints accept either admin or node scope so
		// agents can register and heartbeat with a scope=node token.
		r.Group(func(r chi.Router) {
			r.Use(auth.RequireScopeAny("admin", "node"))
			r.Post("/nodes/register", s.registerNode)
			r.Post("/nodes/heartbeat", s.heartbeatNode)
			r.Post("/nodes/kv-blocks", s.kvBlocksNode) // ADR-130, feature kv_block_stream
		})

		// Everything else is admin only.
		r.Group(func(r chi.Router) {
			r.Use(auth.RequireScope("admin"))

			// Nodes
			r.Get("/nodes", s.listNodes)
			r.Post("/nodes/{id}/drain", s.drainNode)
			r.Post("/nodes/{id}/undrain", s.undrainNode)
			// Gateway replicas, leader side (T11.1, ADR-063): usage is pushed
			// here, spend is polled back. Both admin-keyed like the rest of
			// /admin/v1.
			r.Post("/usage/push", s.pushUsage)
			r.Get("/spend", s.spend)
			// Who the leader has heard from: a manager can show a gateway
			// that stopped pushing, which no other surface would show.
			r.Get("/gateways", s.listGateways)
			// The block index, relayed to the doors (ADR-130, feature
			// prefix_index_relay): one long-lived stream per door.
			r.Get("/prefix-blocks", s.prefixRelay)
			r.Post("/nodes/{id}/sleep", s.sleepWorker)   // sleep tier (build item 13)
			r.Post("/nodes/{id}/resume", s.resumeWorker) // wake it
			r.Delete("/nodes/{id}", s.deleteNode)

			// Models
			r.Get("/models", s.listInstalledModels)
			r.Get("/catalog", s.listCatalog)
			r.Post("/models", s.addModel)
			r.Delete("/models/{id}", s.deleteModel)
			r.Post("/models/{id}/unload", s.unloadModel)
			r.Post("/models/{id}/move", s.moveModel)
			r.Post("/models/{id}/load", s.loadModel)

			// Adapters (R15.15): LoRA variants of THIS leader's model, added
			// and removed at runtime. No pod rolls — the engine's LoRA slots
			// take them on the workers that already hold the base.
			r.Post("/adapters", s.adaptersLoad)
			r.Delete("/adapters/{name}", s.adaptersUnload)

			// Memory: live engine residency + the desired-placement set.
			r.Get("/memory", s.memoryStatus)

			// Tokens
			r.Get("/tokens", s.listTokens)
			r.Post("/tokens", s.createToken)
			r.Patch("/tokens/{id}", s.editToken)
			r.Delete("/tokens/{id}", s.revokeToken)

			// Observability
			r.Get("/events/stream", s.eventLogStream)

			// Shards
			r.Get("/shards", s.listShards)
			r.Get("/shards/processes", s.listShardProcesses)
			r.Post("/shards/create", s.createShards)
			r.Delete("/shards/{model_id}", s.deleteShards)
			r.Delete("/shards/{model_id}/{gang_id}", s.deleteGang)

			// Config (read-only sanitized view)
			// stable manager surface (contract.go): discovery of what this leader speaks
			r.Get("/version", s.adminVersion)
			r.Get("/capabilities", s.adminCapabilities)

			r.Get("/config", s.getConfig)

			// Routing chain — the ordered list of model ids walked for
			// model="auto" / fallback. GET returns the stored chain (or the
			// computed default); PUT replaces it; DELETE resets to default.

			// Compact status used by the dashboard top-bar chips. Same
			// data the `opod status` CLI surfaces, returned as one JSON
			// blob so the UI can poll a single endpoint.
			r.Get("/status", s.statusSummary)

			// Server-Sent Events stream. Dashboards subscribe once and
			// re-fetch the relevant view on every event. Replaces the
			// per-tab 5 s polling with push-on-change.
			r.Get("/events", s.eventsStream)

			// Onboarding-and-sharing (M3-T23 / M3-T24 / M3-T26)
			r.Post("/healthcheck", s.healthcheck)

			// Observability callbacks — list configured sinks +
			// fire a synthetic test event.

			// Response cache stats + flush.
			r.Get("/cache/stats", s.cacheStats)
			r.Delete("/cache", s.cacheFlush)
		})
	})

	return r
}

// realRemoteAddrKey carries the pre-rewrite RemoteAddr on the request
// context. Unexported struct type — no collision with other packages.
type realRemoteAddrKey struct{}

// stashRemoteAddr records the kernel-reported peer address before
// forwardedClientIP rewrites RemoteAddr from True-Client-IP /
// X-Real-IP / X-Forwarded-For. Loopback-gated handlers must trust only
// this value.
func stashRemoteAddr(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := context.WithValue(r.Context(), realRemoteAddrKey{}, r.RemoteAddr)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// realRemoteAddr returns the TCP peer address stashed by
// stashRemoteAddr, falling back to r.RemoteAddr when the middleware
// didn't run (e.g. handlers exercised directly in tests).
func realRemoteAddr(r *http.Request) string {
	if v, ok := r.Context().Value(realRemoteAddrKey{}).(string); ok && v != "" {
		return v
	}
	return r.RemoteAddr
}

// forwardedClientIP rewrites r.RemoteAddr to the client address a proxy
// reports, so an access log behind an Ingress names the caller instead of
// the proxy pod. It replaces chi's middleware.RealIP, which v5.3 deprecated
// under three advisories for doing exactly this: the headers are attacker
// controlled, so anything that TRUSTS the value is spoofable.
//
// Nothing here trusts it. The rewritten address is a LABEL — the access log
// line and the request's span — and never a credential: the loopback gate on
// the bootstrap admin key and the audit actor both read realRemoteAddr(r),
// the TCP peer stashed one middleware earlier, and that is the invariant to
// keep when either side of this file changes.
//
// Honoring the header only when the peer is a trusted proxy is the stronger
// answer and needs a configured CIDR list, which is an addition to core's
// environment contract and therefore not made here.
func forwardedClientIP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ip := clientIPFromHeaders(r); ip != "" {
			r.RemoteAddr = ip
		}
		next.ServeHTTP(w, r)
	})
}

// clientIPFromHeaders reads the first plausible address out of the three
// headers a proxy may set, most specific first, and returns "" when none
// holds one — an unparsable header leaves RemoteAddr as the kernel saw it
// rather than replacing a real address with a bad string.
func clientIPFromHeaders(r *http.Request) string {
	if v := r.Header.Get("True-Client-IP"); v != "" {
		if ip := parseClientIP(v); ip != "" {
			return ip
		}
	}
	if v := r.Header.Get("X-Real-IP"); v != "" {
		if ip := parseClientIP(v); ip != "" {
			return ip
		}
	}
	// Leftmost entry of X-Forwarded-For: the client as the first proxy saw it.
	if v := r.Header.Get("X-Forwarded-For"); v != "" {
		if i := strings.Index(v, ","); i >= 0 {
			v = v[:i]
		}
		if ip := parseClientIP(v); ip != "" {
			return ip
		}
	}
	return ""
}

// parseClientIP accepts a bare address or host:port and answers the address,
// or "" when it is not one.
func parseClientIP(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if net.ParseIP(v) != nil {
		return v
	}
	if host, _, err := net.SplitHostPort(v); err == nil && net.ParseIP(host) != nil {
		return host
	}
	return ""
}

// Request-body caps on /v1, per route (PLAN T15.3, decided 2026-09-28):
// chat and Anthropic Messages carry inline base64 images, so they get the
// generous cap;
// embeddings and rerank carry batches of text and get a quarter of it
// (rerank's documents are the same kind of batch, ADR-084); anything else
// on the surface takes a body no larger than a megabyte. A body over its cap
// answers 413 with an OpenAI-shaped error (api.BodyReadError) and the handler
// is never reached. `max_body_bytes` / OPOD_MAX_BODY_BYTES overrides the CHAT
// cap only, as it always did; the other two are fixed.
const (
	defaultMaxBodyBytes    int64 = 32 << 20 // chat: vision requests inline base64 images
	embeddingsMaxBodyBytes int64 = 8 << 20
	otherMaxBodyBytes      int64 = 1 << 20
)

// limitRequestBody wraps every /v1 request body in http.MaxBytesReader with
// the route's cap, so downstream reads fail fast at the cap instead of
// buffering whatever a client streams at us.
func (s *Server) limitRequestBody(next http.Handler) http.Handler {
	chat := s.cfg.MaxBodyBytes
	if chat <= 0 {
		chat = defaultMaxBodyBytes
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, bodyCapFor(r.URL.Path, chat))
		next.ServeHTTP(w, r)
	})
}

// bodyCapFor is a /v1 route's body cap, given the chat cap in force. The
// leader and the cell door (doorrole.go) answer one way for one route.
func bodyCapFor(path string, chat int64) int64 {
	switch {
	// Anthropic Messages carries the same payload as chat — images inline as
	// base64 included — so it takes the same cap; so does its token count,
	// which is sent the same body.
	case strings.HasSuffix(path, "/chat/completions"),
		strings.HasSuffix(path, "/messages"),
		strings.HasSuffix(path, "/messages/count_tokens"):
		return chat
	case strings.HasSuffix(path, "/embeddings"), strings.HasSuffix(path, "/rerank"):
		return embeddingsMaxBodyBytes
	}
	return otherMaxBodyBytes
}

// Addr is the address the server is bound to ("" before Start).
func (s *Server) Addr() string {
	s.listenMu.Lock()
	defer s.listenMu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// TLS reports whether the listener speaks TLS.
func (s *Server) TLS() bool { return s.cfg.TLSCert != "" && s.cfg.TLSKey != "" }

// servePlain runs the plain listener when OPOD_PLAIN_LISTEN names an address:
// the main listener's own handler — gateway, /admin/v1, the join path, the
// probes — always over plain HTTP, whatever TLS the main listener speaks.
//
// The handler is the one Start built, not a second router, so the two ports
// can never disagree about what a request may do: authentication, admission
// and usage are the same code either way, and only the transport differs. A
// node route that requires a client certificate refuses here, because a plain
// connection carries none.
//
// Unlike the probe port, an address that cannot be bound fails Start: whoever
// set it is sending requests there (a gateway in front of several leaders), and
// a leader that came up Ready without it would answer its health checks on one
// port and refuse every routed request on the other. Returns the
// server, which stops with the main one; nil when there is none.
func (s *Server) servePlain(handler http.Handler) (*http.Server, error) {
	addr := s.cfg.PlainListen
	if addr == "" {
		return nil, nil
	}
	srv := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 30 * time.Second}
	// HTTP/1.1 and h2c, as on the main listener, so a gRPC client (T19.5)
	// behaves the same on either port.
	srv.Protocols = new(http.Protocols)
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("plain listener %s: %w", addr, err)
	}
	s.log.Info("plain listener: the full API in clear text — reachable only where the network decides who may connect",
		"addr", ln.Addr().String(), "scheme", "http")
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			s.log.Error("plain listener stopped", "err", err)
		}
	}()
	return srv, nil
}

// probeRoutes is the probe listener's whole router, built from scratch (see
// serveProbes).
func (s *Server) probeRoutes() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)
	r.Get("/healthz", s.healthz)
	r.Get("/readyz", s.readyz)
	r.Get("/loadz", s.loadz)
	r.Handle("/metrics", s.metrics())
	return r
}

// serveProbes runs the second listener: /healthz, /readyz, /loadz and /metrics,
// always plain HTTP, when OPOD_PROBE_LISTEN names an address.
//
// Nothing authenticated is routed here and nothing here can reach the gateway
// or /admin/v1 — the router is built from scratch rather than reusing the main
// one, so a route added upstream cannot appear on this port by accident.
// Returns a stop function; a listener that cannot bind is logged and skipped,
// because a probe port is not a reason to refuse to serve.
func (s *Server) serveProbes(ctx context.Context) func() {
	addr := s.cfg.ProbeListen
	if addr == "" {
		return func() {}
	}
	srv := &http.Server{Addr: addr, Handler: s.probeRoutes(), ReadHeaderTimeout: 30 * time.Second}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		s.log.Error("probe listener not started", "addr", addr, "err", err)
		return func() {}
	}
	s.log.Info("probe listener", "addr", ln.Addr().String(), "scheme", "http", "routes", "/healthz /readyz /loadz /metrics")
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			s.log.Error("probe listener stopped", "err", err)
		}
	}()
	return func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}
}
