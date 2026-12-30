# Opod Architecture

> Scope note (ADR-022, 2026-09-06): core is the CLI-only inference runtime. The dashboard, invites, vendor egress, routing chains, callbacks, budgets, usage/audit query APIs moved to the control plane, and guardrails left opod altogether (2026-10-28: prompt checks are the job of the gateway in front of the leader); this document describes what remains. The stable manager surface is listed at the end.

Deep-dive design for contributors and maintainers. For user-facing docs, see [README.md](README.md). For what shipped when, see [CHANGELOG.md](CHANGELOG.md); for what this project deliberately will not do, see the README's [Deliberately out of scope](README.md#deliberately-out-of-scope).

> **Doc-vs-code currency:** this document covers the shipped feature set — cross-node routing, sharding auto-orchestration, the CLI and `/admin/v1` as the only interfaces, HMAC mutual auth, GGUF distribution, OTLP traces, 15 connect clients, interactive picker, shell completion, `--json` on every read command, first-run wizard, real progress bar, colored output, engine health watchdog, typed `engine_unreachable` errors. The code on `main` is the source of truth — if you find a mismatch please file an issue or PR.

---

## Table of contents

- [Goals and non-goals](#goals-and-non-goals)
- [Big picture](#big-picture)
- [Process model](#process-model)
- [Cross-node routing](#cross-node-routing-the-v03-core)
- [Control plane internals](#control-plane-internals)
- [Agent internals](#agent-internals)
- [Mesh networking](#mesh-networking)
- [Storage](#storage)
- [Protocol adapters](#protocol-adapters)
- [Router](#router)
- [Scheduler](#scheduler)
- [Engine drivers](#engine-drivers)
- [Model registry and puller](#model-registry-and-puller)
- [Authentication and authorization](#authentication-and-authorization)
- [Observability](#observability)
- [Security model](#security-model)
- [Why each technology was chosen](#why-each-technology-was-chosen)
- [Concurrency model](#concurrency-model)
- [Project layout](#project-layout)
- [Coding conventions](#coding-conventions)
- [Build from source](#build-from-source)
- [Getting started as a contributor](#getting-started-as-a-contributor)
- [How to extend Opod](#how-to-extend-opod)
- [Stable admin surface (v1)](#stable-admin-surface-v1)
- [Managed mode](#managed-mode)

---

## Goals and non-goals

### Goals

1. Run on a single laptop *and* a multi-node cluster with the same binary.
2. One-command install. Zero config to first response.
3. Drop-in compatibility with the OpenAI API (chat, embeddings, models) and `/v1/rerank`. Anthropic Messages and a Vertex AI container are translated onto the same chat path (ADR-022, ADR-084, ADR-092).
4. NVIDIA, AMD, Intel, Tenstorrent, Apple Silicon and CPU workers in one fleet, transparently.
5. Strong defaults; expert overrides via YAML.
6. Maintainable by junior engineers — small surface, no magic.

### Non-goals

1. Training or fine-tuning.
2. Beating frontier models, or proxying to them: core has no vendor egress (ADR-022).
3. Replacing Kubernetes for general workloads.
4. Windows-native workers.

---

## Big picture

```
   CLIENTS  (Cursor · Claude Code · Aider · SDKs · curl)
                       │
                       ▼  one endpoint, one key
   ┌──────────────────────────────────────────────────┐
   │  GATEWAY (leader)                                │
   │  OpenAI-compatible · auth · request classes      │
   └────────────────────┬─────────────────────────────┘
                        │
   ┌────────────────────▼─────────────────────────────┐
   │  ROUTER  (internal/router)                       │
   │  model → placements → least-loaded node          │
   │  caches remote engine handles per node           │
   └────┬───────────────────────┬─────────────────────┘
        │ local                 │ remote (via worker HTTP)
        ▼                       ▼
   ┌─────────────┐   ┌─────────────────────┐   ┌──────────────────┐
   │ leader's    │   │ Worker A (Mac Mini) │   │ Worker B (NVIDIA)│
   │ local       │   │  agent.Server       │   │  agent.Server    │
   │ engine      │   │  → local Ollama     │   │  → local vLLM    │
   │ (Ollama)    │   │  (token-auth'd)     │   │  (token-auth'd)  │
   └─────────────┘   └─────────────────────┘   └──────────────────┘
                              ▲                         ▲
                              │  heartbeat every 5s     │
                              │  carries loaded_models  │
   ┌──────────────────────────┴─────────────────────────┴──────────┐
   │  CONTROL PLANE                                                │
   │  node registry · model placements · usage · audit · /admin/v1 │
   └───────────────────────────────────────────────────────────────┘
                              ▲
                              │ mesh: LAN today
                              │ (tsnet planned — not implemented)
```

Two distinct planes:

- **North-south** — clients → gateway → router → engine (local or remote). Data plane. Latency-sensitive. Per-request work; KV caches live in the chosen engine.
- **East-west** — control plane ↔ agents. Cluster management. Lower volume. Direct HTTP: agents POST register/heartbeat to the leader's admin API, and the leader calls each worker's HTTP server directly. There is no message broker.

A store outage does **not** kill in-flight requests: their connections to the workers are already open. A new request reads the placements table, so while the store does not answer the router falls back to the leader's own engine (`fallback-to-local`, outcome `store-error`).

---

## Process model

One binary, seven modes determined by subcommand (and by `--role` on `opod up`):

| Mode | What runs in-process |
|---|---|
| `opod up` | **Leader**: HTTP gateway · Router · Control plane (`/admin/v1`) · embedded SQLite · local engine adapter. No UI: `/` answers 404 (ADR-022) |
| `opod up --role gateway --leader <url>` | **Gateway (front door)**: the same HTTP gateway and Router, and nothing else. No `/admin/v1`, no join surface, no engine of its own: the worker registry, the join tokens, the gang calls and the plan revision belong to exactly ONE process. Its worker list (nodes with their token and registered capabilities — engine, role, revision, KV tier, which the router reads to send `cache_salt` and to pick by role; placements; gang parts) is mirrored from the leader every 10 s and a stale list keeps workers but adopts none; a list the leader marks `X-Opod-Registry: rebuilding` (feature `registry_rebuilding`: after a boot with an empty registry, which is every managed-leader restart, until 15 s after the first worker registers again, at most 2 min) adds and updates but removes nothing; its usage rows are pushed to the leader — the single writer — and deduplicated there by a row id the door mints; every 10 s it polls a spend snapshot back (`GET /admin/v1/spend`: the doors the leader has heard from and the published lag bound, 10 s, also on `/gatewayz`). A door holds no per-key limit (No per-key limits, below). Serves the probes (`/healthz`, `/readyz`, `/loadz`, `/metrics`) plus `/gatewayz`, which is its staleness and backlog. Every push doubles as a heartbeat carrying the door's own load, so an idle door still counts as a door and the LEADER's `/gatewayz` can publish the endpoint's total across doors — the only aggregate a scaler for the doors can honestly read, since keep-alive pins a client to one door |
| `opod up --role door --routes <file>` | **Door (one URL for many endpoints, ADR-087)**: an HTTP surface and a watched routes file (`adminapi.DoorRoutes`), nothing else — no store, no engine, no catalog, no key, no Router. Reads each request's `model`, looks the alias up and forwards the request to that endpoint through the stdlib reverse proxy, headers and body as sent (`Authorization` included; the one change is `model`, rewritten to the route's `model` when it differs from the alias, because a leader routes by its own model id) and every stream chunk flushed as it arrives. Chooses no worker: there is still one router per endpoint, its leader. A name route retries nothing and falls back to nothing. An **auto route** (ADR-092 §8, `doorauto.go`) is a name the owner maps to an ordered `candidates` list: `pick` `first` (the owner's order) or `least-loaded` (each candidate's `/loadz`, in-flight plus queued per serving worker, cached 2 s; no serving worker or no answer → last); the door tries the next candidate up to `maxHops` (default 1) on 429, any 5xx (a status line precedes the first token, so a started stream is never retried), a context-length refusal or no answer, and a request carrying `tools` skips a candidate without `tools`. Every answer carries `X-Opod-Endpoint` (the endpoint that served); that endpoint's leader records the usage. The endpoint's leader verifies the caller's key, so a key for A sent with B's model is refused by B. `GET /v1/models` asks every endpoint with the caller's key and lists the aliases answered 200, cached 10 s per SHA-256 of the key. Unknown / empty model, or `auto` with no auto route of that name → `404 model_not_found`; an unreachable endpoint → `502 upstream_unavailable` for that model only. Body caps are the leader's per route. An https upstream is trusted through the route's `ca` PEM only. Serves `/healthz`, `/readyz` (ready once a routes file has been read) and `/gatewayz` (`role: door`, routes revision and age) |
| `opod join "<url>?token=…"` | **Worker**: agent.Loop (heartbeat with loaded_models) · agent.Server (OpenAI-compat passthrough bound to the LAN/tailnet address) · local engine adapter |
| `opod <cmd>` (e.g. `node ls`, `model add`) | One-shot CLI; reads SQLite directly or calls the leader's admin API |
| `opod doctor` | Stand-alone diagnostics — hardware, config, leader, port, admin key, engine reachability, llama.cpp binaries, data dir, catalog (and its signatures); each problem with its fix, exit 1 when there is one |
| `opod update` / `opod upgrade` | Hits `api.github.com/repos/opod-io/opod-core/releases/latest`, downloads the matching platform tarball, asks before replacing (`--yes` skips it), verifies SHA-256 against `checksums.txt` (a missing list, a mismatched or an unlisted asset is refused) and, when `cosign` is on PATH, that list's signature for releases after v0.4.8, then atomically replaces the running binary. Restarts are user-driven (`opod down && opod up`). |

The leader and worker share the same internal packages; the difference is which subsystems are wired up in `cmd/opod/main.go`. A gateway is the leader's own code with the admin surface not mounted (`internal/leader/server.go` returns the router before the `/admin/v1` group) and three loops running in place of a registry it owns (`internal/gateway`).

### Process lifecycle

1. `main()` parses subcommand + flags
2. Loads config (`internal/config`)
3. Initializes telemetry (`internal/leader/tracing.go`, `internal/metrics`)
4. On a worker, resolves its reachable address through the mesh (`internal/mesh`, `mesh.NewLAN()` in `cmd_join.go`)
5. Initializes store (`internal/store`)
6. Wires up subsystems based on mode
7. Runs until SIGINT/SIGTERM, then stops in the order of `internal/leader/stopping.go` (see *Managed mode*)

### Graceful shutdown

- Stop accepting new HTTP connections
- Wait up to 23 s on a leader (10 s on a worker, `OPOD_DRAIN_SECONDS`) for in-flight requests
- A gang member then waits by its role, under the same bound: the head for the requests on its engine's port, a part for its head to go (`internal/agent/drain.go`)
- Stop background goroutines (heartbeat loop on workers, supervised engine processes, cache reaper)
- Flush metrics, traces, logs
- Close DB

---

## Cross-node routing (the v0.3 core)

The Router is what makes "leverage multiple machines" mean something. It implements `engines.Engine`, so handlers don't know whether a request is served locally or proxied — they just call `h.Engine.Chat(ctx, req)`.

```
   Handler.Chat(req)
        │
        ▼
   Router.pick(model)              ← internal/router/pick.go
        │
        ├─ a sharded model with a ready gang? → return that gang's coordinator
        │
        ├─ store.Placements.GetByNode("local") → has it? → return local engine
        │
        └─ store.Placements.Holders(model)     (rows with status "ready")
                │
                ▼
           keep the workers that take new work (takingRequests)
                │
                ▼
           rank by load, then prefix and session pins (rankCandidates)
                │
                ▼
           pick first → build/cached vLLM-wire client
                                              pointing at node.Address,
                                              signing as the node
                ▼
           return remoteEngine
```

### Selection policy in short

The full order is under [Router](#router).

1. **Local first.** If the leader's local engine has the model, use it. Lowest latency, no network hop.
2. **Least-loaded worker** otherwise: in-flight requests, the engine's queue and its KV-cache use together (see [Router](#router)).
3. **Fall back to local** if no node has the model. A leader that serves only through workers answers `503` + `Retry-After` before it gets there (`capacity.go`); a leader with an engine of its own returns that engine's answer.

The router's wrapping of the engine channel decrements the in-flight counter when the upstream stream closes, so counts stay accurate without explicit acknowledgment from the caller.

### Which workers take new work — one rule

"Live" is decided in one place, from the node row, and never stored: `store.Node.TakesNewWork(maxAge, now)` (`internal/store/nodelive.go`; `WhyNoNewWork` is the same rule with the reason, `LiveState` the state to show). A node takes new work when it is not drained, its state is a serving one, it heartbeated within `router.heartbeat_max_age_seconds`, and its engine has not been silent for longer than that (below). Everything that decides or reports on workers asks it:

- the router — `takingRequests` filters a model's holders once, *before* roles, revision groups and load scores, adding the two things only a router knows (an address to dial, its cooldown penalty box). So a revision whose only worker is drained, lost or cooling down is a revision with no worker: its weight goes to the others instead of being rolled and then dropped on the local fallback. The shard-gang check (`shardGroupRoutable`) uses the same function;
- `/readyz`, the waking `503`, `/loadz` `workers`, `GET /v1/models`;
- the shard pickers (`scheduler.WorkerFor` = this rule + "has an address, is not the leader's own row") and `opod node ls`.

**What `/readyz` answers, and why it is almost never 503.** A healthy local engine is `ready`; no local engine but an alive worker holding a routable placement is `router-only`; a gang whose coordinator is ready and whose every part is on an alive node is `shard-coordinator`; workers whose engines sleep are `sleeping-workers`. Only then does the mounted plan's autoscale floor come into it, and it splits in two: with no worker up at all the endpoint is `sleeping` — parked on purpose, and the pod must stay Ready so its Deployment converges — while with workers registered and nothing able to serve it is **`waking`**. Both are 200. Failing the probe is what would take the leader out of its Service and turn the honest `503` + `Retry-After` into a connection error, and that 503 is the request that brings the workers back. The distinction is not cosmetic: the floor-0 branch used to be asked first and answer `sleeping` for all of it, so a gang that was serving reported itself parked, and a gang whose parts were up but could never form reported a healthy parked endpoint to Kubernetes, the console and the operator alike (both seen on the design-partner cell, 2026-09-20).

**A worker says goodbye.** A worker sends one final heartbeat on its way out (`agent.Goodbye`, feature
`worker_goodbye`), declaring its engine `stopped` with `detail: worker shutting down`. It exists because of a
window every park and every rolling update had: the pod gets SIGTERM, the engine — or an RPC part of a gang —
dies with it, and the worker goes on heartbeating through the grace period with its last good report. For
those seconds the leader believed the capacity was there, picked the dead part, and answered the caller **502**
— the one error class §"Nothing left" says must never happen. The worker is the only party that can know: the
leader sees a heartbeat and Kubernetes sees a container that is still Running. The leader acts on that ONE
state (`Server.engineGoneWhy`): a fresh `stopped` takes the worker out of the router's pick, out of
`modelServable`, out of `routableNodes` — so a gang's servability follows — and out of `/loadz`'s worker
count. `engines_unhealthy` counts it only once a second heartbeat says `stopped` again (T11.34): a lone
`stopped` is a goodbye — a park or a roll releasing the card — while a worker whose engine died and that stays
still holds its card and says so on its next heartbeat. `crash-looping`
does **not** take a worker out: the process may be up again by the time the next request lands, and flapping
an endpoint between serving and 503 on a report is worse than routing one request at a worker that then
errors. Silence remains the heartbeat rule's alone. **A gang part is checked, not just routed around:** a report that
newly reads `stopped` or `crash-looping` asks the stale-part check (`Orchestrator.ReconcileNode`) for that node, which
reads the worker's own process list and removes a gang whose recorded part is not running (its siblings stopped,
`shard.stale`) — so the heal forms it again, and gives up after three. A part that restarted and runs keeps its gang.
Without it a part that could not start again left its gang's rows `ready` and the heal idle, for good. The goodbye is best-effort and bounded at 3 s — a shutdown
must never wait on a leader that is itself restarting, and a lost goodbye costs exactly what we had before,
the heartbeat bound (ADR-065). **The image's entrypoint forwards the stop:** Kubernetes sends SIGTERM to PID 1, the entrypoint's shell, and a shell does not pass a signal on — so until 2026-10-18 `opod join` died with the grace period's SIGKILL and never said goodbye, and every park and rolling update left the leader routing to a stopped worker for the heartbeat bound. The worker branch now traps TERM/INT, forwards it to `opod join` (and to a vendor engine it started), and waits for them (`images/entrypoint.sh`, `forward_stop`, `reap`).

**Between a worker's last heartbeat and the day "live" notices.** A worker that has just gone away (its pod was moved, its machine died) is still live by the rule above until its heartbeat ages out, so a request can be picked for it. It cannot connect — `engines.ErrUnreachable`, a transport failure before any byte of an answer, known within `openaicompat.ConnectTimeout` (3 s: a removed pod's address hangs rather than refuses, and Go's default would wait 30 s) — and the walk then picks the **same model again with that node set aside for this request only** (`internal/router/nextworker.go`; chat and embeddings). Each worker can be set aside once, so the walk ends; when none is left the first worker's error is what the caller hears, and the fallback chain goes on as before. A request is assigned to a revision group **once**: the re-pick stays inside that group while it still has a worker, so asking the next worker never re-rolls a traffic split (rolled again on every retry, a 20% canary measured 36% while a removed worker lingered in the old group). *Later* requests are kept away by the penalty box: a worker that gave a request nothing is put in it for one heartbeat interval (`router.setAside`, 5 s) whether or not the configured breaker (`placement_allowed_fails` / `placement_cooldown_seconds`) is on — without it, a worker whose engine had just died answered in milliseconds, looked the least loaded and was asked first by most new requests (measured on the design-partner cell: every other request for ~2 s). By then the worker's heartbeat says whether its engine is gone (`router.engineDown`); a worker that answers again leaves the box at once. The box is a preference, not a verdict: when every otherwise-live worker of a model is in it, they are still asked rather than the leader's own engine. **A retry asks whether the worker still serves the model.** With `num_retries` a request goes back to the worker that failed it, and while it waits out the backoff nothing is in flight there, so a model move or a drain may have run. The retry takes its in-flight slot first and then reads the placement (`router.stillServes`), while a move marks the placement first and reads the count second, so one of the two always sees the other; a worker the model has left is set aside for this request and the same model is picked again. A gang is asked by the rule the pick uses (`gangHead`: its coordinator ready and every part on a node that takes work). The request holds no admission slot during the wait (`router.WithSlot`, `waitToRetry`): the gate gets it back and is asked again, in the request's class and with a fresh `holdMs`, before the retry; when it grants none the request goes to no worker of the model again and the caller hears its last try. **A stream that broke before its first event is the same case:** a worker or gang head that answered `200` and then dropped the connection before any event (`stream: unexpected EOF`, `engines.ErrStreamBroken`) has given the caller nothing — the router reads the stream's first event before it hands the stream on (`router.firstEvent`), so no header or token has been written — and the walk re-picks with that node or gang set aside (`engines.ErrBrokeBeforeFirstEvent`), within the same per-node set-aside and `num_retries` budget; measured on the design-partner cell, a gang head being replaced answered `200` and cut its stream, and the caller got a `502` while a sibling gang served. A gang head is dialed directly. A plain worker whose **own engine** fails after the worker answered `200` relays it as an in-band SSE chunk, `data: {"error":{"message":…,"type":…}}` (`agent.writeSSE`), and closes cleanly; the leader's stream reader (`openaicompat.consumeStream`) ends the stream on that chunk as an error — never as the clean end the close would otherwise synthesize, which once answered the caller `200` with an empty body and recorded an `ok` usage row. `type: "stream_broken"` (`engines.StreamBrokenType`) marks the worker's engine stream breaking in transport and reads back as `engines.ErrStreamBroken`, so before the first event a sibling serves it exactly as for a broken connection; any other type, or none (a worker older than the field), is the engine's own error (`engines.ErrStreamErrored`), shown and never replayed. An older leader ignores the chunk, as it always did. **Only a stream that carried its end is a whole answer.** A stream that closes cleanly with no finish reason, no usage chunk and no `[DONE]` (Ollama: no `done: true`) is `engines.StreamUnfinished`, an `ErrStreamBroken` like any other: before the first event a sibling is asked, after it the caller sees an error (`502` when not streamed) and the usage row says `error`. A finish reason with no `[DONE]` is whole. The same rule decides what the router samples: an answer that broke or whose caller left is no latency sample. **A worker whose own engine cannot be reached at all** (its process dead or restarting: the worker's dial is refused before any answer) answers `502` `{"error":{"type":"engine_unreachable_on_worker",…}}` (`engines.EngineUnreachableType`, chat and embeddings); the leader's client reads that back as an `engines.ErrUnreachable` wrapping `engines.ErrWorkerEngineUnreachable` (`engines.FromWorkerAnswer`), so the walk asks a sibling exactly as for a worker it could not dial, and when none can take it the caller gets `503` + `Retry-After` naming the worker's engine. An older worker's plain-text `502` is still an engine error (shown, not replayed), and an older leader still reads a `502`. After the first event either reaches the caller as an SSE `error` event (a non-streamed request: `502`), with an `error` usage row, and the message names the worker or gang it came from; a stream that had started is `upstream_error`, never `engine_unreachable` with a hint to start the leader's own engine. The cost is that response headers go out with the first token rather than when the engine answers; the first token itself is not later. A stream that broke **after** an event is never replayed — streamed or not, the caller sees the break as before — and neither is an engine's own answer, a refusal included.

**A heartbeat without an engine report.** A worker asks its engine what it holds on every heartbeat (every 5 s, waiting 2 s). When the engine does not answer in time (or answers with an error) the heartbeat still goes out, with `loaded_models: null` — *no report*, which is not the same as `[]`, *nothing is loaded*. An engine that is **not running** is the second case, not the first: a refused connection means nothing listens, so nothing is loaded, and the worker says `[]`. That distinction keeps a worker whose engine is launched *by* a load (vLLM, SGLang, llama.cpp) and every part of a llama.cpp RPC gang (an rpc-server, never an engine) in rotation — reported as "no report" they went `engine-silent` 30 s after joining, and a gang's leader never became ready. The leader treats the two differently (`HeartbeatNode`): a report-less heartbeat advances the node's liveness and **changes no placement row** — statuses, the leader's `draining` and `released` marks and cold flags stay exactly as they are — while `[]` clears the node's rows as it always did. (It used to be one case: a null list replaced the rows with nothing, which deleted the marks, and the next real report recreated the rows `ready` — a single slow engine tick put a draining node's placement, or the source of a model move, back in rotation.) So that a worker whose engine **never** answers again does not keep routable rows for ever — heartbeat age cannot catch it, the worker *is* heartbeating — the node row records since when its heartbeats have carried no report (`nodes.engine_silent_since`, stamped by the first one, cleared by the first real report; a row fact rather than a leader-side counter, because the rule is derived from the row and is also asked by readers that have only the row — the router, the gateway's model list, the CLI's shard-count picker), and the one rule above takes the node out of rotation once that is longer than the same bound a silent worker gets (`router.heartbeat_max_age_seconds`, 60 s when that check is off — this rule has no off switch): a dozen consecutive unanswered probes, not a slow tick. Nothing is deleted or rewritten: the node's rows and marks are as they were, and the first real report puts it back with no reconciliation step. What an operator sees: `opod node ls` and `GET /admin/v1/nodes` show the state `engine-silent`; refusals read "its engine has not answered it for 1m35s"; a model whose every holder is in that state answers `503` + `Retry-After` with "N worker(s) whose engine stopped answering"; and the journal carries `node.engine_silent` once when the node leaves rotation and `node.engine_reporting` once when a report brings it back — never one event per slow tick.

### Draining a node (`opod node drain` · `POST /admin/v1/nodes/{id}/drain|undrain`)

A drain is one column — the node row's `state = "draining"` — that every picker reads at pick time; nothing is cached, so it takes effect on the next request and `undrain` does too.

- **No new request.** `pick()` drops draining workers from the candidate list *before* roles, revision groups and load scores see them, so the load-aware scorer never ranks one and a revision whose only worker drains is a revision with no worker (its share goes to the rest). Requests already streaming from the node are not touched: they finish on the engine they started on.
- **A gang is one unit.** A sharded model with *any* part on a draining node — coordinator or rpc backend — stops receiving requests (`shardGroupRoutable`, checked on every pick ahead of the cached coordinator engine, together with the heartbeat-age rule).
- **No new shard part.** The shard pickers take `ready` rows only, so a draining worker is never picked; naming one outright — `opod shard create --nodes …`, `opod model add <id> --node …` — is refused (`node … is not ready`, `pickWorkersByID`).
- **Nothing left = `503` + `Retry-After`, per model.** The gateway asks, for the requested model, whether anything can take a request (`internal/leader/capacity.go`, `unavailable`): a worker that takes new work and holds a routable placement, a gang whose every part does, or the leader's own healthy engine holding it. When workers hold the model and none can serve, the answer is `503` + `Retry-After` and the text says which it is — draining ("new requests resume on undrain or when another worker loads the model"), stopped heartbeating, asleep and waking, an engine restarting or stopped — while another model on the same leader keeps serving. A worker whose engine process is down reports nothing loaded and so holds no placement; when it served the model before (the leader keeps the last models each worker reported) and its own engine state is `starting`, `restarting` (exited, relaunched once the supervisor's back-off ends) or `crash-looping` it is counted as "whose engine is restarting", or `stopped` as "whose engine has stopped" (worded so it never claims the engine will not come back: a worker older than `restarting` reports `stopped` during the back-off, too) — never as nobody holding the model. When nobody holds it and the leader serves only through workers with nothing serving at all, it is the unchanged waking answer (scale from zero). A leader with a working engine of its own still lets the router try a model no worker holds — the engine may load it on demand. **The gate can be a moment stale:** a request it let through can find, by the time the router picks, that the heartbeat has dropped the last worker's placement; the router then falls back to the leader's own engine, which a leader serving through workers does not have. The API then asks the gate again (`api.Handler.Unavailable`) and answers its reason as `503 unavailable` + `Retry-After`, never the start hint; the hint is kept for a leader whose gate says the model can be served, i.e. a real fault of its own engine. `/readyz` does not count draining workers either. **A gang that cannot be reached is the same answer, not a local-engine fault:** a sharded model's requests are accounted under `shard:<model>:<gang>`, and an unreachable coordinator — formed but still loading its model across the gang, or missing a part — answers `503 gang_unreachable` + `Retry-After` naming the gang. It used to fall through to the leader's own engine error (`"vllm at http://127.0.0.1:8000 is not reachable"`, with a hint to start it), which described neither what failed nor anything the caller could do; measured on the design-partner cell in the window right after a park/wake.
- **It survives.** Heartbeats write liveness with a targeted update (`NodeStore.Heartbeat`: `last_heartbeat`, boot id, `joining → ready`) and never the state, so a drain cannot be lost to the read-modify-write of a concurrent heartbeat; a worker that restarts and registers again under the same id stays drained. `undrain` is the only way back. The leader's own `local` row is refused — the router serves from the local engine before it looks at workers, so that state would be honored by nothing.
- **What it does not do.** It moves no model and waits for nothing: there is no command or route that drains one model on a worker (a model move sets that mark itself, feature `placement_drain`), and no "wait for in-flight to reach zero, then remove" (see *Drain algorithm* under Scheduler — still planned). Feature key `node_drain`; events `node.drained` / `node.undrained`.

### Engine placement on the accelerator

llama.cpp keeps every layer on the CPU unless it is told otherwise. A worker that holds a GPU therefore
has to ask for the offload, or the card it reserved does nothing while the model serves slowly from the
CPU — which is easy to miss, because a small model answers fast enough either way. So an accelerated
worker passes `--n-gpu-layers` for every layer and lets the engine place what fits, and a plan that pins
`ngl` always wins, keeping a partial offload the operator's choice.

Whether the worker is accelerated is stated by the control plane in `OPOD_ACCELERATOR`, not guessed by
the worker: the AMD and Intel images carry no NVIDIA tooling, so a worker probing for itself would
conclude it has no GPU on exactly the vendors that need the offload most. A worker started by hand, with
no control plane to tell it, falls back to what it can detect.

### Worker HTTP server (`internal/agent/server.go`)

Each worker runs a thin HTTP server bound to the address it reported at registration time (or to `OPOD_BIND_ADDR` when that is set). `GET /healthz` and `GET /readyz` are the only unauthenticated routes; every other one is signed (below). The whole surface, as registered in `agent.Server.Start`:

| Route | Behavior |
|---|---|
| `GET /healthz` | Calls `Engine.Health(ctx)`; returns 200 if the local engine is reachable. No auth. |
| `GET /readyz` | Feature `worker_readyz`: 200 only when the leader accepted this worker's last register or heartbeat AND the engine is reachable and has answered one generation (`warmup.go`); otherwise 503 saying which (the leader's status code, an unreachable leader, or the engine). `?join=only` asks the join alone, for a gang part whose engine the leader starts later. A worker its leader refuses serves nothing, so a manager points readiness here and keeps `/healthz` for a startup check — a leader restart must not restart its workers. No auth. |
| `GET /v1/models` | Calls `Engine.List(ctx)` and emits the OpenAI `{"object":"list","data":[…]}` shape. |
| `POST /v1/chat/completions` | Decodes the OpenAI request, calls `Engine.Chat(ctx, req)`, re-emits as SSE (stream=true) or aggregated JSON (stream=false). |
| `POST /v1/embeddings` | The same for the embedding shape — the leader talks to a worker over the OpenAI wire, not only for chat. |
| `POST /v1/rerank` | The same for rerank (ADR-084): the worker's engine scores, the worker answers in vLLM's shape, and an engine with no rerank route is a named `501 rerank_not_supported`. |
| `POST /v1/model/load` · `/unload` | Pull + load a model on this worker, or let it go (`worker_unload`: the engine's unload, or a stop of the engine process the worker launched). |
| `GET /v1/load` · `GET /v1/sampling-defaults` · `POST /v1/tokenize` | What the leader's router asks: a fresh engine load sample (`load_pull`), the served model's own sampling defaults (`pd_handoff`), and a prompt's tokens (`kv_block_events`; the leader has no tokenizer). |
| `POST /v1/model/sleep` · `/resume` | Sleep tier (`worker_sleep`): the engine drops its GPU working set and keeps the process; `501 unsupported` on an engine without one. |
| `GET /v1/adapters` · `POST /v1/adapters/load` · `/unload` | LoRA variants held, loaded and dropped at runtime (`lora`), served as `<base>:<name>`. |
| `POST /v1/process/start` · `/stop` · `/list` · `/get` · `/logs` | The supervisor, which is how a gang's parts (an `rpc-server`, a Ray daemon, an `sglang.launch_server` rank) are launched and watched. `/get` is the readiness poll for the `202` from `/start`. |
| `HEAD /v1/process/file` · `POST /v1/process/upload` | A leader-local GGUF (`source.type: file`) to a gang's coordinator: does this file exist with a matching sha256, and stream it up if not. |
| `POST /v1/process/fetch` | A gang's coordinator pulls a Hugging Face GGUF into its own models directory (`fetch.GGUF`, cached) and answers its path (T33.14). |

Auth is HMAC-based: the leader and agent both sign requests with the per-node worker_token, set at registration. Signature header `X-Opod-Auth: v=1,id=<nodeID>,ts=<unix>,sig=<hex>` carries an HMAC-SHA256 of `v1\n<METHOD>\n<PATH>\n<ts>` keyed by the token. Receiver re-derives and constant-time compares; ts must be within ±5 minutes (replay window). **The signature is the only credential a worker's API accepts, and the leader never sends the token** (T10.24): a request with no `X-Opod-Auth`, or with the token as `Authorization: Bearer`, is `401`, and no caller sends that header — the worker listens on plain HTTP inside the cluster, so a bearer would cross the network in clear text on every call. (A bearer fallback, and the `OPOD_REJECT_BEARER` switch that closed it, were kept "for one transition release" from 2026-09 until T10.24; until then every leader call also sent the token as a bearer beside its signature.) Every caller of a worker's API signs: the leader's scheduler, the GGUF distribution, the adapter loader, the load pull, the prefix-index read, and **the request path** — the router's client to a worker is the vLLM driver under `engines.NodeSigned`, which signs as the node. The worker's own start-up load does not call the API at all.

**In the other direction the token travels once, on register** (T10.49): that call is how the leader learns the secret both sides sign with. Heartbeats and block batches carry the signature only. The leader checks it against the token on the node's row and then treats the call as that key's (`nodeSignatureGate`), so a revoked or expired token stops its worker at the next heartbeat. A worker the leader does not know gets `401`, like any signature it cannot check, and registers again; a dead token is refused there, which makes the worker exit and read its new one. Upgrade the leader before its workers: an older leader answers a signature-only heartbeat with `401`.

**A worker may instead be identified by a CLIENT CERTIFICATE on the calls it makes to its leader** (feature `mtls`): with `OPOD_NODE_CERT` and `OPOD_NODE_KEY` the agent presents a keypair, and the leader reads the node id out of the certificate's SPIFFE URI SAN — `spiffe://<trust domain>/opod/node/<id>`, the one SAN shape an identity is read from (a common name is free text an existing PKI hands out for other reasons, so reading an id from it would make any certificate that CA signed a worker identity). Three properties the token path cannot state: the certificate NAMES the node, so a worker whose certificate says one id cannot register or heartbeat as another; a REVOKED certificate is refused although the CA signed it; and a worker joins with no shared secret at all. The mode (`off` | `allow` | `require`), the CA and the revoked serials live in the auth snapshot the leader already watches (`nodeMtls`, `nodeCertCa`, `revokedCerts`), so a fleet moves one endpoint at a time and can move back without restarting a leader that is serving. **Who may act as a node** is one rule for register and heartbeat (`mayActAs`): an admin key acts as any node; a certificate acts as the node it names, whatever bound it before — it is the stronger identity, and the snapshot that turns certificates on can arrive after a worker's token has bound its id; a node key acts as a node no one bound or that its own key bound (first-use binding); and a node a certificate registered is bound to that certificate, so no token — not even the endpoint's own, which every one of its workers holds — acts as it while the leader checks certificates. With `nodeMtls` back to `off` nothing can present one, and the node's token takes it back. `require` applies to the two join routes only — one listener serves the gateway as well, so the handshake asks for a certificate and verifies it if given (`VerifyClientCertIfGiven`) rather than demanding one from every client with a prompt, and the manager's own admin calls, which carry a token and no certificate, are untouched. **A change of CA or mode reaches a worker whose connection predates it**: each TLS connection records the policy generation (CA + mode) it was handshaked under, and a register or heartbeat on a connection from an older generation is answered with `Connection: close`, so the worker re-dials and its next handshake presents and verifies its certificate. Without it a worker connected before the CA arrived offered no certificate (none was asked for), its heartbeats kept that connection alive, and a revocation of its certificate never reached it. Under `allow` that last call is served on its token, under `require` it is refused; a change to the revoked list alone keeps the generation, because the list is read on every call. HMAC stays the GA path and the only path for leader → worker. `internal/auth/nodecert.go`, `internal/leader/nodemtls.go`. A worker told which model it exists to serve (`OPOD_LOAD_MODEL`, with `OPOD_LOAD_REPO` / `OPOD_LOAD_FILE`) waits for its engine and then loads it in-process (`agent.SelfLoad`, one path with the HTTP route's `LoadModel`). It used to be the container entrypoint POSTing the worker's own `/v1/model/load` with a bearer token — the one caller that could not sign, because a shell cannot, so a worker that refused bearer tokens registered and then refused its own load. See `internal/auth/hmac.go`.

### Placements (`internal/store/sqlite.go → model_placements`)

```sql
CREATE TABLE model_placements (
    node_id    TEXT NOT NULL,    -- "local" for the leader, or a worker node id
    model_id   TEXT NOT NULL,    -- the engine-native model id (e.g. "llama3.2:1b")
    status     TEXT NOT NULL,    -- "ready" | "loading" | "draining" | "sleeping" | "released" | "error"
    last_seen  INTEGER NOT NULL,
    cold       INTEGER NOT NULL DEFAULT 0,  -- 1 = the worker answers for it, it is not in memory now
    PRIMARY KEY (node_id, model_id)
);
CREATE INDEX idx_placements_model ON model_placements(model_id);
```

Worker heartbeats carry `loaded_models` — **what the worker answers a request for**. For vLLM, SGLang and llama.cpp that is what is in memory. For an engine that keeps installed models and loads one on its first request (Ollama) it is the installed list, and it has to stay that: the router routes by these rows, and a row that vanished when Ollama's idle timer evicted the model would stop traffic to a worker that can answer. Such an engine therefore ALSO sends `resident_models` (the engine's `/api/ps`; sent even when empty, omitted by an engine that cannot tell the two apart), and the leader records the difference on the row as `cold`: routable like any other row, holding no memory. `scheduler.WorkerMemoryFacts` — the shard-count picker's and the model move's memory facts — skips cold rows; it used to count every installed Ollama model as resident. The leader calls `PlacementStore.ReplaceForNode(nodeID, …)` to reconcile atomically every 5s. Local placements (`node_id="local"`) are populated by `cmd_model.go` on add and by `cmd_up.go` on startup (it lists the leader's local engine).

`GetByModel` returns only `status="ready"` rows, so flipping a placement to
`draining` instantly unroutes it — that's the hook the memory lifecycle uses
during evictions (drain → unload → back to `ready`, since the model stays
installed and demand-loadable).
A heartbeat does not undo the flip: `ReplaceForNode` keeps a `draining` mark
while the worker still reports the model, and the row goes — mark and all —
when the model leaves the report (`TestReplaceForNodeKeepsADrainingMark`,
`TestPlacementDrainSurvivesHeartbeats`). A leader start lifts marks left by a
previous process.

### Memory lifecycle (`internal/lifecycle`)

Placements say what a node *can serve* (installed); they say nothing about
what occupies RAM. The lifecycle manager closes that gap for the **local
engine**:

- **Residency ground truth** comes from the engine, not the DB: Ollama's
  `/api/ps` reports per-model RAM/VRAM bytes (`engines.ResidentLister`).
- **Admission**: `opod model load` / `POST /admin/v1/models/{id}/load`
  checks footprint (weights + ~20%) against `total RAM × (1 − reserve)` minus
  live resident bytes, and refuses rather than overcommit.
- **Evict-and-swap**: with `swap`, victims are chosen LRU (from the usage
  queue's last-used map, which starts empty at boot) among non-pinned residents, drained via the `draining` placement
  status + the router's in-flight counts, unloaded (`keep_alive:0`), and
  audit-logged (`model_evicted`).
- **Desired placements** (`desired_placements` table: priority, pinned) are
  the declarative intent — `opod up` restores them in priority order in a
  background goroutine. Pinning maps to Ollama `keep_alive:-1`.
- **Release**: `opod down` unloads all resident models by default; Ctrl-C of
  `opod up` does not unless started with `--unload-on-exit` / `OPOD_UNLOAD_ON_EXIT=1` (dev-restart friendliness — the supervisor still kills
  any Opod-spawned engine processes either way).

Worker-side enforcement is deferred: a worker loads the model it was started for
(`OPOD_LOAD_MODEL`) or the one the leader places on it, the leader's only remote unload is the model move's
(the worker's `/v1/model/unload`, `internal/scheduler/workerclient.go`), and heartbeats
rewrite worker placements every 5s (they never touch `node_id="local"`, which
is why local draining is safe).

### Sharding auto-orchestration (v0.4)

For models that don't fit on a single machine, `llama.cpp`'s `--rpc` mode lets the model be split **layer-wise** across multiple nodes (each host holds a contiguous slab of layers; this is model-parallel-by-layer, **not** tensor-parallel — the RPC backend has no tensor split and `CreateSharded` rejects `--tp>1`). **v0.4 automates the entire orchestration** — no SSHing into workers, no managing rpc-server processes by hand.

#### Components

| File | Role |
|---|---|
| `internal/agent/supervisor.go` | Process supervisor used on both leader and workers. Start/Stop/Logs with a TCP or HTTP readiness probe. |
| `internal/agent/server.go` | Worker exposes `POST /v1/process/start`, `/stop`, `/list`, `/get`, `/logs` — HMAC-signed, calls into the supervisor. |
| `internal/scheduler/sharding.go` | Leader-side `Orchestrator.CreateSharded` / `RemoveSharded`. Picks workers, calls their process endpoints, launches the coordinator locally, persists shard rows. |
| `internal/scheduler/llamacpp.go` | Single-node `EnsureLlamaServer` — `cmd_up` calls this when `engine.preferred=llamacpp` and nothing is listening on `llamacpp_endpoint`. Same `ProcessSpec` shape as the sharding coordinator, just without `--rpc`. |
| `internal/engines/llamacpp/` | Driver that talks OpenAI-compat to a `llama-server` (single-node or RPC coordinator — driver doesn't care). Composes `engines/openaicompat` like vLLM/MLX. |
| `internal/router/pick.go` | `shardCoordinator()` short-circuits the normal placement lookup when a sharded model is requested — picks a gang and points the request at that gang's coordinator. |
| `internal/scheduler/gangs.go` | Several gangs of one model: gang ids, per-gang part/process ids, per-gang teardown (`RemoveGang`) and the per-gang orphan sweep. |

#### Flow: `opod shard create llama-3.3-70b-sharded 2`

```
  CLI → POST /admin/v1/shards/create on the leader
            │
            ▼
   Orchestrator.CreateSharded(entry, 2):
       │
       ├─ CheckShardShape, then pickWorkers(2) — rows scheduler.WorkerFor accepts,
       │     strongest first (a card before none, then the biggest card, then RAM);
       │     fewer than 2 → refused here (409), nothing torn down or started
       │
       ├─ pickCoordinatorHost — the strongest of them, or the named head;
       │     coordinatorGGUF puts the weights on that host only
       │
       ├─ for each OTHER worker:
       │     spec = { id, command: "rpc-server", args: ["-p", port, "-H", host],
       │              healthPort: port }
       │     POST <worker>/v1/process/start
       │     (worker supervisor launches rpc-server, waits for TCP readiness)
       │     persist Shard{role:"rpc", node_id:<worker>, address:<worker>:<port>}
       │
       ├─ POST <coordinator>/v1/process/start "llama-server",
       │     args: ["-m", <gguf>, "--port", 9001, "--metrics", "--rpc", "w2:port"]
       │   wait for 200 from its /health (the model is loaded)
       │   persist Shard{role:"coordinator", node_id:<coordinator>, address:<coordinator>:9001}
       │
       └─ Placement{node_id:"local", model_id:<id>, status:"ready"}

   When a client requests the model, shardCoordinator() returns a llamacpp
   engine pointing at <coordinator>:9001.
```

#### Several gangs of one model (feature `shard_groups`)

A **gang** is one complete, serving copy of a sharded model: N rpc parts plus the one
coordinator that fronts them. A model may have several, and they are independent — each
answers whole requests by itself, so a second gang is **throughput**, not a bigger model.
A part never spans gangs: a coordinator that dialed another gang's rpc part would split
one request across two copies of the same layers.

```
  opod shard create llama-70b --nodes a,b            # gang g0 (the default)
  opod shard create llama-70b --gang g1 --nodes c,d  # a second copy, g0 keeps serving
  opod shard remove llama-70b --gang g1              # g0 is untouched

  request → router picks the LEAST LOADED gang whose coordinator is ready
              ├─ gang g0  coordinator on a  ── rpc part on b
              └─ gang g1  coordinator on c  ── rpc part on d
```

Two rules make this safe, and both were wrong while a model could only have one gang:

- **Every judgment is per gang, never over the union of a model's parts.** One gang losing
  a part takes *that* gang out of rotation (`shardGroupRoutable` per gang); the others keep
  serving. Asked over the union, one lost part hid a healthy copy, and one gang's ready
  coordinator vouched for a broken sibling.
- **Every id and port carries its gang.** Part ids are `s-<model>-<gang>-<role>`, so two
  gangs cannot collide on the shards table's primary key; the orphan sweep matches one
  gang's prefix, so making room for a new gang cannot stop a sibling that is serving; and
  ports are allocated per node for the length of a create, because two gangs may share a
  worker and `rpc_port_base` is one catalog scalar they both start from.

A bare `shard create` still replaces every gang of the model — what it has always meant.
`--gang <id>` is what opts into the second copy, and the control plane names one per gang
it manages. `DELETE /admin/v1/shards/{model_id}/{gang_id}` removes one; the model keeps its
placement while any gang is left.

#### Picking the part count: a CLI default, never the API's

`opod shard create <model>` with **no shape at all** — no count, no `--nodes`, no `--tp`/`--pp` — picks the shape itself (`scheduler.PickShards`, a pure function; `internal/scheduler/autoshard.go`). `opod model add <sharded-model>` hands off to the same command, so it picks too.

- **What it reads.** Rows the leader already has — nothing is probed (`scheduler.WorkerMemoryFacts`). A worker is a candidate when its row is `ready` and it heartbeated within `router.heartbeat_max_age_seconds`; the leader's own `local` row never is. Its capacity is the memory it registered — the sum of its cards' memory, else its RAM — under the lifecycle's reserve (`placement.reserve_percent`, `lifecycle.Budget`). What is already on it comes from its placement rows (the models its heartbeats report) and from shard rows (each part of a gang holds an equal share), sized by the lifecycle's estimate, weights × 1.2 (`lifecycle.Footprint`). A model whose size nobody recorded counts as 0, the same optimism admission applies. The gang being replaced is ignored, because a create tears it down first.
- **The rule.** Parts are taken as equal. A model that fits the freest worker is **1** part. Otherwise it is the **smallest N** whose N freest workers can each hold `need / N`. N never exceeds the live worker count, nor the model's layer count when the catalog records one (`architecture.layers` — a layer is the smallest thing either backend cuts). When nothing fits the command **refuses and names the numbers**: what the model needs, what each worker has free, and what the largest allowed split would ask of the worker that cannot hold it. Equal parts is exact for pipeline stages and conservative for llama.cpp's RPC split, which weights its cut by device memory.
- **What it sends.** The picked workers go out as an explicit `nodes` list, so the leader builds exactly what was printed (`picked 3 part(s): the model needs …`). A catalog entry with no size keeps its `default_shards`, and says so.
- **Who wins.** Any shape the operator names is sent untouched and the picker is not consulted (`TestShardShapeExplicitIsNeverChanged`). `POST /admin/v1/shards/create` **never picks**: a body's `nodes`, else its `shards`, else the catalog's `default_shards` is the whole of it (`ShardCountFor`, `TestShardCountCallerWins`, `TestCreateShardedNeverPicksACount`). A caller of the API computed its own shape against its own view of the fleet; a leader that chose another would be a second placer with a second truth.
- **What it does not know.** A worker's `--vram-budget` is not reported to the leader, so a worker sharing its card is sized by the whole card — name the count there. A leader running with an in-memory store (managed mode) shows this command no workers; it refuses and asks for a count.

#### Failure handling

- **Which rows are workers is one rule** — `scheduler.WorkerFor` — asked by the CLI's shard-count picker (`WorkerMemoryFacts`), by the leader's own pick for a count without nodes (`pickWorkers`) and by the check of a named list (`pickWorkersByID`, which `model add --node` uses too): state `ready` (so never a draining node), an address, a heartbeat within `router.heartbeat_max_age_seconds` (60 s when that check is off), and never the leader's own `local` row — it reads ready and has an address, but that address is the gateway, which has no `/v1/process/start`. A create that cannot find its workers is refused **before** the gang it would replace is torn down and before any process starts (`scheduler.ErrUnplaceable` → `409`), and the message carries the numbers: `need 3 ready workers, have 1 (w1); not counted: local — the leader's own row, not a worker; w2 — state draining; w3 — last heartbeat 4m0s ago`.
- If any rpc-server fails to come up (readiness timeout, process exits), `Orchestrator.rollback()` stops every previously-launched process and returns the error to the caller (the CLI, or whoever called `/admin/v1/shards/create`).
- A create also ends at once, with a reason, when the leader learns a part's worker went away while the gang formed (a new boot id, a stale part, the node removed — `scheduler.ErrPartLost`, `partlost.go`). The HTTP answer is a `502` whose `error.code` says which failure it is (feature `shard_create_error_codes`): `gang_part_lost` is definite — the gang did not form, its parts were stopped — and so is `gang_part_failed`, a part's process (the coordinator, an rpc-server or a rank) that reported `failed` or `crashloop` while the gang formed, whose message carries the engine's own last lines; while `gang_create_in_flight` is a refusal because another create of the gang (or the whole model) holds its guard, and says nothing about the gang. A `409` refusal may carry a code too: `sglang_pp_tied_llama` (§ Four gang backends) is definite — the shape cannot run on that engine, and nothing was touched. A manager keys on the code, never the message.
- The heal loop (`planheal.go`) that re-forms a gang its mounted plan declares backs off a gang after a heal that failed — 15 s, then 30 s, then 60 s at most; reset when a heal succeeds, the gang is present again, or the plan changes that gang's shape — so a manager's own create gets the gang's guard between attempts instead of being refused `gang_create_in_flight` by a heal that restarts the moment the last one ends. A failed heal records `shard.heal_failed` on the event stream (feature `shard_heal_failed_event`) with the gang, the plan revision it read, the create's `error.code` and its reason, so a manager that never got the guard still reads the leader's definite answer.
- A teardown (a reincarnated worker, a stale part, `DELETE` of one gang) removes the gang **as it read it**: rows are deleted only while they still match what was read (`ShardStore.DeleteRows`), because a gang formed again under the same id reuses its part ids, and a stop that waits on a dead pod address must not let the late delete take the new gang with it.
- If a shard process crashes *after* CreateSharded returns, the supervisor auto-restarts it up to 5 times with exponential backoff (1s, 2s, 4s, 8s, 16s; capped at 30s for any longer chain). After 5 the process enters `crashloop` state and stays there — the admin must intervene. Both `rpc-server` (per-shard) and the `llama-server` coordinator are restart-enabled; the policy is set on the `agent.ProcessSpec` at launch time in `internal/scheduler/sharding.go`. Explicit `Stop()` suppresses any pending restart.
- **A process that stops listening but does not exit is ended** (`internal/agent/supervisor_deaf.go`). The reaper acts on an exit, and an engine can close its port and stay alive with its requests (vLLM on `SIGTERM`). The supervisor dials each engine's `ServeAddr` every 2 s; once it has accepted a connection and then refuses for 15 s, the process group is killed and the exit is handled as a crash. A timeout never counts, nor does a refusal before the first accepted connection (a load). Watched: every engine a worker launches, and the one process of a gang that serves its API. Not watched: an `rpc-server` or a Ray daemon.

#### Where the coordinator runs

The coordinator (`llama-server`) holds the KV cache and does the layer aggregation across the rpc parts, so
it is placed on the worker with the most of **the memory that constrains it — its CARD**
(`scheduler.workerMemoryBytes`, falling back to host RAM for a worker that reports no accelerator), and only
on the leader when the shard set has no workers at all. It used to compare host RAM, which is the wrong
quantity and was silently wrong wherever hosts are alike and cards are not: on the design-partner cell
(2026-09-20) two hosts both reported 31 GB of RAM behind a 46 GB card and an 8 GB card, the tie fell to
whichever came first, and llama.cpp died allocating a 4 GiB KV buffer on the small one.

Two ways to name it instead: `POST /admin/v1/shards/create` takes a **`head`** (feature `shard_head`, R15.14
— the coordinator is that worker's rank, which is what the control plane always sends), and
`OPOD_COORDINATOR_NODE=<node_id>` pins it for this leader (`local` forces the leader itself). When the
coordinator runs on a worker it is launched through the same `/v1/process/start` the rpc parts use and the
router dials it at `<worker-address>:<coord_port>`. A one-part gang runs the whole model on that worker with
no rpc parts at all, and the coordinator override is ignored.

#### Still out of scope (and one row that is not)
- **Automatic GGUF download + distribution** is built (it is listed here because it closed M5-T12). The GGUF goes to the coordinator's host alone (`coordinatorGGUF`, T33.14): only llama-server there opens it, and every rpc-server gets its tensors from it over the network. For `source.type: huggingface` the coordinator's worker pulls it into its own models directory (`POST /v1/process/fetch` → `internal/fetch`: lock, temp sibling, digest, marker; a file already there — a control plane's prefetch — is used), or the leader does when it is the coordinator. For `source.type: file` the leader's file is uploaded to the coordinator's worker only via `/v1/process/file` HEAD + `/v1/process/upload` POST (sha256-verified, skipped if present). Up to T33.14 the leader pulled every Hugging Face file and uploaded it to every part — 84 GB to the leader plus up to 840 GB of uploads for a ten-part gang. No manual `wget` to the leader or `scp` to the workers — `opod shard create <id>` is sufficient.
- Live shard migration / rebalancing. (Moving a whole, unsharded model between workers is built — "Live model move" under Scheduler; a gang is rebuilt, not moved.)
- Dynamic shard count change.

#### Four gang backends: three chosen by the catalog's `sharding.engine`, one by the request

A gang is formed by one of three schemes, and the catalog entry picks it
(`Orchestrator.gangBackend`, `internal/scheduler/sharding.go`) — unless the create asks for **expert
parallelism** (`expert: true`, feature `shard_expert`), which is a shape and not an engine and has its own
backend (below the table):

| `sharding.engine` | Scheme | What runs on each machine |
|---|---|---|
| `llamacpp` (default, and what an entry with no `engine` gets) | llama.cpp **RPC parts** — layer-split | an `rpc-server` per part but the head's, plus one coordinator `llama-server --rpc` on the head that serves the head's layers on its own GPU and fronts the others (`rpcHosts`). No tensor split: `tp > 1` is refused here, naming the backends that have one |
| `vllm` | a **Ray cluster** the engine then discovers | a Ray daemon per part; `vllm serve … --distributed-executor-backend ray --tensor-parallel-size <TP> --pipeline-parallel-size <PP>` on the head (`vllmray.go`) |
| `sglang` (`sglang-native`) | SGLang's **own distributed launcher** (feature `shard_sglang`, T8.10) | the same `python -m sglang.launch_server` on every machine with `--dist-init-addr <rank0>` / `--nnodes` / `--node-rank`, `--tp-size` over the WHOLE gang and `--pp-size` for stages; **rank 0 serves the group's API and is the coordinator row** (`sglang.go`) |

`Parallelism.resolve` is shared: `TP × PP` must equal parts × devices-per-rank, `TP` must be a multiple of
the devices inside one part, and the zero value means "tensor parallel inside a machine, pipeline across
them". A `TP` wider than one machine is **allowed and logged loudly** rather than refused — ADR-068 dropped
the rule that a tensor group never crosses a fabric, because SGLang's native scheme *is* that shape and the
honest answer is to say what it costs (every all-reduce of every token on the wire) instead of having no
multi-node path for the engine at all. Pipeline is still the cheap shape on ordinary networking.

**One SGLang pipeline is refused by name** (`sglang_tied.go`). SGLang (v0.5.21) gives a Llama-family model with
tied word embeddings its output layer by pointing `lm_head` at the embedding, which only the first pipeline stage
holds — so with `pp > 1` the last stage crashes loading it (`PPMissingLayer` in `_compute_lm_head`) on every re-form.
Before a SGLang create with a resolved `pp > 1` claims its guard or tears anything down, the leader reads the model's
`config.json` — from `source.path` when it is a local directory, else a complete snapshot under the models dir, else one
GET to the Hub (15 s bound, `HF_TOKEN` and `HF_ENDPOINT` honored, `fetch.HubSmallFile`) — and when an architecture is
in the family (`LlamaForCausalLM` and the classes SGLang derives from it unchanged: Mistral, Phi3, InternLM3,
IQuestCoder) and `tie_word_embeddings` is true, refuses with a `scheduler.RefusedError`: a `409` whose `error.code` is
`sglang_pp_tied_llama` and whose message names the remedy (tensor parallelism, one stage, or `sharding.engine=vllm`).
The heal loop's `shard.heal_failed` carries the same code, and gives up after its usual three attempts. Qwen2's model
file hands the embedding to the last stage itself, so a tied Qwen2 pipeline is not refused. A config that cannot be
read (the Hub down, a refused token, no repo) never blocks a create: it is logged and the gang forms unchecked.

**Expert parallelism** (`vllmexpert.go`, PLAN T18.5): a create with `expert: true` on a `sharding.engine: vllm`
entry runs vLLM's own data-parallel launcher, one `vllm serve` per part with no Ray. Every device is an
attention data-parallel rank (or every `tp` devices inside a part are one), and `--enable-expert-parallel`
spreads the mixture-of-experts model's experts over all of them. Rank 0 runs
`--data-parallel-size <parts × devices ÷ tp> --data-parallel-size-local <devices ÷ tp>
--data-parallel-address <rank 0> --data-parallel-rpc-port <port>` and serves the API — it is the coordinator
row the router dials; every other part runs the same line with `--headless --data-parallel-start-rank
<part × local>`. One part is the in-machine shape: `--data-parallel-size <devices> --enable-expert-parallel`,
nothing to dial. `tp` must divide a part's devices, and any other `sharding.engine` is refused before anything
is torn down. **With a pipeline** (`pp` = the part count, feature `shard_expert_pipeline`, PLAN T18.7) the experts
stay inside each machine and only the pipeline crosses: each part is one stage on vLLM's multi-node launcher,
`--tensor-parallel-size <devices> --pipeline-parallel-size <parts> --enable-expert-parallel --nnodes <parts>
--node-rank <r> --master-addr <rank 0> --master-port <port>`, rank 0 serving and the others `--headless`. vLLM
builds one expert group per stage, so the all-to-all every layer stays on the machine's own links and one handoff
per token crosses the wire. Refused by name: `pp` other than the part count (a stage on two machines would put its
all-to-all on the wire), one device per part (no expert to spread), and `tp` other than the part's devices (data
parallel beside a pipeline — how vLLM lands those ranks on machines was not read). Read from vLLM v0.33.0, not
run yet. Each rank gets `VLLM_HOST_IP` (its own
address); the collective libraries' interface pins come from the worker's own environment, which whoever
renders the worker sets — the line only makes Gloo follow `NCCL_SOCKET_IFNAME` when Gloo's own pin is unset. The two-part shape is what ran on two one-card machines over ethernet; the
one-process shape has not run on a machine with several cards yet.

No bundled catalog entry sets `sharding.engine: sglang` yet — the SGLang gang is reached through an override
entry (`~/.opod/catalog`, `$OPOD_CATALOG_DIR`) or a control-plane plan. It has served over two machines: tensor and
pipeline parallel 2 on NVIDIA (2026-10-16), tensor parallel 2 on Intel Arc A770 (2026-11-07); not run on AMD.

#### The vLLM + Ray backend (true tensor / pipeline parallelism)

The default sharding path above is **layer-split** — llama.cpp's RPC backend cuts the
model by layers, not tensors. The vLLM backend instead brings up a
Ray cluster and launches `vllm serve … --distributed-executor-backend ray
--tensor-parallel-size <TP> --pipeline-parallel-size <PP>`, giving genuine
tensor- **and** pipeline-parallel sharding. It is opt-in per catalog entry
(`sharding.engine: vllm`); exactly one bundled entry uses it (`mimo-7b-ray`, labeled
`TEST`). Pipeline parallel 2 served over two NVIDIA machines on 2026-09-14 and again on
2026-12-25. Cross-machine TP served too (2026-12-07); it is latency-bound and forced to
`--enforce-eager`. A crash can leave stale Ray actors, so `vllm serve` launches
without auto-restart: the gang is formed again whole.
See `createShardedVLLMRay` in `internal/scheduler/vllmray.go`.
(Note: single-machine, multi-GPU vLLM tensor parallelism — the worker auto-picking
`--tensor-parallel-size` from the local GPU count — is separate and stable; it's
intra-node, not cross-machine sharding.)

---

## Control plane internals

```
                       ┌──────────────────────────────────┐
                       │           HTTP Server             │
                       │   (chi router — no UI, ADR-022)   │
                       └──────────┬───────────────────────┘
                                  │
       ┌────────────┬─────────────┼────────────┐
       ▼            ▼             ▼            ▼
   ┌────────┐  ┌─────────┐  ┌──────────┐  ┌─────────┐
   │  API   │  │  Admin  │  │   Auth   │  │ Metrics │
   │adapter │  │  API    │  │ (keys,   │  │         │
   │ OpenAI │  │         │  │  HMAC)   │  │         │
   └───┬────┘  └────┬────┘  └──────────┘  └─────────┘
       │            │
       ▼            ▼
   ┌──────────────────────┐
   │       Router         │  ── picks a node + protocol for a request
   └────────┬─────────────┘
            │
            ▼
   ┌──────────────────────┐      ┌───────────────────┐
   │  Scheduler           │◄────►│  Node registry    │
   │  (sharding, GGUF)    │      │  (capabilities)   │
   └────────┬─────────────┘      └───────────────────┘
            │
            ▼
   ┌──────────────────────┐      ┌───────────────────┐
   │  Model registry      │◄────►│  Model puller     │
   │  (catalog + state)   │      │  (HF, Ollama,     │
   └──────────────────────┘      │   local file)     │
                                 └───────────────────┘

   All state above lives in SQLite via the `store` package.
   Eventing between leader and agents is direct HTTP (heartbeats POST to
   the leader's admin API). `internal/events` is an in-process pub/sub that
   backs /admin/v1/events and events/stream. Usage leaves the process as
   OTLP log records (internal/usage, "Usage push" below); nothing else does.
```

### Subsystem responsibilities

- **HTTP server** — request routing, TLS termination, middleware stack
- **API adapter** — decodes an OpenAI request into `engines.ChatRequest` (see § Internal request shape for what it deliberately does not carry); re-emits the engine's stream as SSE or an aggregated body
- **Admin API** — node management, model management, token issuance, and the cursor'd event *stream* (query/aggregate APIs left with ADR-022; usage is pushed, see "Usage push")
- **Auth** — API key validation (scope-gated routes), token issuance, HMAC verification for worker traffic
- **Router** — given a request, pick a target node + engine endpoint
- **Scheduler** — gang orchestration on every backend, the part-count picker, single-node `llama-server` bootstrap, GGUF download + distribution, live model move, runtime LoRA adapters
- **Node registry** — current cluster state, heartbeat tracking
- **Model registry** — what models exist (catalog), where they live (placement), what state they're in
- **Model puller** — download GGUFs from HuggingFace, delegate `ollama:` sources to the engine's own pull, use `file:` sources as-is

### Implemented examples (the pattern in production)

The rule is that a mutating operation is one function and the CLI and the admin API are two callers of it. The connect/disconnect pair in `internal/control/` is the reference:

| CLI command | `internal/control/` function | Admin endpoint |
|---|---|---|
| `opod connect <client>` | `control.ConnectSnippet()` + `control.Clients()` | none — the snippet is rendered locally, and the console is the control plane's (ADR-022). The `/admin/v1/connect/*` routes core briefly served left with the dashboard |
| `opod disconnect <client>` | `control.DisconnectSnippet()` | none — a static reversal text per client |

`internal/control/snippets/*.tmpl` are `go:embed`-ed templates, one per client (15 today) — adding a supported client is a one-file change plus a row in `control.clients`. Other operations live in the package that owns them (`internal/models`, `internal/scheduler`, `internal/lifecycle`); some CLI/admin pairs (token create, node drain) still hold logic in both `cmd/opod` and `internal/leader`.

---

## Agent internals

```
   ┌────────────────────────────────────┐
   │            Agent loop              │
   │   (one goroutine per concern)      │
   └────┬───────┬────────┬─────────┬────┘
        │       │        │         │
        ▼       ▼        ▼         ▼
   ┌────────┐┌────────┐┌────────┐┌──────────┐
   │Heart-  ││Capa-   ││Engine  ││Process   │
   │beat    ││bility  ││driver  ││supervisor│
   │loop    ││report  ││(health,││(rpc-srv, │
   │        ││        ││ loaded ││ llama-   │
   │        ││        ││ models)││ server)  │
   └────────┘└────────┘└────────┘└──────────┘
        │       │        │         │
        ▼       ▼        ▼         ▼
   ┌──────────────────────────────────────┐
   │   HTTP to leader (register/heartbeat)│
   │   + agent.Server (leader → worker)   │
   └──────────────────────────────────────┘
```

There is no message-bus subscription — everything is direct HTTP (`internal/agent/loop.go`). The agent POSTs to `/admin/v1/nodes/register` at startup (capabilities + address) and to `/admin/v1/nodes/heartbeat` every 5s, carrying the engine's `loaded_models`. On heartbeat failure it backs off exponentially (up to 15 s), re-registers on 404, and answers a 401/403 by re-registering with the token it started with — it exits only when that re-register is itself refused `MaxRefusedRegisters` (6) times in a row (a dead token; the restart re-reads it). Inbound work — proxied inference, process start/stop for sharding — arrives via the worker's own HTTP server (`agent.Server`).

### Capability detection

- macOS: `sysctl -n hw.memsize`, `sysctl -n machdep.cpu.brand_string` — unified memory reported as one GPU whose VRAM is total RAM
- Linux + NVIDIA: `/proc/meminfo`, `nvidia-smi --query-gpu=name,memory.total`
- Linux + AMD/Intel/Tenstorrent: no GPU probe — the GPU list is empty, and the control plane states the vendor in `OPOD_ACCELERATOR` (§ Engine placement on the accelerator)
- Generic: GOOS, GOARCH, hostname, `runtime.NumCPU()`
- **The devices this process was given** (Linux, feature `worker_devices`, `internal/agent/givendevices.go`): read from
  inside the worker's own sandbox, never from a host-wide list. NVIDIA: `nvidia-smi --query-gpu=index,uuid,pci.bus_id`
  (NVML enumerates only what the container runtime exposed), else `/proc/driver/nvidia/gpus/<pci>/information`, which
  the runtime narrows to the same cards. AMD and Intel:
  each DRM node in the container's `/dev/dri`, resolved to its PCI device through `/sys/class/drm/<node>/device`.
  Tenstorrent: each `/dev/tenstorrent/N`, through `/sys/class/tenstorrent`. sysfs is the host's and lists every card,
  so the device NODES are what scope the answer; sysfs only turns a node into an address. Each device is stated by
  PCI address (canonical `0000:03:00.0`) and UUID where the vendor has one; its index is the container's own and
  names nothing on the host. An empty list means "looked, given none"; macOS and other platforms state nothing.

Output: a `Capabilities{}` struct (`internal/agent/capability.go`) with hostname, OS, arch, CPU cores, RAM, GPUs (name, VRAM), the worker's `Role`, `PlanRevision` and `Engine`, and `GivenDevices`. It travels once per process, inside the register body's `hardware_json`, and `GET /admin/v1/nodes` serves it back as stored.

---

## Mesh networking

Today Opod ships exactly one backend: **LAN** (`internal/mesh/mesh.go`). Each node reports a directly-routable `host:port` (the IP of its default outbound interface), and the leader talks to it over plain HTTP. This assumes a single trusted network — or Tailscale/WireGuard running at the host level, outside Opod.

The `Backend` interface (`Name()`, `Address(port)`, `Hostname()`, `Close()`) is the seam for future overlays.

### tsnet (planned — not implemented)

Embedding Tailscale's `tsnet` library so each Opod process is itself a tailnet node is on the roadmap. Why it's attractive:

- NAT traversal works without firewall config
- WireGuard noise protocol = mTLS-equivalent
- Discovery by name (`<node>.<tailnet>.ts.net`)
- Stable IPs across network changes
- Works across NATs, VPNs, Wi-Fi, LTE
- One Go import

The planned boot sequence: the leader creates/reuses a tailnet and generates an auth key; `opod join` passes the key to `tsnet` and dials `leader.<tailnet>.ts.net`; tsnet exposes a `net.Listener` and `Dial(ctx, addr)` that everything sits on top of. None of this exists yet — `go.mod` has no tailscale dependency.

### Alternative backends (planned — not implemented)

Other backends that could implement the same `internal/mesh` interface:

- `tailscale` — embedded tsnet (see above)
- `netbird` — for orgs already on NetBird
- `headscale` — self-hosted Tailscale control server (for air-gapped)

Only `lan` ships today; the backend is not yet configurable.

---

## Storage

### SQLite (default)

- File at `~/.opod/state.db`
- WAL mode for concurrent reads with one writer (set via DSN pragma)
- Driver: `modernc.org/sqlite` — pure Go, no CGO, so cross-compilation stays trivial
- Plain `database/sql` with hand-written queries; no ORM, no sqlx
- Schema is created in code: the DDL lives as a string in `internal/store/sqlite.go` and is applied at `OpenSQLite()` time, followed by idempotent inline column migrations (each checks `PRAGMA table_info` before `ALTER TABLE`) — there is no separate migrations directory

### In memory (managed)

With an in-memory store ([Managed mode](#managed-mode)) the four tables every request reads — `api_keys`, `nodes`,
`model_placements`, `shards` — are Go maps (`internal/store/memory.go`); the other tables stay in an in-memory SQLite
database, which has one connection. The maps are the rows, not a cache of them, so a write is seen by the next request. A
store in a file stays wholly in SQLite, because `opod token revoke` and `opod node drain` write that file from another
process. A pick reads a model's workers as one shared, read-only list (`PlacementStore.Holders`) made again only when a
placement changes or a node comes or goes; each entry holds its node's cell, so a drain or a new address shows in a list
already handed out. `memory_test.go` sends the same random writes to both and compares every read; `BenchmarkLeaderRequests` measures
whole requests by worker count.

### Tables

```
nodes               (id, hostname, os, arch, ram_gb, address, worker_token, bound_key_id, hardware_json,
                     last_heartbeat, state, boot_id, engine_silent_since)
models              (id, catalog_id, source, status, size_bytes, installed_at)
model_placements    (node_id, model_id, status, last_seen, cold)
desired_placements  (node_id, model_id, priority, pinned, created_at)
shards              (id, model_id, gang_id, role, node_id, address, process_id, status, config_json,
                     created_at, last_seen)
api_keys            (id, hash, name, scope, user_id, expires_at, created_at, revoked;
                     quota_daily_tokens, rpm_limit, tpm_limit, allowed_models left on 2026-09-28
                     and are dropped from an older database at open — `runColumnDrops`; the limits a
                     manager delivered later were memory only, and left too)
event_log           (id, ts, type, subject, data)
cache               (key, namespace, value, expires_at)
audit_log           (id, ts, actor, action, target, metadata_json)
```

A streamed answer that ends without the engine's own usage — broken, errored or canceled after tokens reached the
caller — records `completion_tokens` as the content chunks delivered (one token each on llama.cpp and vLLM's default
stream; an estimate where an engine batches tokens) and `prompt_tokens` 0, which only the engine can count.

There is no `usage` table: it left with feature `usage_push` (T32.34) and is dropped from an older database at open
(`runTableDrops`); usage lives in a bounded in-memory queue ("Usage push" below). The columns added
after the first schema (`bound_key_id`, `boot_id`, `engine_silent_since`, `cold`, `gang_id`, the key expiry) arrive through the idempotent column migrations in
`runColumnMigrations`, and removed columns leave through `runColumnDrops`, so an older database is upgraded in place at open time.

### Model files

Not in SQLite. GGUFs downloaded for sharding land in `storage.models_dir` as `<models_dir>/<source.file>`; Ollama-sourced models live wherever Ollama keeps them. The placements table records which nodes can serve which model.

Every Hub pull goes through `internal/fetch`, one step per file: an exclusive lock file, a temp sibling renamed into place once the byte count matches, the sha256 checked when one is known, and a `<file>.opod` marker so `opod cache prune` can reclaim it (and nothing it did not write). A pinned revision lives in `<models_dir>/<repo-slug>@<rev>/`, so two revisions of one repo coexist. `opod cache ls|prune` walk those directories under the same marker and lock rules: a pinned GGUF is an entry of its own (`<repo-slug>@<rev>/<file>`), while a snapshot directory (below) is ONE entry — listed with its total size, removed only under the lock of every file in it with the manifest unlinked first, and left whole if any file in it lacks our marker, is locked by a pull, was used inside `--min-age`, or is named by the keep list (by directory, or by the path of a file inside it). The `--json` shape only grew: `revision`, `snapshot`, `files`.

A GGUF is one file (`opod fetch <repo> <file>`), or several when it is split (`<prefix>-00001-of-0000N.gguf`, gguf-split's naming): naming any part fetches every part beside the others and answers the first part's path, the one llama.cpp is given. `<file>` is its path in the repo, folders included; only the base name reaches the models directory. A safetensors model is a directory, so `opod fetch --snapshot <repo>[@rev]` (feature `fetch_snapshot`) asks the Hub what the repo holds at that revision — one listing call that also carries each file's size and, for LFS files, its sha256 — and makes present what an engine loads: top-level files only (subdirectories such as `original/` or `onnx/` are the model again in another runtime's format), one weight format (safetensors when there is any, PyTorch `.bin`/`.pt` otherwise, never both), `consolidated*.safetensors` dropped when `model*.safetensors` exists, plus configs, tokenizer files, chat templates and the repo's own `.py` modeling code. Each file takes the same step as a GGUF, verified against the digest the Hub declares; an unpinned snapshot goes to `…@main`, never to the top of the cache. `.opod-snapshot.json` (repo, revision, the commit it resolved to, every file with size and digest) is written last, and only a directory whose manifest checks out file by file counts: a vLLM or SGLang worker that finds one for its model at its pinned revision (`OPOD_MODEL_REVISION`) is launched on that directory instead of the repo name, so nothing is pulled inside the launch path. No snapshot, an incomplete one, or one missing a reclaimed shard → the engine pulls for itself as before. When it does and the worker pins a revision, the engine is launched with its own `--revision <rev>` (vLLM and SGLang spell it the same), so a pin is honored with or without a snapshot; a revision that is not a plain sha, tag or branch refuses the launch instead of serving the branch head.

**A Hub that refuses says why, by name** (`internal/fetch/hub.go`). A gated repository answers an anonymous caller 401, and so does a private one and one that does not exist; that reached the operator as `GET <url> → 401 Unauthorized`. Both fetch modes now fail with one of three names, decided on the status and on whether a token was sent (the Hub's `X-Error-Code` is quoted when present and never relied on, because a mirror need not send it): `hub-token-missing` — no `HF_TOKEN` and the Hub wants one; `hub-token-refused` — a token was sent and answered 401, so it is mistyped, expired or revoked; `hub-access-denied` — a token was sent and answered 403, so it is valid and its account was never granted the repository. Each has a different remedy, which is why they do not share a name. The name leads the error `opod fetch` prints and the one a llama.cpp worker returns from a load, so a program that runs the fetch can match on it; a 404 or a 5xx is never named, since neither is about the credential. The token itself is never part of any error or log line.

---

## Protocol adapters

### OpenAI adapter (`internal/api/openai.go`)

- Parses a `/v1/chat/completions` request into `engines.ChatRequest` (see § Internal request shape)
- Streams tokens back as SSE `data: {...}\n\n`

### Other protocol shapes

Rerank, Anthropic Messages and Vertex AI. Anthropic Messages, audio and rerank adapters left core on 2026-09-07 (ADR-022 step 4); `/v1/rerank` came back on 2026-10-06 (ADR-084, amending ADR-022) — one non-streaming POST the engines already serve, where the engine is a scorer and the gateway orders, truncates to `top_n` and attaches the text.

Anthropic Messages came back on 2026-10-19 (ADR-092 §1, `pkg/protocol`, `internal/api/anthropic.go`, `internal/leader/anthropic.go`) as a translator, not an engine path: `POST /v1/messages` becomes a chat request — `system`, text and base64 image blocks, `tool_use` / `tool_result`, `tools`, `tool_choice`, `stop_sequences`, `max_tokens`, `temperature`, `top_p`, `top_k`, `role: "system"` turns, base64 images inside a `tool_result` (moved to the user message after the tool messages), `output_config` (`effort` → `reasoning_effort`, `format` → `response_format`) — and rides the chat route's admission, router and usage row (protocol `anthropic`). The answer is rewritten on the way out: an aggregated answer into a Message, a stream into Anthropic's events as each chunk arrives, an error into Anthropic's envelope. When the request asks for `thinking` (`enabled` or `adaptive`), the engine's `reasoning_content` comes back as `thinking` blocks with an empty `signature`: no engine can sign. The translation is the public, standard-library-only `pkg/protocol` (`MessagesToChat`, `ChatToMessage`, `MessagesStream`), so a gateway in front of a chat-only server can do the same. `/v1/messages/count_tokens` serves the prompt as a one-token generation and answers the engine's own `prompt_tokens`, so it is exact on every engine and counts as a request. `cache_control`, `context_management`, signed `thinking` / `redacted_thinking` blocks of earlier turns (dropped from the history) and unknown top-level fields are accepted and ignored, so Claude Code's requests are served. Server tools (a tool `type` other than `custom`), documents, image URLs, `mcp_servers` and `container` change the answer and cannot be served, so they are refused 400 by name before admission. Audio stays out.

A Vertex AI custom container (2026-10-19, ADR-092 §1, `internal/leader/vertex.go`) is a switch, `OPOD_VERTEX=1`: the leader also serves `POST $AIP_PREDICT_ROUTE` (default `/v1/vertex:predict`) and `GET $AIP_HEALTH_ROUTE` (default `/v1/vertex/health`), the two routes Vertex sends to a container it runs (on `AIP_HTTP_PORT`, 8080 by default, which is the leader's listener). `{"instances": […], "parameters": {…}}` runs each instance as a chat request — `parameters` fill the keys it leaves out — in parallel through the chat route, so admission bounds them, and answers `{"predictions": […]}`, each the chat answer; one failed instance fails the request, naming it in `X-Opod-Vertex-Instance`. A body without `instances` is rawPredict: a chat body passed through, streamed when it asks. Vertex's IAM authenticates the caller first, so these routes take no key; usage rows say protocol `vertex`. Refused 400: a Gemini `contents` body, empty or non-array `instances`, an instance without `messages` or with `stream: true`, more than 16 instances. To run on Vertex, deploy one image that starts a leader with `OPOD_VERTEX=1` and its worker in the same container (`opod up` then `opod join http://127.0.0.1:8080`); nothing in opod deploys to Vertex itself.

Vertex's gRPC `PredictionService` (2026-10-19, T19.5, `internal/leader/grpcvertex.go`) is served on the same port: the listener speaks HTTP/2 beside HTTP/1.1 (h2 by ALPN under TLS, h2c in the clear), and `/google.cloud.aiplatform.v1.PredictionService/*` is grpc-go mounted as a handler with a bytes codec and one generic method handler — no generated Vertex code. `ChatCompletions` and `StreamRawPredict` stream and `RawPredict` answers once; each carries OpenAI JSON in a `google.api.HttpBody`, so a call is re-framed into an internal `POST /v1/chat/completions` served by the leader's own router: keys (the call's `authorization` / `x-api-key` metadata), the stale-auth gate, `/loadz` and the usage row (protocol `grpc-vertex`) are the chat route's. The answer goes back as one JSON `HttpBody`, or one SSE event per `HttpBody`; an HTTP error is its gRPC status (401 Unauthenticated, 429 ResourceExhausted, 503 Unavailable, …). `Predict`, `Explain`, `GenerateContent` and every other method are `Unimplemented`; vLLM's own engine gRPC is not used (engines stay on HTTP).

### Internal request shape

There is no `InferenceRequest` type. The adapter decodes the body into an unexported
`chatRequest` (`internal/api/openai.go`) and converts it to the engine-agnostic
`engines.ChatRequest`, which every driver takes (`internal/engines/types.go`):

```go
type ChatRequest struct {
    Model       string
    Messages    []Message   // Role, Content, Images []string, ToolCalls, ToolCallID
    System      string
    Temperature *float32
    TopP        *float32
    MaxTokens   *int
    Stop        []string
    Stream      bool

    ResponseFormat json.RawMessage             // the caller's, verbatim
    Tools          json.RawMessage             // the caller's, verbatim
    ToolChoice     json.RawMessage             // the caller's, verbatim
    Extra          map[string]json.RawMessage  // every other key of the caller's body
    CacheSalt      string                      // the leader's (Cache isolation)
    KVTransfer     json.RawMessage             // the leader's (prefill/decode handoff)
}
```

**A field the struct does not name is carried in `Extra`** (feature `openai_passthrough`): `seed`, `logprobs`,
`top_k`, `user` and whatever OpenAI adds next reach an OpenAI-wire engine as the caller wrote them; Ollama builds
its own body and ignores them. The reserved keys (`cache_salt`, the KV transfer) are never taken from a caller.
Before that, such a field was dropped silently, and `tools` and
`response_format` went the same way: a client was told a tool had been called (`finish_reason: "tool_calls"`
survived, being `StreamEvent.Reason`) and handed no call, which is the worst shape an API
can take.

**Both are carried now** (2026-10-05). `chatRequest`, `engines.ChatRequest` and
`StreamEvent` widened together, as they always had to: `Tools`, `ToolChoice` and
`ResponseFormat` ride down as `json.RawMessage` — the payload is a schema the CALLER wrote,
and re-encoding it through a struct of ours can only lose what the next OpenAI revision adds
— and `StreamEvent.ToolCalls` carries each `delta.tool_calls` fragment back up whole. A
streaming caller gets the fragments as the engine sent them, which is what the wire defines;
an aggregating caller gets them merged by call index (`engines.ToolCallAccumulator`, shared
by the leader's handler and the worker's so the fiddly loop exists once). `arguments` stays
a string, because only the caller knows the schema they asked for.

**Opod never executes a tool.** It carries the declaration down and the call back up; the
caller runs the function, as with any OpenAI-compatible server.

**The loop, not one exchange.** The call is only half of it: a client appends the assistant
message it just received and a `tool`-role result beside it, so `engines.Message` carries
`ToolCalls` and `ToolCallID` back IN as well. An engine rejects a tool-role message with no
`tool_call_id`, so dropping it turns a correct request into what looks like the caller's
mistake. Four places move together and did: `engines.Message`, the gateway's `chatMessage`
and `toEngineMessages`, `BuildChatBody`, and the worker's own message struct — which was
`[]map[string]string` and would have failed the whole request the moment an array arrived
in it.

**An engine that cannot is refused by name, not answered anyway.** `engines.Unsupported`
(the `ErrUnsupportedRequest` class) is how a driver says "not this field": Ollama's tool
protocol is its own shape — no `tool_choice`, no index, no id, `arguments` an object where
OpenAI has a string — so it refuses `tools` and the caller reads which field and why. A
worker returns that as a `400` in the OpenAI error shape, which the leader relays unchanged
rather than turning into a `502` that reads like our fault.

**The hop that hides a field:** the leader re-serializes every chat through
`openaicompat.BuildChatBody` before it reaches a worker, and the worker decodes into its own
struct. A key that struct does not name rides on in the worker's own `Extra`; a field the
worker must act on is added to its struct (`workerChatRequest`) in the same change as the builder. A catalog entry's
`capabilities: [chat, tools]` describes the model, not this gateway.

Routing overrides travel in their own namespaced bag rather than as top-level fields:
`opod.{fallbacks, num_retries, retry_backoff_ms, sort, cache.namespace}`, each
mirrored by an `X-Opod-*` header for clients that can only set headers (body wins on
conflict). `user` is read for accounting and the sticky pin.

Sticky routing is keyed by the conversation (`X-Opod-Session`, else `user`) and the model, or by
the caller and the model when a request names no conversation (see § Sticky sessions).

LiteLLM is used as a reference for edge cases in protocol translation but we don't ship it; we hand-write the adapters in Go for control and zero-dep deployment.

---

## Router

Given an authenticated `engines.ChatRequest`, the router decides, in this order (`internal/router/pick.go`):

1. Is the model **sharded**? Route to a ready gang's coordinator (`shardCoordinator`) and stop. The ready gangs are ranked by the **same order** as workers in step 5 (`rankCandidates`, `internal/router/rank.go`; T28.8): a gang is counted under its key `shard:<model>:<gang>` (in-flight, slots, pins) and read through its head's node (load sample); equal gangs take turns. So a later turn of a conversation, and a prompt whose lead a gang served, stay on that gang while it has headroom.
2. Is `model` empty or `auto`? `auto` is **this leader's default model** — `router.default_model`, resolved before the router is asked (`internal/api/openai.go`, `internal/leader/dispatch.go`). There are no pools and no prompt heuristics: the vendor routing chain that used to read the request left core with ADR-022.
3. Is the model on the **local** node? Serve it there — lowest latency, no hop.
4. Otherwise take the model's placement rows and filter them **once** through the one live rule (`takingRequests`: takes new work, has an address, not in cooldown), then drop workers this request already found unreachable, then prefill/decode roles, then the revision group a weighted split assigned the request to.
5. Rank what is left by **load** (`loadRank`: in-flight + queue depth + `kvWeight` × KV use + `tokenWeight` × uncached prompt tokens in prefill / 1000 + a slow worker's factor, both below; a saturated worker goes to the back), then let **prefix affinity** (read only when no worker holds a block of the prompt) and the **conversation's pin** (a verified route token, else the session or sticky pin; applied last, so it wins) nudge one worker to the front. This order is one function for workers and gangs (`rankCandidates`), one pass over the candidates; what the router just sent is read once per pick, not per worker. The queue and KV figures are **pulled** (feature `load_pull`, ADR-109): every router process — the leader and every front door — GETs each worker's `/v1/load` every `routing.loadRefreshMs` (500 ms by default, floor 100; more than 32 workers are asked in parts spread over the interval), the worker scrapes its engine at most once per interval whoever asks, a pulled sample older than three intervals is not ranked on (the worker is scored on in-flight alone), and requests sent after a sample was taken count toward the worker's score (`noteSentLocked`, the last 64 within 10 s). A worker that answers 404 or 501 (an older core, an engine with no load) keeps its heartbeat's sample and its 30 s rule, and is asked again after a minute. The heartbeat still carries `load` for `/loadz` and the manager. `internal/leader/loadpull.go`, `internal/agent/loadroute.go`. **A conversation, not a key, owns its pin** (feature `session_routing`, ADR-109): a request names its conversation with `X-Opod-Session` (≤ 128 bytes, kept as a hash), else the OpenAI `user` field, and the pin table is keyed by it (`router/session.go`; a request with neither pins per key, as before). Under `routing.session.signedRoute` a 200 answer carries `X-Opod-Session-Route` — node id, boot id, model, session and expiry, HMAC-signed with the admin token every door already holds — and a door that sees it echoed verifies it and prefers that worker (`leader/session.go`); anything that does not verify is a miss. A pin, a prefix pin or a route never lands a request on a worker or gang that is saturated or has no free slot, judged from that candidate's own rank (a gang's: its head's sample and the gang's slots). **A gang's answer carries a route token too** (T28.8): it names the gang (its model and id — the key is rebuilt, never parsed) and its head's node and boot id, and it is a miss once that head restarted (a new boot id) or the gang's coordinator moved to another worker (ADR-042). A gang headed by the leader itself gets none. Under `routing.session.turnPriority` admission picks, inside the flow DRR visits, the waiter with the highest `min(turns in 120 s, 4) + seconds held / 2` (`turnRank`); classes and the round between flows do not change.
6. Open the HTTP/SSE connection to that worker's engine, stream back through the gateway and account the tokens; a transport failure before the first byte, or a stream that breaks before its first event, re-picks the next worker or gang (`nextworker.go`), and a retriable failure walks the catalog `fallback:` chain.

**A request in prefill can weigh its prompt** (feature `routing_token_weight`, ADR-122 §2, PLAN T28.10; `internal/router/tokenweight.go`). With `routing.tokenWeight` set, each dispatch puts its estimated **uncached** prompt tokens on the target's ledger — prompt bytes ÷ 4 (system prompt, every turn's text and tool calls, the tool list; images left out), or the block index's full blocks × block size when that is more, minus the leading blocks the target worker (a gang: its head) holds on its card or, under `cpu-lower`, its host tier — and the rank adds `tokenWeight × tokens / 1000`. The tokens leave the ledger at the first event the engine sends back (a non-streamed answer: the answer), or when the start fails, breaks, closes empty or its caller leaves: one hold per start, released by every path, at most once. A decode half handed its KV by a prefill worker holds 0; the prefill step holds the whole estimate on the prefill worker. Embeddings and reranks hold nothing. `0` (the default) holds nothing, so the rank is the count of requests, as before.

**A worker slower than its siblings ranks down** (feature `worker_slow`, ADR-122 §4, PLAN T28.12; `internal/router/slow.go`). With `routing.slowFactor` set, the router keeps per (model, worker or gang) the last 20 answers, none older than 2 min, of two figures it measures itself: time to first event per 1,000 uncached prompt tokens (the estimate above, at least 256 tokens; not for a decode half whose prefill ran elsewhere) and the mean gap between text events (at least 2 ms). A worker whose median of either is more than `slowFactor` × the median of its siblings' medians — it and at least one sibling holding 20 fresh samples — adds that ratio to its rank score, as so many requests in flight: never a refusal, never saturation. The judgment runs when an answer is recorded, not per pick. Normal answers bring the median back and end it; a worker passed over is judged on nothing once its samples age out, and is tried again. A model with one worker is never judged. `/loadz` lists the workers ranked down (`slow_workers`: worker, model, factor, metric, samples) and the event stream records `worker.slow` and `worker.slow_cleared` (subject: the node id or gang key; data: model, factor, metric); turning the factor off clears every one. Each router process — the leader and each door — judges what it served.

Recent latency also feeds the p95 check that reorders the *fallback chain* (`router.latency_fallback_p95_seconds`, `internal/router/latency.go`). Network distance is not implemented — there is no topology input in core.

### Sticky sessions

- The pin is keyed by the **conversation and the model** when the request names one (`X-Opod-Session`, else the OpenAI `user` field; `pinKey` in `internal/router/session.go`), else by **`(user_id, model)`** — the authenticated key's user id, or the key's own id when it has no user id (every key a mounted auth snapshot creates; until v0.4.0 those were never pinned). An unauthenticated request (dev mode, `require_keys: false`) that names no conversation is never pinned.
- Bound to the worker that last served that pair for `router.sticky_session_ttl_seconds` (`OPOD_STICKY_SESSION_TTL_SECONDS`). **0 — the default — disables it**; the legacy `router.sticky_sessions` boolean is parsed and superseded. A policy snapshot's `routing.stickyTtlSeconds` overrides it live, with no restart (feature `sticky_ttl_policy`): pins placed afterward expire by it, pins already placed keep their stamped expiry, and 0 gives back the start value. Prefix-affinity pins expire by the same TTL (10 minutes when none is set).
- Soft binding: the pin only reorders the candidates the load scorer already accepted, so a saturated or drained worker loses it and the cache miss is absorbed. `model=auto` is resolved to the default model before the router sees it, so it pins as that model.

### Prefix depth

- Prefix affinity keys a prompt's leading text — each turn as role, a zero byte, content, a zero byte — as a chain
  (`router/load.go`, `prefixKeysOf`): one link per 256 bytes to 4 KiB, each a SHA-256 over the link before it and its
  chunk, then one link at each doubling distance (8, 16, 32 … KiB) and at the cap, each a 64-bit `maphash` over the
  link before it and every byte since (feature `prefix_depth`, PLAN T28.11, ADR-122). The cap is the policy's
  `routing.prefixDepthKiB`: 0 = 256 KiB, 4 = the 4 KiB chain from before, byte for byte, above 1024 read as 1024. A
  match at the deepest common sparse link is within 2× of the true common prefix, which is enough to rank, and a
  served prompt pins at most 22 links at the default, inside the pin table's bound (`prefixPinsMax`). Nothing past the
  cap is read. Keying a 256 KiB prompt costs about 22 µs on an Apple M3 (`BenchmarkPrefixKeyOf256KiB`); SHA-256 over
  the same tail measured 160 µs, which is why the tail uses `maphash` — its keys never leave the process.
- The block index tokenizes as deep: `prefixDepthKiB` × 256 tokens (4 bytes a token; 65,536 at the default), never
  fewer than the 2,048 it asked for before, inside the same 250 ms tokenize budget. Its chain cache is bounded by the
  hashes it holds as well as by entries (`prefixChainCacheHashes`, what 4,096 chains of 2,048 tokens held), so a deep
  chain costs entries, never memory.
- It asks once per shared prefix, not per prompt (PLAN T28.18, `prefixCuts`). Almost every request's last message is
  new, so keying by the whole prompt sent each one to a worker's tokenizer first. A chain is cached per message
  boundary; a prompt that adds under 2 KiB (`prefixTailWorth`, about 500 tokens) to a known one is routed by that one,
  and what is tokenized is the prompt up to its last message, or all of it when that message is long. The last lines'
  own blocks earn no credit. A chat template that refuses a prompt cut there is asked once, then given whole prompts.
- A deeper match pulls traffic toward the worker that holds a long history; only a rank that weighs the prompt tokens
  in flight pushes it back (ADR-122 decision 2), so the two ship together.

### Cache isolation

- Any prefix cache lets one caller's request reuse a prefix another caller computed, and the time to first token shows
  it. The policy file's `routing.cacheIsolation` says whose requests may share (`internal/leader/cachesalt.go`, feature
  `cache_salt`): **`team`** (the default, also for an empty or unknown value — every key of one team shares, teams never
  do, and a key with no `team` in the auth snapshot is its own team), **`key`** (each key alone) or **`none`** (every
  caller shares).
- The leader turns the caller into a salt: 128 bits of HMAC-SHA256 over the team or key id, keyed by the endpoint's
  admin token (`OPOD_ADMIN_TOKEN`; a leader without one draws a key at start). Never the id itself. Every `--role
  gateway` door holds the same token, so a caller is salted alike whichever front took the request.
- The router puts the salt on the request (`ChatRequest.CacheSalt`) and seeds the prefix-affinity chain with it, so a
  pin never draws one team's request to a worker that holds the prefix only under another team's salt. A driver
  sends it as `cache_salt` only when its engine keys its cache by one — vLLM (v0.27.1 and v0.33.0), SGLang (v0.5.21) and
  TensorRT-LLM (1.2.1), read on the pinned images (`Descriptor.CacheSalt`). The leader's hop to a worker carries it
  only when the worker registered such an engine; the worker's own driver decides again.
- `cache_salt` is a reserved chat key: a caller's value never reaches an engine. A request with no key carries no
  salt. llama.cpp, Ollama and MLX take none and share their cache whatever the mode — a manager says so.
- A leader whose own engine is a hosted vendor's API (the vLLM driver pointed at a vendor) needs `cacheIsolation:
  none`: the vendor refuses a `cache_salt` it does not know, and the leader cannot tell a vendor from a vLLM server.
- The block index (`kv_block_events`) is salted the same way (feature `kv_block_salt`, PLAN T28.9, ADR-122). An
  engine publishes the keys it hashed a prompt's first block with beside its tokens: vLLM 0.27.1 in `extra_keys[0]`
  of `BlockStored` (the LoRA name, multimodal keys, the request's `cache_salt` — on block 0 only — and prompt-embedding
  hashes, in that order), SGLang v0.5.21 as its own `cache_salt` field, v0.5.19 as `metadata.cache_salt`. The worker
  seeds its re-hash of a prompt's first block from those keys as published (`kvevents.firstKeys`, one canonical
  encoding: `nodeapi.BlockSeed`), and every later block carries the seed through its parent. The leader seeds the
  request's chain from the keys it can rebuild — the adapter's name for a `<model>:<adapter>` variant of the plan's
  model, then the salt it sent (`blockSeedOf`) — and keys its chain cache by them. So under `prefixBlockWeight` a
  worker is credited only for blocks its engine would share with this caller. A request with no salt and no adapter
  hashes exactly as before (`pkg/nodeapi` pins the old chain). Keys the leader cannot rebuild (an image's hash) make a
  chain it never asks for — a missed credit, never a wrong one — and so does an adapter request on a leader with no
  plan file, which has no base to split the adapter from.

### Catalog fallback chain (failure-based retry)

A catalog entry can declare an ordered list of fallback model IDs:

```yaml
id: qwen3.6-27b
# … other fields …
fallback:
  - qwen3-14b      # try next if 27B can't serve
  - gpt-oss-20b    # last resort
```

The router uses this list **only on failure** — not for load-balancing or capacity tuning. When the primary model can't serve a request, the router transparently retries the next ID in the chain until one succeeds or the chain is exhausted.

**What counts as a failure**:

- Engine connection refused / timeout
- HTTP 5xx from the engine
- An HTTP 4xx from the engine: a prompt over the context goes to `fallback_on_context_length`, a policy refusal to `fallback_on_content_policy` (each falls back to `fallback` when empty), any other to `fallback`. When the chain is exhausted the caller gets the primary's own error and status
- Streaming connection drops before any tokens are delivered
- Model-not-loaded errors when no node has it

**What does not count**:

- A caller that has left or run out of time
- A token-by-token stream that disconnects mid-response (the client already has partial output)
- Validation failures upstream of engine dispatch

**Transparency**:

- The response back to the client carries the **originally requested** `model:` string. The client never learns a fallback was used.
- Each substitution is a `router fallback` warn line on the leader's log (`op`, `primary`, `used`, `err`), a count in `opod_router_fallback_total{op,reason}`, and the span attribute `opod.fallback.used_at`. No `audit_log` row is written.

**Why failure-based, not policy-based**: a chain that fires on policy is a second placer. Which model *should* serve a request is the operator's decision, expressed by what is installed; the router's job is to not fail a request it could still answer. (The one exception is measured, not guessed: `router.latency_fallback_p95_seconds` lets a faster candidate be tried first when the primary's rolling p95 is over the threshold.)

**Implementation**: `chainFor` (`internal/router/fallback_run.go`, with `buildChain` in `router.go`) resolves `[primary, ...fallback]` from the catalog — or from a request's `opod.fallbacks` — and `Chat()` / `Embed()` (`chat.go`, `embed.go`) walk it in order on each retriable error. The chain length is whatever the catalog YAML declares — keep it short (≤ 3 usually) so a single bad request can't cascade through your whole catalog. See `internal/router/router_fallback_test.go` for the test coverage.

---

## Scheduler

Runs on the leader. What ships today in `internal/scheduler`:

| File(s) | What it does |
|---|---|
| `sharding.go` · `placement.go` · `gangs.go` | gang orchestration and teardown, part + coordinator placement, several gangs per model, the `TP × PP` resolver (`Parallelism.resolve`, in `sharding.go`) |
| `vllmray.go` · `vllmexpert.go` · `sglang.go` · `sglang_tied.go` | the other gang backends (§ Four gang backends) and the one SGLang shape refused by name |
| `partlost.go` | ending a create whose worker went away while the gang formed |
| `autoshard.go` | the part-count picker — the only place that reads live per-worker free memory |
| `llamacpp.go` | the single-node `llama-server` bootstrap |
| `hf_download.go` · `gguf_distribute.go` | getting a gang's GGUF to its coordinator's host: fetched there, or uploaded from the leader sha256-verified |
| `move.go` | live model move by overlap (§ Live model move) |
| `adapters.go` | load / drop a LoRA on every worker holding the base |
| `workerclient.go` · `workerengine.go` | the signed client for a worker's API, and what engine a worker registered |

**Who decides what a worker holds.** Mostly the worker: it serves what its own engine has
loaded, and a bare `opod model add <id>` installs on the machine it is run on. The leader
does push, in exactly these cases: `opod model add <id> --node a,b` (pull + warm there),
`model move`, `/admin/v1/models/{id}/load|unload`, the adapter routes, gang formation, and
`planheal` re-forming a gang its mounted plan declares (`internal/leader/planheal.go`,
feature `plan_heal_gangs`). That heal names the parts in the plan's order with the plan's head as the coordinator
when the workers state their place (`OPOD_GANG_PART`: an index, or the node a scheduler-placed rank runs on; feature
`gang_part_place`), and waits until every part has; a positional `tensor_split` over parts with no known place is left
to the manager. `desired_placements` is what
makes a load survive a restart.
What the leader does *not* do is decide **on its own** that capacity should change — no
replica is added, nothing is rebalanced.

The general replication / rebalancing scheduler below is **planned — not implemented**. Goals:

1. Every requested model is loaded on at least 1 node it fits on.
2. Highly-used models get replicas to handle load.
3. Drains complete without dropping requests.

### Placement algorithm (planned — not implemented)

```
for each requested model M, sorted by priority (size desc, requests desc):
  candidates = nodes whose free RAM/VRAM >= M.size + headroom
  if candidates empty:
    if M can be sharded → try llama.cpp RPC across N nodes
    else → mark M as unschedulable, alert
  else:
    pick candidate with most free capacity (binpack=false)
    or least free capacity (binpack=true)
    issue assignment to the worker over HTTP
```

### Drain algorithm (planned — not implemented)

```
mark node as draining (no new sessions routed to it)
for each model M on the node:
  if M has another replica → done
  else → schedule M on another node, wait for ready
wait drain_timeout_s for in-flight requests
remove node from registry
```

### Replication (planned — not implemented)

- `auto` — start with 1 replica; scheduler adds replicas when sustained queue depth > threshold for >5 min
- `always` — every model gets ≥2 replicas if hardware allows
- `never` — exactly 1 replica per model

### Live model move

`opod model move <id> --from <node> --to <node>` (`POST /admin/v1/models/{id}/move`, feature `model_move`): take a whole model that one worker serves and have another worker serve it instead, with no request failing and none waiting for a cold load. Built: the overlap sequence below for non-sharded models (`scheduler.MoveModel`, journalled and served by `internal/leader/modelmove.go`), its admission rules, the timeout that leaves the source serving, and the four mechanisms it stands on. **Not built**, and stated again at the end of this section: KV-cache transfer (so the prefix cache is lost), moving a sharded model, carrying LoRA adapters along, deleting an Ollama source's weights, and resuming a move across a leader restart.

**What "without a cold start" can honestly mean.** Weights are never transferred between engines; the target loads them itself (from its cache or the Hub). What a move can promise is *overlap*: the source keeps serving until the target is proven ready, so no request ever meets a model that is loading.

```
1. admit     the target is a live worker that can hold the model (below); the source holds it
2. load      POST /v1/model/load on the target — the source keeps serving, untouched
3. ready     the target's placement row appears, written by its own heartbeat
4. flip      the router stops choosing the source for this model (new requests → target)
5. drain     in-flight requests on (source, model) run to completion (router.InflightByModel → 0)
6. unload    the source releases the model
```

Steps 2–3 are bounded by a timeout (`ready_timeout_seconds`, 30 minutes by default), and **a timeout leaves the source as it was**: it was never touched, so it is still serving; the move unloads the copy it put on the target (the worker's `/v1/model/unload`; never a copy the target already served before the move) and reports `aborted` with the reason and what serves now. Nothing before step 4 is visible to a client. "Ready" is the target's own word — a row written by its heartbeat, status `ready`, not `cold`, on a node that takes new work — never the load call's answer; a load call that outlives the leader's client timeout is therefore not a failure, the wait is. After step 4 the context that started the move can no longer stop it (a caller that hangs up must not leave the source draining with nobody to finish), and the only irreversible act is step 6, which happens once step 5 has seen zero in flight for (source, model) in the router's own counter (`router.InflightByModel` — no new request-path counter) or its drain timeout has passed (the same `placement.drain_timeout_seconds` the local lifecycle uses, with the same warning). If the source then cannot let go (its worker answers 409, 501 or 502), it is put back in rotation: two workers serving is a state that is true and harmless, a draining row over a model nobody will unload is neither — the move reports `aborted` and says both serve.

**Refused before anything is touched** (`409`, the reason in the message; an unknown model or node is `404`): source and target are the same node; the model is sharded, by its catalog entry or by its shard rows; the source is not a worker, does not hold the model as a serving placement, or serves adapters of it; the target does not take new work (`scheduler.WorkerFor`, the one rule); the target would lose a model to the load (`scheduler.LoadWouldReplace`, below); the target's free memory is below the model's footprint; a move of the same model, or one involving either node, is already running. A target that already serves the model (a second replica) is not loaded again — on a one-model engine a load would restart the very process that serves it — and the move is then flip, drain, unload.

**Journal.** Every step is an event on the leader's stream, subject = the model: `model.move_started`, `model.move_loaded`, `model.move_flipped`, `model.move_drained` (`inflight_left`, `timed_out`), `model.move_finished`, or `model.move_aborted` (`reason`, `state` — what serves now). The route is synchronous and returns the same steps.

**A leader that restarts mid-move abandons it, safely.** Nothing about a running move is persisted except the one mark it may have set, and a leader start lifts every `draining` mark (`liftStaleDrains`). Before the flip the source was never touched. After the flip and before the unload, the source — still holding the model — is simply serving again. In both cases the copy the target loaded stays: it is a second replica, which the router load-balances to like any other; nothing is wrong, the model is resident twice, and the operator may run the move again (the target then "already serves") or unload either side. There is no store-only path for the same reason: it is the leader's router that flips and the leader's counters that say the source is idle.

**What it costs.** The model is resident twice for the overlap — once on each machine. The target must hold it *in addition to* what it already serves: admission uses the same facts as the shard-count picker (`scheduler.WorkerMemoryFacts`, the lifecycle's footprint estimate) and refuses, naming the numbers, when the target's free memory is below the model's footprint. The target also fetches the weights if it does not have them; that time is inside step 2's timeout, not in front of any request.

**What it is not.** No KV-cache transfer. Every conversation that was being served by the source loses its prefix cache: its next turn is recomputed from the prompt on the target (slower first token, same answer). The router's prefix-affinity and sticky pins that point at the source need no clearing: a pin only reorders the workers that can take the request, and after step 4 the source is not among them. It is not a way to move a sharded model (a gang is rebuilt with `opod shard create`), and it does not carry LoRA adapters: a source that serves adapters of the model is refused — drop them (`DELETE /admin/v1/adapters/{name}`), move the base, add them again.

**Per engine**, because "load" and "unload" are different acts on each:

| Worker engine | Step 2 on the target | Step 3's ready signal | Step 6 on the source |
|---|---|---|---|
| vLLM, SGLang, llama.cpp | launches the engine process for this model. These workers serve **exactly one model**: `/v1/model/load` stops whatever is running first, so a target that already serves another model would drop it. The move must refuse such a target | honest: the heartbeat lists the model only once the server answers `/v1/models`, i.e. after the weights are in | stop the supervised engine process; the model leaves the heartbeat and the placement row goes with it |
| Ollama | pull + warm load, synchronous; other models stay resident | the heartbeat lists *installed* models (the row appears once pulled) and, beside them, the *resident* ones: the row stops being `cold` once the weights are in memory. The load call is synchronous and its success says the same | an engine unload frees the memory, but the model stays installed, so the heartbeat keeps listing it and the row stays — as `cold` once the worker reports it out of memory. The move then marks the row `released` (mechanism 4): not routed to, across heartbeats and leader restarts |

**The four mechanisms it stands on** — each small and additive, each with its own feature key:

1. **A worker-side unload — built (feature `worker_unload`).** `POST /v1/model/unload` on the worker, HMAC-signed like `/v1/model/load` and carrying the same source fields minus `file` and `pin` (`{id, ollama_name, repo, path}`), so the worker resolves the engine-native name exactly as the load did. What it does depends on whose process the engine is: an engine the worker launched for the model (`vllm-serve`, `sglang-serve`, `llama-server` — the worker records each launch) is stopped through the supervisor, and the alias, the LoRA launch record and any start-up adapter loader still waiting go with it; an engine that outlives its models is asked through the driver's `Unload` (Ollama; the weights and the alias stay). Answers: `200 {"status":"unloaded","model"}`; `200 {"status":"noop","reason"}` when the model is not resident (idempotent — a second call, or a worker whose one engine serves something else); `409` plain text when a shard part of the model runs there (naming the process ids) or adapters of that base are still held (naming them) — both have their own routes; `501 {"status":"unsupported","engine","reason"}`, the shape `/v1/model/sleep` uses, when the driver cannot unload and the worker did not start the engine; `502` when the engine failed. The leader's half is `scheduler.UnloadFromNode` (a typed `WorkerRefusal` keeps 409/501/502 apart); it writes no placement row — the model leaves the worker's next heartbeat and the row, with any `draining` mark, goes then. The leader's `POST /admin/v1/models/{id}/unload` still acts on the leader's own engine only.
2. **A flip that survives a heartbeat — built (feature `placement_drain`).** A placement whose status is `draining` is invisible to `Placements().GetByModel`, which is how the local lifecycle drains before an eviction; on a worker the mark used to last one heartbeat, because every heartbeat rewrote the node's rows as `ready`. `ReplaceForNode` now carries the mark: inside its one transaction a row that was `draining` stays `draining` while the model is still in the worker's report, and goes with the row when the model leaves it. The heartbeat body is unchanged — a worker reports residency, never routability. The mark is set and lifted with `Placements().SetStatus` (the move's step 4 sets it; no route sets it on its own), and since it now lives in the store rather than in one heartbeat interval, a leader start lifts every mark a previous process left (`liftStaleDrains`) — a restart abandons the move and the source, never unloaded, is simply serving again.
3. **The worker's engine, known to the leader — built (features `worker_engine`, `resident_models`).** A worker registers the canonical id of its engine driver inside the capability document (`hardware_json.Engine`, omitted by a worker that predates it), and each driver's registry descriptor says whether a server of that engine serves one model per process (`engines.SingleModel`: vLLM, SGLang, llama.cpp — yes; Ollama, MLX — no). `scheduler.LoadWouldReplace(node, placements, model)` is the refusal built on both: a load on a one-model engine that already serves another model would stop it, so it is refused **naming both models**; an engine that holds several loses nothing; a worker that did not register its engine, or registered one this binary does not link, gets the blunt rule — refused if it serves anything else. The same change makes an Ollama worker's readiness honest: its heartbeat now says which of its installed models are resident (`resident_models` → `Placement.Cold`, see "Placements"), so "the target's row is `ready` and not cold" means the weights are in memory there, and admission no longer counts installed-but-idle Ollama models as memory in use.
4. **An answer for sources whose engine keeps the weights — built (the standing exclusion, not the delete).** After step 6 an Ollama source still lists the model. The move watches the source's row for a few heartbeats: if it goes (vLLM, SGLang, llama.cpp — the process was the model), nothing more is needed; if it stays and the worker reports it out of memory (`cold`), the row is marked `released` (`store.PlacementReleased`). `ReplaceForNode` carries that mark like `draining`, but only onto a row that is still cold, and a leader start does **not** lift it: it is not tied to a leader process. It ends by itself — a load of the model on that worker, by anyone, makes the row resident and therefore `ready` again; removing the weights removes the row. Every reader treats it as "not served there": the router (`GetByModel` returns `ready` rows only), `/v1/models`, `/loadz`, the per-model capacity check (not a holder), `LoadWouldReplace` and the memory facts (a cold row holds nothing). Deleting the weights — what the design first preferred — is not built: a worker has no delete route, and a move that destroys a download the operator may want back is a worse default than an exclusion that undoes itself. In managed mode the store is in memory, so a leader restart forgets the mark with every other row and the source's installed copy routes again; managed fleets run one-model engines, where the row simply goes.

**Still not built — said plainly.** No KV-cache transfer: the prefix cache is lost and the first turn after a move is slower. Sharded models are refused. Adapters are not carried. An Ollama source's weights are not deleted. A move is not resumed after a leader restart (it is abandoned, above). There is one move at a time per model and per node, and no queue. The route is synchronous: the CLI prints the steps when the move ends, and a manager follows `model.move_*` on the event stream meanwhile. A leader-driven load rides the orchestrator's weights client (`WeightsHTTP`, a 6 h backstop; the caller's context decides when to give up), not its 60 s control client, so a cold target's synchronous pull (Ollama) is no longer cut off at 60 s — `opod model add <id> --node <target>` uses the same client.

---

## Engine drivers

`internal/engines` is the **contract package**: the `Engine` interface, request/stream types, error
classes (`ErrUnreachable` · `ErrUpstream` · `ErrUnloadNotSupported`), shared tracing helpers, and the
**registry**. Each driver is its **own package** under `internal/engines/<name>/` that calls
`engines.Register(engines.Descriptor{...})` from `init` — name, aliases, factory, native-name rule,
start hint. `internal/engines/all` blank-imports every driver and is what `cmd/opod` links; a slim
build imports only the drivers it ships (the `database/sql` driver model). Nothing outside those
packages names a concrete driver type: construct with `engines.New(name, endpoint)` /
`engines.NewWithAuth(...)`, resolve names with `engines.NativeName` / `engines.CatalogID`.
OpenAI-wire engines (vLLM, SGLang, TensorRT-LLM, MLX-LM, llama-server, and Tenstorrent's vLLM build through the vLLM
driver's `tt` aliases) embed `engines/openaicompat.Client` and add only what differs. The interface (from `internal/engines/types.go`):

```go
type Engine interface {
    Name() string
    Endpoint() string
    Health(ctx context.Context) error

    List(ctx context.Context) ([]string, error)
    Pull(ctx context.Context, modelID string, onProgress func(status string, completed, total int64)) error
    Delete(ctx context.Context, modelID string) error

    // Unload drops the model from memory without uninstalling weights.
    // Engines that can't return ErrUnloadNotSupported.
    Unload(ctx context.Context, modelID string) error

    Chat(ctx context.Context, req ChatRequest) (<-chan StreamEvent, error)
}
```

### Implemented drivers

Six, all linked by `internal/engines/all`. `GET /admin/v1/capabilities` reports them as data (feature
`engines`): canonical id, accepted aliases, and the catalog source field each pulls by.

| Driver | id (aliases) | Notes |
|---|---|---|
| **Ollama** | `ollama` | Easiest dev backend, and the only one that keeps several models installed and loads one on request. Driver pulls and serves through its HTTP API (`/api/pull`, `/api/ps`). Default `engine.preferred`. |
| **vLLM** | `vllm` (`tt-openai`, `tenstorrent`, `tt`) | NVIDIA, ROCm and XPU builds, and Tenstorrent's tt-metal server — the wire is identical, so the aliases exist instead of a second driver. The worker launches `vllm serve` with `--tensor-parallel-size`, `--max-model-len`, `--gpu-memory-utilization` from the plan, and `--enable-auto-tool-choice --tool-call-parser` when the model's catalog entry names a parser (`tool_parsers`, T19.25). |
| **SGLang** | `sglang` (`sgl`) | The worker launches `python -m sglang.launch_server`; `engine.sglang_endpoint` / `OPOD_SGLANG_ENDPOINT` default `http://127.0.0.1:30000`. Its own multi-node launcher is a gang backend (below). No sleep mode. |
| **TensorRT-LLM** | `trtllm` (`tensorrt-llm`, `trtllm-serve`) | NVIDIA only, one node. The worker launches `trtllm-serve` on the PyTorch backend; `engine.trtllm_endpoint` / `OPOD_TRTLLM_ENDPOINT` default `http://127.0.0.1:8000`. No sleep mode, no runtime LoRA, images refused by name. |
| **MLX-LM** | `mlx` (`mlx-lm`) | Apple Silicon. Driver proxies to an `mlx_lm.server` started by the operator (`Pull` is a no-op; no unload). |
| **llama.cpp** | `llamacpp` (`llama-cpp`, `llamacpp-rpc`) | Universal fallback. The worker launches `llama-server` with `-m` (or `-hf` for a Hub source), `-c`, `--n-gpu-layers`, `--metrics` and — for a gang — `--rpc`; the driver talks OpenAI to it. |

### Adding a new engine

1. New package `internal/engines/<name>/` implementing `Engine` (embed `openaicompat.Client` if the wire is OpenAI).
2. `engines.Register(engines.Descriptor{Name, Aliases, New, NativeName, StartHint})` in its `init`.
3. One line in `internal/engines/all/all.go`.
4. `conformance_test.go` calling `enginetest.Run` with a fake upstream — the suite checks identity,
   Health/List/Pull, Chat streaming, Embed/Unload/Resident/Loader contracts, error classes, native names.
   Embeddings are implemented once, on the OpenAI-compatible client every wire-compatible driver embeds,
   so llama.cpp, vLLM and MLX gained them together rather than one at a time; the suite checks that a
   driver returns vectors in the caller's order, since a server may answer out of order and only the
   index says where a vector belongs.
5. Capability matching (when does the scheduler pick you?) — TARGET, lives with the vendor registry.

---

## Model registry and puller

### Catalog

YAML files in `pkg/catalog/<id>.yaml` (embedded in the binary since R9.8 — `opod catalog ls|export`):

```yaml
id: qwen3-coder-30b
display_name: Qwen3 Coder 30B
source:
  type: ollama
  ollama_name: qwen3-coder:30b
size_bytes: 19000000000
quant: q4_k_m
context_window: 262144
capabilities: [chat, code, fim, tools]
recommended_engines: [ollama, vllm, mlx, llamacpp]
hardware:
  min_ram_gb: 24
tags: [coding, agent, moe, fast]
license: apache-2.0
```

Loaded into the model registry at startup. Users add via `opod model add qwen3-coder-30b`.

**Where entries come from** (`models.LoadCatalog` → `resolveCatalogDirs`). The catalog embedded in the binary is the base; every override directory that exists is merged over it by id, a later source replacing an earlier one's entry whole: embedded → `/usr/local/share/opod/catalog` → `/usr/share/opod/catalog` → `$OPOD_CATALOG_DIR` → `~/.opod/catalog`. Nothing else is searched — `./catalog` and a `catalog/` beside the executable were candidates only while the bundled set was a directory on disk. `catalog_dir` in `config.yaml` is not part of the merge: a non-empty value reads that one directory alone, without the embedded catalog.

### Signed catalog files

A catalog entry decides which weights are pulled and how an engine is launched, so a directory an operator does not fully control is worth a signature. The scheme is [minisign](https://jedisct1.github.io/minisign/): `minisign -S -m my-model.yaml` writes `my-model.yaml.minisig` beside the file, and the reader (`internal/models/trust.go`, the `github.com/jedisct1/go-minisign` verifier) checks it against **one** public key, `OPOD_CATALOG_PUBKEY` — the base64 line itself, or a file holding it (`minisign.pub`). Both knobs are rows of the environment contract (`config.Env`, side `both`): a worker does not read the catalog to serve — the leader sends it a model's source fields — but the CLI on a worker machine does.

| Configured | A file with a signature | A file without one |
|---|---|---|
| no key | loaded — the signature is not read | loaded |
| `OPOD_CATALOG_PUBKEY` | must verify, **or the load is refused** | loaded |
| + `OPOD_CATALOG_REQUIRE_SIGNED=1` | must verify, or the load is refused | **refused** |

- **A signature that is present and wrong is always a refusal**, never "warn and load": it means the file changed after it was signed or another key signed it, and neither is something to serve from. `OPOD_CATALOG_REQUIRE_SIGNED=1` with no key is a configuration error, refused the same way.
- **Where it runs.** At every catalog load — `opod up` and every CLI command that reads the catalog go through one function (`loadCatalog` → `models.LoadCatalogTrusted`), for every directory in the merge: the share directories, `$OPOD_CATALOG_DIR`, `~/.opod/catalog`, and an explicit `catalog_dir`. A refusal fails the load and names the file, exactly as a YAML that does not parse does; the file is checked before it is decoded. And in `opod model add --file <file>`, against `<file>.minisig`, before anything is planned, saved or pulled; the signature is saved beside the copy in the user catalog (`<id>.yaml.minisig`) so the copy verifies the way the original did. `opod doctor` reports a refusal as what it is and says which policy is in force.
- **The embedded catalog is not subject to it.** It ships inside the binary; whoever trusts the binary trusts it. A directory file that is byte-for-byte the embedded entry of the same name — what `opod catalog export` writes, and what the worker image's entrypoint exports at start — *is* that entry and is not checked. Edit it, or keep an export from an older binary, and it is a directory file like any other.
- **What it is not.** Without `OPOD_CATALOG_REQUIRE_SIGNED=1` this is an integrity check on the files that carry a signature, not a boundary: whoever can write the directory can also delete the `.minisig`. The switch is the boundary. The scheme ids (`hf:`, `ollama:`, `file:`) involve no catalog file and are untouched by it. One key, no rotation set: to rotate, re-sign the files and change the variable together.

### Puller

Three source types (`internal/models/catalog.go`): `ollama`, `huggingface`, `file`. CLI shorthand: `hf:owner/repo[:file.gguf]`, `ollama:name[:tag]`, `file:/abs/path/x.gguf`. There is no `https://`, `s3://`, or `minio://` support.

- `huggingface` sources (GGUFs for sharding) are pulled through `internal/fetch` (`internal/scheduler/hf_download.go` is the leader-side caller, `/v1/process/fetch` the worker's): one exclusive lock per file, a temp sibling renamed into place once the byte count matches, the sha256 checked when one is known, and a `<file>.opod` marker so `opod cache prune` may reclaim it. A pinned revision lands in `<models_dir>/<repo-slug>@<rev>/`. Already-present files are skipped. **An interrupted transfer resumes only when the digest is pinned** (`OPOD_MODEL_SHA256`, `opod fetch --sha256`, or the digest the Hub declares for a snapshot's file): only then can the resumed file be checked. Without one it starts over. A large file is pulled over several connections (`ranges.go`).
- `file` sources are used in place — Opod just verifies the path exists
- A gang's GGUF reaches its coordinator alone: fetched there (`/v1/process/fetch`) or, for a leader-local file, uploaded via `/v1/process/file` + `/v1/process/upload`, sha256-verified and skipped when the worker already has it

---

## Authentication and authorization

### API keys

- Format: `sk-orc-` + 24 random bytes, base64url-encoded (`internal/auth/keys.go`)
- Stored as sha256 hashes — only the hex digest is persisted, never the plaintext
- Scopes: `user`, `admin`, `node` — exactly one scope per key
- Per-key controls: optional expiry (`--ttl` / `--expires-at`). A key minted with `opod token create` carries no limits.
- **No per-key limits.** A key — minted with `opod token create` or delivered in a manager's auth snapshot — is an
  identity: who is calling, with which scope and class, until when. Requests and tokens per minute, quotas and model
  access per key, user or team are the job of the gateway the owner runs in front of an endpoint (LiteLLM, for
  example). Core enforced them twice (before 2026-09-28, and `key_limits` from 2026-10-17) and both times they left:
  a serving runtime that limits only by key cannot limit by user or team, and a gateway does both. Overload is
  handled by request classes (`admission_classes`).
- Revocable at any time

### Key scopes

| Scope | Purpose | TTL |
|---|---|---|
| `user` | Inference keys for `/v1/...` | until revoked or expired |
| `admin` | Cluster admin operations (`/admin/v1/...`) | until revoked or expired |
| `node` | Worker join + register/heartbeat | until revoked or expired |

### Bootstrap and worker auth

- **Admin key bootstrap**: the first `opod up` generates an `admin`-scope key, prints it once to the operator, and saves the plaintext to `~/.opod/admin.key` (mode 0600) so subsequent local CLI calls work without copy-paste.
- **Worker auth**: leader ↔ worker requests are signed with HMAC-SHA256 over `v1\n<METHOD>\n<PATH>\n<ts>` keyed by the per-node worker token (`internal/auth/hmac.go`), with constant-time comparison and a ±5-minute replay window. The signature is the only credential a worker accepts and the token is never sent (T10.24). The body and the query string are not signed and there is no nonce: within the window a captured request's signature can be replayed with another body to the same path by anyone on the network path, so that network must be one you control.
- **Worker identity by certificate** (optional, feature `mtls`): `OPOD_NODE_CERT` + `OPOD_NODE_KEY` on the worker, and `nodeMtls` (`off` | `allow` | `require`) + `nodeCertCa` + `revokedCerts` in the leader's auth snapshot. The node id comes from the verified chain's SPIFFE URI SAN `spiffe://<domain>/opod/node/<id>` — never from a common name, and never from the leaf the client merely offered. `require` gates the two join routes only. See § Worker HTTP server for why.

### Authorization model

- Scope checks via middleware (`auth.RequireScope` / `RequireScopeAny` in `internal/auth/keys.go`) — no role system
- A key has no model allowlist (see "No per-key limits"); a mounted plan limits the gateway to the endpoint's one model

---

## Observability

### Metrics

Declared in `internal/metrics/metrics.go`. Exposed at `/metrics` on the main listener (default `:8080`), and also on the probe listener when `OPOD_PROBE_LISTEN` sets one (below). The endpoint is unauthenticated by design so Prometheus can scrape without a key.

Key series:

- `opod_requests_total{model,protocol,outcome}` — counter
- `opod_request_duration_seconds{model,protocol,outcome}` — histogram
- `opod_time_to_first_token_seconds{model}` — histogram (streamed answers only)
- `opod_request_tokens_total{model,direction}` — counter
- `opod_model_loaded{model,node}` and `opod_node_up{node,hostname}` — gauges, **declared but not set by anything yet**, so neither appears on `/metrics`. Read `GET /admin/v1/nodes` or `opod node ls` instead.

Router subsystem:

- `opod_router_picks_total{path,outcome}` — counter. `path` is one of `local|worker|shard|fallback-to-local`; `outcome` is `ok|none-reachable|store-error|no-workers|all-workers-stale`, or why a worker was passed over: `error|draining|stale-heartbeat|engine-stopped|cooldown`.
- `opod_router_inflight{node}` — gauge. Mirrors the router's per-node in-flight request count.
- `opod_router_fallback_total{op,reason}` — counter. `op` is `chat|embed|rerank`; `reason` is `primary-error|per-request|retry|next-worker|context-length|content-policy`.
- `opod_router_attempt_duration_seconds{model,outcome}` — histogram, **declared but not observed by anything yet**, so it does not appear on `/metrics`.
- `opod_router_cooldowns_active` — gauge. Workers in the circuit breaker's penalty box.
- `opod_router_sticky_hits_total{outcome}` — counter. `hit|miss|expired` for the conversation's or caller's pin.

Prefill/decode handoff (`internal/router/pdhandoff.go`, feature `pd_handoff`; timing T28.13, ADR-122):

- `opod_pd_handoff_total{outcome}` — counter. `split`, `retried`, or why a request was served whole: `short`, `cached`
  and `prefill-busy` are the split rule's (feature `pd_split_rule`, PLAN T16.14). A request is split only when its decode
  worker would have to compute at least `routing.splitMinTokens` of the prompt (default 2,048; 1 = any length; the
  estimate `routing.tokenWeight` uses, which takes held blocks off when `routing.prefixBlockWeight` is set) and a prefill
  worker has fewer than `routing.splitMaxPrefills` prompts in progress (default 4). Both apply live. `pair-failing`: the
  pair's last KV load failed inside a minute, or the decode worker failed two prefill workers' KV in that minute.
- `opod_pd_handoff_seconds{prefill,decode}` — histogram, labeled by the two workers' node ids. The router's own
  figure, so it exists for every engine whose handoff core conducts: the decode call's start to its first streamed
  event — the decode engine pulling the prompt's KV, waiting for a slot and computing its first token. Only a
  **streamed** split that the decode engine served is observed: a non-streamed call's first event is its whole
  answer, and a `retried` request was served whole, so neither is a handoff time and neither is recorded. The series
  are bounded by the endpoint's prefill × decode workers; `metrics.ForgetNode` drops a removed worker's pairs.
- From the engine, per worker (`internal/leader/pdtransfer.go`, re-exported at scrape time from each worker's last
  heartbeat sample, `nodeapi.EngineLoad`): `opod_pd_transfer_bytes_total{node}`, `opod_pd_transfer_seconds_total{node}`
  and `opod_pd_transfers_total{node}` — counters since the engine started (vLLM v0.33.0's NIXL connector:
  the `_sum` / `_count` of `vllm:nixl_bytes_transferred` and `vllm:nixl_xfer_time_seconds`) — and
  `opod_pd_kv_fetch_requests{node,stage}`, a gauge of requests waiting on a remote KV load (`waiting_to_start`,
  `in_progress` = the transfer, `loaded` = KV in place, waiting for the decoder; vLLM's
  `vllm:num_requests_kv_fetch_by_stage`). `rate(bytes) / rate(seconds)` is the worker's transfer speed. vLLM labels
  its transfers by engine, not by peer, so these are the worker's over all its peers — the node that posted the
  transfer, which is the decode worker in NIXL's default pull mode — and a per-pair figure is only the router's
  histogram. **Unknown is absent:** a worker whose engine states none of them (no KV connector, another engine) has
  no series, never a 0. The same fields are on each worker's `load` in `GET /admin/v1/nodes`.

Cache and usage:

- `opod_cache_hits_total{path}` / `opod_cache_misses_total{path}` — the response cache, per endpoint path.
- `opod_usage_queue_bytes`, `opod_usage_queue_records`, `opod_usage_sent_total`, `opod_usage_dropped_total{reason}`,
  `opod_usage_export_errors_total` — the usage push. The admission gate's series are listed under "Admission" at the
  end of this document.

### Traces

OpenTelemetry/OTLP-HTTP. Set `observability.otlp_endpoint` (or `OPOD_OTLP_ENDPOINT`) to a collector URL — empty disables tracing with zero overhead (NoopTracerProvider). A URL path is kept as a prefix: `/v1/traces` is added after it unless it already ends in it (`…/otel` → `…/otel/v1/traces`, none or `/` → `/v1/traces`) — the rule the control plane's own OTLP exporters and Verify follow, so one saved URL reaches the same collector from both. `OPOD_OTLP_HEADERS` (`k=v,k=v`, feature `otlp_headers`) is sent on every trace and log export — a collector's token (`internal/leader/tracing.go` `otlpTarget`); the startup line names the headers, never their values.

Span hierarchy today:

```
http.request                                         (otelhttp on the chi router)
└── router.Chat                                      (request entry; covers full stream)
    ├── router.Chat.attempt (i=0, primary model)
    │   └── ollama.Chat                              (engine driver; covers stream)
    ├── router.Chat.attempt (i=1, fallback model)   (only on retriable failure)
    │   └── ollama.Chat
    └── … further attempts as catalog `fallback:` chain dictates

http.request
└── router.Embed
    └── router.Embed.attempt (i=0)
        └── ollama.Embed                             (when /v1/embeddings)
```

Per-span attributes:
- `router.Chat` / `router.Embed`: `opod.model.requested`, `opod.fallback.chain_length`, `opod.fallback.used_at` (if fallback fired), `opod.model.served`, `opod.stream.events`
- `router.Chat.attempt` / `router.Embed.attempt`: `opod.attempt`, `opod.model.candidate`, `opod.is_fallback`, `opod.engine`, `opod.node_id` (the worker; for a gang, the worker that heads it — the usage row still counts a gang request under `shard:<model>:<gang>`), and — set only while the span records — `opod.gang.id` when the target is a gang's head and `opod.class` (the admission class that ranked the request: `critical` · `standard` · `sheddable`). Serving facts only: no key, user or team is ever put on a span. A gateway in front (LiteLLM) already emits the OTel GenAI span names for its own hop; opod's spans add only what served the request.
- `ollama.Chat`: `opod.engine`, `opod.model`, `opod.engine.endpoint`, `opod.messages`, `http.status_code`, `opod.tokens.prompt`, `opod.tokens.completion`, and `opod.tokens.cached` when the engine reports a prefix-cache count (`usage.prompt_tokens_details.cached_tokens`; a worker passes its engine's count on in its own usage chunk)

vLLM / SGLang / MLX / llamacpp / TensorRT-LLM drivers all carry the same `<driver>.Chat` span shape via the shared `engines.StartChatSpan()` helper in `internal/engines/tracing.go`. W3C `traceparent` propagation is always on (even when export is disabled), so Opod participates correctly when sandwiched between two services that both export upstream.

**The trace goes on into the engine (T32.7).** Every HTTP call an engine driver makes goes through `engines.TraceTransport` — the transport of the shared OpenAI-wire client (`openaicompat`, which is also the leader's client for a worker) and of the ollama driver — so a request made under a span leaves with that span's `traceparent`. On a worker, `engines.ContinueTrace` wraps the API and makes the leader's header the parent of the request's context (a worker exports no spans of its own), so the engine behind it receives the same trace id. It is the header only: no client span, nothing per chunk; an engine started with its own OTLP exporter (vLLM `--otlp-traces-endpoint`) then joins the caller's trace. The leader's own calls carry it the same way (T32.42): a model load or unload and a process call (the orchestrator's two clients), a worker's sleep or resume and the pre-route tokenize (`workerHTTP`), and the external fallback forward. A door (`--role door`) starts no span: its reverse proxy passes the caller's `traceparent` to the endpoint untouched, so the leader behind it continues the caller's trace.

**Sampling (T32.8, feature `trace_sample_ratio`).** `OPOD_TRACE_SAMPLE_RATIO` (0–1; unset = 1, every request) is the share of the traces the leader *starts* that it records, decided by trace id (`TraceIDRatioBased`). It is parent-based: a request that arrives with a `traceparent` follows its caller's decision — a sampled parent is always kept, an unsampled one never — so a trace is never cut in the middle. A value that is not a ratio fails the start with an error that names the variable, even with no collector set. Attributes that cost anything to compute are set only when the span records, so a dropped request pays for none.

### Logs

`slog` to stderr in JSON. Levels: debug, info, warn, error. Request IDs propagated through context.

**OTLP export (feature `otlp_logs`).** With `OPOD_OTLP_LOGS_ENDPOINT` set (a URL or bare `host:port`, the same forms and path rule as the trace endpoint — `/v1/logs` added unless the path ends in it — and the same `OPOD_OTLP_HEADERS`) the leader also sends its own records to a collector over OTLP/HTTP, on the upstream SDK (`otel/sdk/log` + `otlploghttp`, bridged from `slog` by `contrib/bridges/otelslog`) — `internal/leader/logexport.go`. It is a tee, not a redirect: stderr keeps every record it had. `log_level` governs both sides, so a collector never receives what the operator did not ask for. Records carry the same `service.name=opod` / `service.version` resource as the spans. The batch queue holds 2,048 records and emit never waits on the network: a slow or absent collector costs the oldest queued records, never a request, and a bad endpoint is a startup warning rather than a failure. Only the leader process's own records are exported — what an engine writes to its stdout belongs to whatever collects the host's or the pod's logs.

### Dashboards

- `cluster-overview.json` — total RPS, p50/p95/p99 latency, error rate, tokens/s (prompt vs completion); its nodes-up and loaded-models panels are empty until the two gauges above are set
- `per-model.json` — same questions filtered to one model (Grafana template variable picks the model)
- `per-node.json` — per-node fleet view (nodes up, models loaded per node, full inventory); every panel reads those two gauges, so it is empty today

All three bind to whichever Prometheus data source you pick at import time via the `${DS_PROMETHEUS}` variable. No edits required. The series names are those declared in `internal/metrics/metrics.go` — keep them in sync when you add a metric.

---

## Security model

### Network

- Mesh = plain HTTP on a trusted LAN by default. Inter-node requests are authenticated (HMAC-signed) but not encrypted by Opod — run Tailscale/WireGuard at the host level, or keep the fleet on one trusted network. Embedded tsnet (WireGuard in-process) is planned — not implemented.
- **The leader's own listener can speak TLS** (feature `tls_listener`): with `OPOD_TLS_CERT` + `OPOD_TLS_KEY` (`tls_cert` / `tls_key`) the one listener serves the gateway, `/admin/v1`, the probes and the join path over HTTPS — ADR-005's "TLS on the north side", and how a control plane mints a certificate per endpoint. A worker trusts exactly that certificate through `OPOD_LEADER_CA`. A reverse proxy (Caddy, nginx) is still a fine alternative, and is what you want for a public name and rotation you already run.
- `OPOD_PROBE_LISTEN` (feature `probe_port`) serves `/healthz`, `/readyz`, `/loadz` and `/metrics` on a **second, always-plain** listener, so a scraper or an autoscaler reads a number without being handed the leader's CA — and nobody ends up skipping verification to get a scaling signal. Nothing authenticated is routed there and the router is built from scratch, so a new `/admin/v1` route cannot appear on that port by accident.
- `OPOD_PLAIN_LISTEN` (feature `plain_listen`) is the opposite trade: the **whole** API — the main listener's own handler, so `/v1`, `/admin/v1`, the join path and the probes, with the same authentication, admission and usage — on a second listener that is **always plain HTTP**. It is for a load balancer that spreads requests over several leaders and cannot originate TLS to each one's own certificate (a Gateway API `InferencePool` whose members are leaders). Whatever reaches it — prompts, answers, API keys — crosses the network in clear text, so bind it only where the network decides who may connect (a NetworkPolicy, a host firewall); the main listener keeps its certificate for every other caller. A node route that requires a client certificate refuses there, because a plain connection carries none. Unlike the probe port, an address that cannot be bound stops the leader from starting.
- **A worker's identity may be a client certificate** rather than the join token it holds (feature `mtls`): `OPOD_NODE_CERT` / `OPOD_NODE_KEY`, node id read from the SPIFFE URI SAN, mode and CA and revoked serials in the watched auth snapshot. See § Authentication and authorization.
- Leader → worker is HMAC, always, TLS or not.
- Workers must be reachable from the leader on their reported `host:port`.

### Auth

- Per-user API keys, revocable.
- Every caller — a person at the CLI, a client tool, an external manager — authenticates with an API key (no OIDC in core — see § Authentication and authorization).
- Admin keys are separate from user keys, never sent to workers.

### Data

- Request bodies not persisted by default — only metadata (user, model, tokens, latency).
- No full-payload logging: request content is not the runtime's to keep (ADR-072).
- The one path that sends request content out is the policy file's `routing.fallback` — an OpenAI-compatible base URL, with the manager's optional bearer and never the caller's key, used only when the leader has no serving capacity.

### Threat model

| Threat | Mitigation |
|---|---|
| Compromised worker reads other workers' state | Workers have no admin scope; leader↔worker requests are HMAC-signed per node |
| Leaked user key | `opod token revoke`; an expiry (`--ttl` / `--expires-at`) bounds its life |
| Mesh traffic sniffed on host network | North side: give the leader a certificate (`OPOD_TLS_CERT`/`_KEY`, feature `tls_listener`) and its workers the CA (`OPOD_LEADER_CA`). Leader → worker is HMAC-signed but **not encrypted** — that leg is still the trusted-LAN assumption; run WireGuard/Tailscale at the host level, embedded tsnet is planned |
| A leaked join token registers as any node | `mtls` (R9.6): a worker certificate NAMES its node in a SPIFFE SAN, a revoked serial is refused, and `nodeMtls: require` in the auth snapshot makes a tokenless certificate the only way to join. Off by default |
| Compromised leader | Treat leader as trust root; rotate admin keys periodically |
| Jailbroken local model | Not core's: prompt and answer checks belong to the gateway in front of the leader |
| Supply chain (downloaded weights) | SHA-256 checked against a pinned digest (`OPOD_MODEL_SHA256`, `--sha256`) or the one the Hub declares for a snapshot; otherwise only the byte count |
| Supply chain (a catalog file that names the weights) | minisign signatures on directory catalog files, required with `OPOD_CATALOG_REQUIRE_SIGNED=1` ("Signed catalog files"); the embedded catalog ships in the binary |

### Reporting vulnerabilities

`support@opod.io`, or (preferred) a private GitHub Security Advisory — see `SECURITY.md`. 90-day disclosure.

---

## Why each technology was chosen

| Choice | Alternatives considered | Why we picked this |
|---|---|---|
| Go | Rust, Python | Single binary, fast enough, big ecosystem for networking |
| LAN mesh (`tsnet` planned) | libp2p, raw WireGuard, custom | LAN + plain HTTP needs zero deps and works today; tsnet would add NAT traversal + mTLS + discovery in one import when it lands |
| SQLite via `modernc.org/sqlite` (default) | Postgres, etcd, mattn/go-sqlite3 | Embedded, file-backed, no operator; pure Go (no CGO) keeps cross-compilation trivial |
| vLLM / MLX / llama.cpp | Build our own engine | Years of perf work; we'd never catch up |
| Hand-written adapters | LiteLLM as a library | LiteLLM is Python; we want one binary. We use it as a reference. |
| CLI + `/admin/v1`, no UI in the binary | An embedded dashboard (core had one until ADR-022) | One interface to keep true; a console is a product of its own and drives the same routes from outside |
| Chi router | gin, echo, stdlib | Minimal, idiomatic, well-typed |
| Apache 2.0 | MIT, AGPL | Permissive enough for enterprise adoption; patent grant included |

---

## Concurrency model

- The leader has a small fixed set of goroutines: its listeners, the plan, auth and policy file watchers, the load pull, the gang readiness and heal loops, the usage exporter, the cache reaper, desired-placement restore (startup), and per-process supervisor watchers. A worker has the heartbeat loop, its HTTP server and its supervisor.
- Each in-flight request spawns one goroutine in the gateway and one streaming connection to the worker.
- Locks are scoped to single subsystems. There is no global lock.
- All shared state is in SQLite (durable), in the memory tables of a managed leader, or in in-memory maps protected by per-key locks (caches).

Rules of thumb:

- Pass `context.Context` first arg, always
- Never store contexts in structs
- Use channels at boundaries between subsystems; mutexes inside one subsystem
- Avoid `sync.Map` unless profiling shows contention on `map + Mutex`
- Don't spawn goroutines without bounded lifetime — every `go` must respect a context

---

## Project layout

```
opod/
├── README.md                  # user docs
├── QUICKSTART.md              # 3-min new user landing page
├── ARCHITECTURE.md            # this file
├── CHANGELOG.md               # the feature inventory by area, newest notes on top
├── MODELS.md                  # per-model walkthroughs + the picker table
├── LICENSE                    # Apache 2.0
├── SECURITY.md
├── CODE_OF_CONDUCT.md
├── CONTRIBUTING.md            # dev setup, make targets, CLI output rules, PR checklist
├── Makefile                   # dev shortcuts
├── go.mod, go.sum
│
├── .github/workflows/         # CI + Release workflows
├── .goreleaser.yaml           # release config
├── .golangci.yml              # lint config
│
├── cmd/opod/                 # single-binary entrypoint + every subcommand
│   ├── main.go                # dispatch + top-level help
│   ├── help.go                # helpSpec / showHelp / dieHelp / wantsHelp
│   ├── common.go              # adminCall + readLocalAdminKey + shared helpers
│   ├── cmd_{up,down,status,join,doctor,version,update,completion}.go
│   ├── cmd_{node,model,shard,token,config,catalog,fetch,cache,image,batch}.go
│   ├── cmd_{connect,disconnect}.go
│   └── …   (no cmd_usage.go / cmd_audit.go — the query APIs left with ADR-022)
│
├── internal/
│   ├── leader/                # leader HTTP server + admin API + middlewares + plan/auth/policy watchers + the door role (doorrole.go, doorauto.go)
│   ├── gateway/               # the front-door role (`--role gateway`): registry mirror, usage push, spend poll
│   ├── agent/                 # capability detect + heartbeat loop + worker HTTP + process supervisor
│   ├── api/                   # the OpenAI protocol adapter + request overrides, usage recording
│   ├── router/                # model → node dispatch, load-aware pick, gangs, revisions, sticky
│   ├── scheduler/             # gang orchestration (rpc / ray / sglang) + llama-server bootstrap + GGUF distribute + model move
│   ├── mesh/                  # mesh.go — LAN backend (tsnet planned)
│   ├── engines/               # contract (types, errors, registry) + ollama/ vllm/ sglang/ trtllm/ mlx/ llamacpp/ driver pkgs + openaicompat/ + all/ + enginetest/
│   ├── models/                # catalog parser (incl. ShardingSpec), trust (minisign), auto-pick
│   ├── fetch/                 # every Hub pull: lock, temp sibling, digest, marker, snapshots, cache ls/prune
│   ├── store/                 # SQLite backend (api_keys / models / nodes / placements / shards / events / cache / audit)
│   ├── usage/                 # the bounded usage queue and its OTLP exporter (usage_push)
│   ├── batch/                 # `opod batch run`: the offline OpenAI batch client
│   ├── perfgate/              # the leader-cost gate (`make perfgate`)
│   ├── events/                # in-process pub/sub behind the SSE + typed streams
│   ├── auth/                  # API keys (sha256) + scope middleware + HMAC worker auth + node certificates
│   ├── control/               # mutating ops shared by CLI + admin API (connect/disconnect, bootstrap)
│   ├── cache/                 # response cache (memory + SQLite drivers)
│   ├── kvevents/              # engine prefix-cache events → block hashes on the heartbeat (kv_block_events)
│   ├── lifecycle/             # local-engine memory lifecycle (load/evict/pin)
│   ├── httpsafe/              # HTTP client for routing.fallback; its private-address guard is not switched on by any setting today
│   ├── update/                # `opod update`: release lookup, checksum, atomic binary swap
│   ├── config/                # YAML + env loader (config.go) + the process-environment contract (env.go)
│   └── metrics/               # Prometheus declarations
│
├── images/                    # one Dockerfile dir per image + build.sh (local lane) + entrypoint.sh
│   ├── images.yaml            # the images as data: engine, vendor, arch, weights, gang, proven, node requirements
│   └── images.go, recommend.go  # package images: embeds the manifest; `opod image ls | show | recommend` prints it
│
├── (catalog lives in pkg/catalog — embedded, one copy for the leader and the control plane)
│   ├── llama-3.2-1b.yaml
│   ├── llama-3.2-3b.yaml
│   ├── llama-3.3-70b-sharded.yaml
│   ├── qwen-coder-{7b,14b,32b}.yaml
│   └── … (see pkg/catalog/README.md)
├── pkg/{adminapi,nodeapi}/     # the /admin/v1 and worker wire types
├── pkg/protocol/              # Anthropic Messages ↔ OpenAI chat translation (standard library only; /v1/messages uses it)
│
└── installer/
    ├── install.sh             # the curl | sh script
    └── homebrew/opod.rb      # tap formula template (publishing disabled until tap repo exists)
```

### Naming conventions

- Packages: short, lowercase, no underscores (`httpsafe`, not `http_safe`)
- Files: lowercase; `cmd_<name>.go` for a subcommand, `_test.go` for tests
- Tests: same file with `_test.go` suffix
- Exported types: PascalCase, exported funcs: PascalCase
- Errors: `errFoo` for sentinel, `ErrFoo` if exported
- Context is always the first arg; never store contexts in structs

---

## Coding conventions

- **Error handling**: wrap with `fmt.Errorf("operation: %w", err)`. Never swallow.
- **Logging**: `slog` only. Levels: debug (verbose), info (user-relevant), warn (degraded), error (request failed).
- **Tests**: table-driven where it fits. No mocks for stdlib. Use real SQLite (in-memory or temp file) and `httptest.Server` for HTTP.
- **HTTP**: handlers are thin; logic lives in services. Handlers do parse → call → respond.
- **Concurrency**: prefer channels at boundaries; use mutexes for small protected state.
- **No `init()` functions** except for package-level registry registration.
- **No global mutable state** beyond metrics and the driver registries.
- **Generics**: only where a type-safe alternative is impossible.
- **File length**: aim under 600 lines; `.golangci.yml` gates function size and complexity.

---

## Build from source

### Prerequisites

- Go 1.27+
- Optional: NVIDIA Container Toolkit (for vLLM workers)

### Build

```bash
git clone https://github.com/opod-io/opod-core
cd opod-core

# Build the binary — one static executable, nothing else to bundle
go build -o opod ./cmd/opod

# Smoke test
./opod version
./opod doctor
./opod up
```

### Cross-compile

```bash
GOOS=linux   GOARCH=amd64 go build -o dist/opod-linux-amd64   ./cmd/opod
GOOS=linux   GOARCH=arm64 go build -o dist/opod-linux-arm64   ./cmd/opod
GOOS=darwin  GOARCH=arm64 go build -o dist/opod-darwin-arm64  ./cmd/opod
GOOS=darwin  GOARCH=amd64 go build -o dist/opod-darwin-amd64  ./cmd/opod
```

### Release

Tag-driven via GoReleaser:

```bash
git tag v0.x.y
git push --tags        # CI builds binaries, publishes checksums + tarballs to GH Releases
```

A push to `main` with a `feat:` or `fix:` commit since the last tag cuts the next tag by itself (`auto-release.yml`).

---

## Getting started as a contributor

### Your first 30 minutes

```bash
git clone https://github.com/opod-io/opod-core
cd opod-core
make check             # lint + test + build (this is what CI runs)
./opod up             # boots a single-node leader against local Ollama
```

You only need Go 1.27+; a working Ollama install lets the leader serve a model itself (`brew install --cask ollama` on macOS, or `curl -fsSL https://ollama.com/install.sh | sh` on Linux). No Docker, no Python, no Node.

The first `opod up` will:

1. Bootstrap `~/.opod/state.db` (SQLite)
2. Print an admin API key to stdout — copy it; it's shown only once
3. Auto-pick a default model based on hardware (`opod model search` for the list); it is pulled only with `OPOD_PULL_DEFAULT_MODEL=1`
4. Start serving on `http://localhost:8080` (OpenAI API, `/v1/messages`, `/admin/v1`)

From there: edit code → `make build` → restart `./opod up` → done.

### Make targets

The Makefile is intentionally tiny — every target maps to a single `go` invocation. Run any of these from the repo root:

| Target | What it runs |
|---|---|
| `make build` (default) | `go build -trimpath -o opod ./cmd/opod` |
| `make test` | `go test ./...` |
| `make lint` | `go vet ./...`, then `golangci-lint run ./...` with this repo's `.golangci.yml` when the binary is on PATH or in `GOPATH/bin` (CI always runs it) |
| `make fmt-check` | fails when any file is not `gofmt -s` clean, and prints the list |
| `make check` | lint + test + build, in that order. **This is what every PR must pass.** |
| `make integration` | `fmt-check` + lint + test + build, then a binary smoke (`version`, `help`, `connect --list`, `model search`) and the drift tests. The pre-push check, ~10 s warm |
| `make perfgate` | the leader-cost gate CI runs on every PR (`internal/perfgate`), ~2 min |
| `make run` | `make build && ./opod up` |
| `make tidy` | `go mod tidy` |
| `make clean` | remove the `opod` binary and `data/`, `.opod/` working dirs |

There is no `make dev` or `make test-e2e` — a hot-reload-free Go binary with no front end needs neither. End-to-end tests run inline as `go test ./...` (look for `_test.go` files that spin up an `httptest.Server`); `scripts/single-node-e2e.sh` and `scripts/two-node-smoke.sh` drive a real binary.

### Finding your way around

Start with these files in order. Each top-of-file comment explains what the package owns.

1. `cmd/opod/main.go` — switch statement over subcommand verbs
2. `cmd/opod/cmd_*.go` — one file per CLI subcommand; each parses flags, calls a package and prints: model install/search → `internal/models` (`Install`, `Search`, `PersistUserCatalogEntry`), boot steps → `internal/control/bootstrap.go`, self-update → `internal/update`
3. `internal/leader/server.go` — leader HTTP server (chi router); wires data-plane + admin routes
4. `internal/api/openai.go` — OpenAI protocol adapter (`/v1/chat/completions`, `/v1/models`; `/v1/embeddings` in `embeddings.go`, `/v1/rerank` in `rerank.go`, `/v1/messages` in `anthropic.go`)
5. `internal/leader/contract.go` — the frozen `/admin/v1` surface, the feature keys and the environment contract: what an external manager may rely on
6. `internal/config/env.go` — every environment variable a manager may set, as a table with the side that reads it
7. `internal/control/` — the mutating operations the CLI and admin HTTP share (today connect/disconnect and the boot steps; see § Implemented examples for what has not moved there yet)
8. `internal/router/pick.go` — picks the backing engine per request (gang → local → live workers → fallback); `chat.go` / `embed.go` are the entry points and the fallback walk
9. `internal/scheduler/sharding.go` — orchestrates gangs (`vllmray.go`, `vllmexpert.go` and `sglang.go` are the other backends)
10. `internal/engines/types.go` — `Engine` interface; `registry.go` — `Register`/`New`/`NativeName`/`CatalogID`; `internal/engines/{ollama,vllm,sglang,trtllm,mlx,llamacpp}/` are the drivers; `all/` links them
11. `internal/agent/loop.go` — worker register + heartbeat loop; `internal/agent/server.go` is the worker HTTP server
12. `internal/store/sqlite.go` — schema, migrations, query helpers

### Common contributor tasks

| Task | Touch these files |
|---|---|
| Add a new inference engine | `internal/engines/<name>/` (implement `Engine`, `engines.Register` in `init`), one line in `internal/engines/all`, `enginetest.Run` conformance test |
| Add a new model to the catalog | `pkg/catalog/<id>.yaml` — see `pkg/catalog/README.md` for the schema |
| Add a new CLI subcommand | `cmd/opod/cmd_<name>.go` + add a case in `cmd/opod/main.go`; the operation itself is one function in the package that owns it |
| Add a new admin HTTP endpoint | a handler in `internal/leader/`, wired in `server.go` inside the `/admin/v1` group; it calls the function the CLI calls |
| Add a metric | declare in `internal/metrics/metrics.go`, increment at the relevant call site |
| Add a config field | extend the `Config` struct in `internal/config/config.go`, add a default in `Default()`, optionally read an env var in `applyEnv()`, document in [README.md → Full reference](README.md#full-reference) |

### Submitting a PR

1. Open a discussion or issue first if the change is non-trivial.
2. Branch from `main`: `feat/<short-name>` or `fix/<short-name>`.
3. One change per PR.
4. Update tests + docs in the same PR (no follow-up "I'll fix docs later" PRs).
5. `make check` must pass locally.
6. If the change adds or modifies a CLI surface, the README CLI reference must be updated.
7. If the change adds a config field, the README "Full reference" must include it.

### Communication

- **GitHub Discussions** — design questions, RFCs, "is this a bug?"
- **GitHub Issues** — confirmed bugs, concrete feature requests
- **Maintainer** — [Hadi Honarvar Nazari](https://www.linkedin.com/in/hadi-honarvar-nazari/) (`support@opod.io`)

---

## How to extend Opod

### Add a new inference engine

1. Read `internal/engines/mlx/mlx.go` (OpenAI wire, ~60 LOC on top of `openaicompat`) or `internal/engines/ollama/ollama.go` (own protocol) as the example.
2. Implement the `Engine` interface (`internal/engines/types.go`) in `internal/engines/<name>/`. The interface today: `Name()`, `Endpoint()`, `Health(ctx)`, `List(ctx)`, `Pull(ctx, …)`, `Delete(ctx, …)`, `Unload(ctx, …)`, `Chat(ctx, req)`. Optional capabilities (`Embed(ctx, req)`, and the `ResidentLister`/`Loader` interfaces) are implemented separately by drivers that support them. Wrap failures with `engines.Unreachable` / `engines.Upstream` so callers classify with `errors.Is`.
3. Register from `init` with `engines.Register(engines.Descriptor{...})` and add the package to `internal/engines/all`. `NativeName` in the descriptor is the one place that knows which catalog field your engine pulls by.
4. Add `conformance_test.go` calling `enginetest.Run` against a fake HTTP server — don't require a real GPU in CI. Every driver passes the same table.
5. Document any required system binaries in [README.md → Installation](README.md#installation) and in [docs/ENGINES.md](docs/ENGINES.md).

### Add a new client protocol

> Read this first: **core has one request path, OpenAI chat** (ADR-022). A second wire shape belongs in a shim in
> front of the gateway; Anthropic Messages and Vertex came back by an amendment (ADR-092) and only as translators
> onto that path. The steps below are for a shape that is genuinely part of the OpenAI surface (say
> `/v1/completions`, which is not served today).

1. Read `internal/api/openai.go` as the simplest example.
2. Translate to and from the engine-agnostic `engines.ChatRequest` / `StreamEvent` — never engine-specific shapes, or every driver has to learn the new protocol.
3. Wire the routes in `internal/leader/server.go` (look for `r.Post("/chat/completions", …)` in the `/v1` group and follow the pattern; the middleware chain above it is what enforces keys, body caps and load accounting).
4. Document in [README.md → Supported clients](README.md#supported-clients) and in [README.md → API reference](README.md#api-reference).

### Add a new mesh backend

E.g. swapping LAN for Tailscale tsnet:

1. Read `internal/mesh/mesh.go` — the `Backend` interface and the existing LAN implementation.
2. Create `internal/mesh/tailscale.go` (or similar) implementing the `Backend` interface.
3. Surface a `mesh.backend` field in `internal/config/config.go` and switch on it where the worker resolves its address (`mesh.NewLAN()` in `cmd/opod/cmd_join.go`).
4. Note the "Not yet configurable" disclaimer in the README will need updating.

### Add a new storage backend

1. Read `internal/store/sqlite.go` for the table layout and the `Store` interface.
2. Create `internal/store/<name>.go` implementing the same interface (e.g. `postgres.go` for HA).
3. Add a migration runner for the new backend (SQLite uses inline, idempotent column migrations applied at open time).
4. Add a `storage.type` switch where the store is opened (today `store.OpenSQLite` is called directly).

### Add a new model to the catalog

Add `pkg/catalog/<id>.yaml` (embedded into the binary; an operator can also drop a file in `~/.opod/catalog` or `OPOD_CATALOG_DIR` to add or override one at runtime). A dropped-in file can carry a minisign signature — see "Signed catalog files". See [`pkg/catalog/README.md`](pkg/catalog/README.md) for the schema and required fields.

## Stable admin surface (v1)

`internal/leader/contract.go` freezes the routes an external manager may rely on. As of 2026-12-16 the
list is:

- **probes** — `GET /healthz`, `/readyz`, `/loadz`, `/metrics`
- **gateway** — `GET /v1/models`, `POST /v1/chat/completions`, `/v1/rerank`, `/v1/messages`,
  `/v1/messages/count_tokens`
- **worker protocol** — `POST /admin/v1/nodes/register`, `/admin/v1/nodes/heartbeat`, `/admin/v1/nodes/kv-blocks`
- **manager** — `GET /admin/v1/version`, `/capabilities`, `/nodes`, `/models`, `/shards`,
  `/events/stream`, `/prefix-blocks`; `POST /admin/v1/nodes/{id}/sleep|resume|drain|undrain`,
  `/models/{id}/load`, `/models/{id}/move`, `/adapters`, `/healthcheck`, `/shards/create`;
  `DELETE /admin/v1/adapters/{name}`, `/shards/{model_id}`, `/shards/{model_id}/{gang_id}`

The list is additive-only — a route on it is never removed, renamed or given another method (one exception, by decision: `GET /admin/v1/usage/stream` left with feature `usage_stream` when the usage table did, T32.34; `TestLeaderContract` holds the retired key absent), and its
response shape only gains fields. `GET /admin/v1/capabilities` serves it together with the **feature
keys** (`opod version --features` prints them) a manager may probe for instead of sniffing behavior, and `TestLeaderContract` walks the real router
so a change that drops one of these routes fails `go test`. Everything else under `/admin/v1` — and
`GET /gatewayz`, which is deliberately not frozen — may change between releases.

Rather than restate the key list here and let it rot, read it: `curl -s -H "Authorization: Bearer $KEY"
localhost:8080/admin/v1/capabilities | jq .features`. Each key is commented at its declaration with what it
promises; the ones a manager most often gates on are `plan_file`, `auth_file`, `policy_file`,
`events_stream`, `usage_push`, `loadz`, `load_signals`, `gang_load`, `probe_port`, `probe_header`, `plain_listen`,
`engine_liveness`, `worker_goodbye`, `worker_sleep`, `request_wake`, `kv_block_events`, `node_drain`, `placement_drain`, `model_move`,
`shards`, `shard_head`, `shard_groups`, `shard_sglang`, `shard_expert`, `plan_heal_gangs`, `shard_create_error_codes`, `shard_heal_failed_event`, `gateway_spend`, `mtls`,
`tls_listener`, `self_load`, `fetch_snapshot`, `cache_prune` and `ttft`.

The wire types of this surface — `Load`, the usage and lifecycle stream batches, the auth and policy
snapshot documents, `Route`/`Version`/`Capabilities` — live in
`github.com/opod-io/opod-core/pkg/adminapi` (stdlib only; they moved in from the retired opod-sdk module, T9.50). The leader marshals those exact structs,
so a manager imports the package instead of mirroring it; a field changed there is a field changed on the wire.

`capabilities` also lists the **engine drivers linked into the binary** (feature `engines`):
`engines: [{id, aliases, native}]` — the canonical name (`llamacpp`, `mlx`, `ollama`, `sglang`, `trtllm`, `vllm`), the
other spellings the registry accepts for it, and the catalog source field the driver pulls and serves a
model by (`ollama_name`, `repo`, `path`, or `id`), reported by probing the driver's own `NativeName` rule
rather than restating it. A manager that offers engines by name checks its list against this one, so a
dropped or renamed driver is a failed comparison and not a worker that dies at launch. Engine ids and
aliases are additive-only like the routes; `TestLeaderContract` pins the published ones. The type is
core-local (`leader.EngineInfo`, `internal/leader/contract.go`), not on `adminapi.Capabilities`.

Mechanisms a manager drives through this surface:

- **Load signals** (`load_signals`): a worker engine that implements `engines.LoadReporter` (vLLM, SGLang and
  llama.cpp scrape their own `/metrics`) sends `{kv_used_pct, queue_depth, tokens_per_s, prefix_hit_pct}`
  with every heartbeat; `/loadz` aggregates the ALIVE workers of the plan model (max KV, Σ queue, Σ tok/s,
  prefix hits ÷ queries, `workers`, `reporting`); a sample older than 30 s stops reporting. `workers` counts only
  workers that can take a NEW request for the plan's model — the node takes new work (the one rule) and holds
  a routable placement of it — so a drained, lost, sleeping or still-loading worker is neither capacity nor pressure.
  A **gang** is counted the same way through its parts, and its PRESSURE comes from one place (`gang_load`): a gang's parts
  are rpc-servers — they hold weights and multiply matrices, run no engine, and have no queue, KV cache or notion of a
  request — so the leader scrapes the gang's **coordinator**, the process that has all three, through the driver the
  router dials it with. It is cached for the heartbeat cadence, because `/loadz` is unauthenticated and its poll rate must
  not become the coordinator's scrape rate. One sample speaks for the whole gang, so `reporting` counts it once and the
  mean prefix-hit rate is over samples, not workers. Before it, a sharded endpoint reported `kv_used_pct 0` and
  `queue_depth 0` however loaded it was (measured on the design-partner cell, 2026-09-20).
- **KV read-back** (`kv_readback`, T23.2): the same sample carries what the engine says it BUILT, each from its own
  report and absent when it does not say — `kv_capacity_tokens` (vLLM: `num_gpu_blocks × block_size` from the labels of
  `vllm:cache_config_info`, summed over data-parallel engines; SGLang: `sglang:max_total_num_tokens`, else
  `/server_info`'s `max_total_num_tokens`; llama.cpp: `/props` `default_generation_settings.n_ctx` — one slot's context —
  times `total_slots` for partitioned slots, alone for a unified pool, which the launching worker tells the driver
  through `engines.KVLayoutSetter` because `/props` does not say), `kv_used_tokens` (SGLang), `preemptions_total`
  (vLLM's preemptions, SGLang's retractions) and `evictions_total` (no engine counts it yet). `GET /admin/v1/nodes`
  carries each worker's fresh sample as `load`; `/loadz` sums each field over the samples that state it (a gang's
  coordinator holds the whole gang's pool). vLLM's slot count is the `--max-num-seqs` the worker launched it with —
  vLLM publishes none. An expert-parallel gang's per-rank figures are summed by vLLM's rank 0 and are not yet
  confirmed on hardware.
- **Engine TTFT** (`engine_ttft`, T24.25; `internal/engines/histogram.go`): the same sample carries
  `engine_ttft_p50_ms`, the engine's OWN median time to first token over about the last minute, from its histogram
  (vLLM `vllm:time_to_first_token_seconds`, SGLang `sglang:time_to_first_token_seconds`): the driver keeps snapshots
  of the cumulative buckets and takes `histogram_quantile(0.5)` over the difference from the one about a minute old.
  Absent on the first scrape, after an engine restart, in a minute that served nothing, and always for llama.cpp,
  which publishes no such histogram. `/loadz` carries the median over the samples that state it, so `ttft_p50_ms`
  minus it is what the leader and the network add.
- **Memory translation** (`card_mib`, T23.3, `internal/agent/memfraction.go`): a worker's VRAM budget
  (`OPOD_VRAM_BUDGET_GB`) becomes the engine's own fraction by one rule per engine — vLLM `--gpu-memory-utilization`,
  SGLang `--mem-fraction-static` — dividing the budget less the engine's overhead by the card's size. The size is the
  manager's `OPOD_CARD_MIB` when set, else `nvidia-smi`'s; with neither (an AMD or Intel host without it) the engine
  keeps its default. The overheads live in one table (`memKnobs`, 768 MiB for both today) until the read-back above
  measures each engine's. llama.cpp takes no fraction, and TensorRT-LLM's fraction is of the memory left after the
  weights, which the worker cannot size at launch — it stays the plan's flag.
- **Tool-call parsers** (`tool_parsers`, T19.25, `internal/agent/toolparser.go`): vLLM and SGLang return a tool call as
  text unless started with a parser. A worker's launch and the gang backends add the parser the model's catalog entry
  names for the engine (`tool_parser`, only on a `tools` model) — vLLM `--enable-auto-tool-choice --tool-call-parser`,
  SGLang `--tool-call-parser`, TensorRT-LLM `--tool_parser` (T27.8) — unless the plan's `extra` already names one. A
  model whose entry names none (or a model served by a scheme id, with no entry) starts with none, and then the worker
  that launched it **refuses a request carrying `tools`** with a 400 `unsupported_request` that names `tools` and the
  flag to set, instead of relaying a 200 whose tool call is plain text; `tool_choice: "none"` is relayed. A gang's
  engines are started by the leader, so its head relays as before.
- **Disk KV tier** (`kv_tier_fs`, T26.9, `internal/agent/engineflags.go`, `internal/fetch/kvtier.go`): the engine
  flag `kv_tier_fs=<absolute dir>` puts vLLM's `fs` secondary tier (`TieringOffloadingSpec`, read on 0.27.1 and the pinned 0.33.0)
  below the host tier the plan's `extra` already carries (`--kv-offloading-size N`). The worker adds one
  `--kv-transfer-config` JSON — `OffloadingConnector`, the host tier as the CPU primary (`cpu_bytes_to_use`), and
  `secondary_tiers: [{type: fs, root_dir}]` — because a list of objects cannot ride `extra`, which keeps plain tokens
  only; vLLM merges `--kv-offloading-size` into the same config, so it stays one connector. `PYTHONHASHSEED` is
  exported (0 unless set) so processes sharing the directory hash one prefix to one file. Without a host tier, with
  another offloading backend, or beside the plan's own `--kv-transfer-config` the flag is ignored. vLLM's fs tier has
  no capacity and no eviction, so `opod cache kv-prune` bounds the directory: oldest blocks first to 90% of
  `--max-gb`, crashed writes (`*.tmp`) after 10 minutes, only the tier's own files; `--max-gb 0` empties it but for
  the `--keep` entries. Whoever names the directory runs it, beside the engine (`--every`) and after the engine is gone.
  `--every` is the idle period only: a pass that trimmed the tier or found it grown is followed after 1 s, because the
  fs tier has no backpressure and a burst outruns any fixed period (T26.20: ≈120 MB/s took a 4 GiB tier to 2× its cap
  under a 10 s one). A pass also trims ahead of the growth it measured since the previous one (held to half the cap), and lists up to 32 directories at once: on a network filesystem every listing and stat is a round trip, and vLLM puts almost every block in a hash-named directory of its own, so a sequential walk took 3.7 s for 3,362 blocks on NFS and two writers took a 1 GiB tier to 2.28 GiB (T26.24). While idle the loop reads the volume's free space every 1 s (one statfs) and passes at once when it has dropped by a twentieth of the cap: the measured growth guards only a burst already seen, and a burst that started right after an idle pass took a 0.85 GiB tier to 1.07 GiB in the 10 s before the next one (T26.24, 2026-11-15). A drop that another writer on the volume caused only brings a pass forward. Each pass reports `walkMs` and `removeMs`.
- **TensorRT-LLM structured output** (T27.8, `internal/agent/launchers.go`): guided decoding has no flag on
  trtllm-serve 1.2.1, only the options file, so every TensorRT-LLM launch names one `--config` that sets
  `guided_decoding_backend: xgrammar`, merged with the file the plan's `extra` names (the control plane's KV tier)
  unless that file already chooses a backend. Release 1.2.1 also reads an OpenAI `json_schema` `response_format` as if
  the `{name, schema}` wrapper were the schema, which constrains nothing, so the driver sends the engine's own
  `{"type": "json", "schema": …}` instead (`internal/engines/trtllm`).
- **Usage push** (`usage_push`, T32.34): the leader keeps no usage table. A finished request — the leader's own, or
  one a front door pushed — is encoded once, compactly (values and field numbers, about 92 B; with its queue slot
  about 132 B), into a queue capped by bytes (`OPOD_USAGE_QUEUE_MB`, default 64 MiB ≈ 440 000 records; measured heap
  70 MiB at the cap). An exporter (`internal/usage`, our own small OTLP/HTTP client, not the SDK's batch processor,
  which frees a record before the receiver has it) turns the oldest ≤ 1 MiB into one `ExportLogsServiceRequest`
  (event `opod.usage`, names in `pkg/adminapi/usagelog.go`) and frees it only on a 2xx. A 400 or a partial
  success's rejected records are permanent per OTLP: freed and counted `rejected`. A 5xx, 429, 401, 403 or a network
  error frees nothing and backs off from 1 s to 30 s under the server's context. Past the cap the oldest record goes
  (`opod_usage_dropped_total{reason="full"}`). The key a receiver dedupes on is (`opod.leader.boot`,
  `opod.usage.seq`): the process start and a sequence from 1 per boot. A restart loses what was queued — counted
  by the receiver as a gap in the sequence of the old boot. The lifecycle manager's LRU order reads the queue's
  last-used map (it read `MAX(ts)` over the table), so it starts empty at boot.
  A record also names its operation (`gen_ai.operation.name`: chat · embeddings · rerank), the prompt tokens the
  engine's prefix cache served (`gen_ai.usage.cache_read.input_tokens`, from `prompt_tokens_details.cached_tokens`;
  0 = not reported) and the admission class that ranked it (`opod.request.class`, noted by the gate on the request's
  route trace whenever the policy has classes; T32.47).
- **Gateway spend** (`gateway_spend`, T11.1 slice 1, ADR-063): the leader is one BRAIN behind several front DOORS.
  `POST /admin/v1/usage/push` takes usage rows a copied front recorded — at-least-once, and a retry after a
  response the gateway never saw must not bill twice: a door numbers its batches (`batch`, rising) and repeats an
  unanswered one unchanged, so the leader knows a repeat by one number per door, however late it comes. Each row also
  carries an id the **gateway** mints, checked against the last 20,000. A door sends a full batch (500 rows) as soon as
  it has one and the rest every 5 s; a batch the leader cannot read (400, 413) is dropped and counted. `GET /admin/v1/spend` serves `{ts, doors, gateways, lag_bound_ms}`: the doors the
  leader has actually heard from (45 s of silence and a door stops counting, deliberately longer than the 10 s poll;
  with no gateway at all there is one door — the leader's own) and the 10 s lag bound, published in the snapshot
  itself rather than left in our documentation. `doors` is the gateways alone, the unit their scaler counts.
  Both checks are in memory on purpose: they guard a gateway's
  retry, which happens in seconds, and a leader restart that re-accepted a batch shows as a duplicate in the usage
  export rather than as a silent double charge.
- **Worker unload** (`worker_unload`): `POST /v1/model/unload` on the worker — the driver's `Unload`, or a
  supervisor stop of the engine process the worker launched; `noop` when not resident, `409` for a shard part
  or a held adapter, `501 unsupported` when neither is possible. See "Live model move" under Scheduler.
- **Prefix-cache block routing** (`kv_block_events`): worker `internal/kvevents` (the engine's events → chained
  block hashes) and `internal/agent/kvblocks.go` (the engine flag, the tokenize route); leader
  `internal/leader/prefixindex.go` (the per-worker sets, the resolver) and `internal/router/prefixblocks.go` (the
  score). Off until a worker is started with `OPOD_KV_EVENTS=1` and the policy gives `routing.prefixBlockWeight`.
  The chain is seeded by the caller's cache salt and the LoRA adapter (`kv_block_salt`, see "Cache isolation") and
  reaches `routing.prefixDepthKiB` in tokens (`prefix_depth`, see "Prefix depth").
  **Gangs** (`gang_kv_events`, T26.22): a worker started with `OPOD_KV_EVENTS=1` registers `KVEvents`; a vLLM Ray
  gang headed by it starts the head's `vllm serve` with the publisher (`agent.KVEventsArgs`, the worker's own rule:
  the self-describing transfer config with a CPU tier), and an SGLang gang gives every rank the same flags (the page
  size must agree across ranks) while only rank 0's worker is told to subscribe (`ProcessSpec.KVEvents`). The head
  reports the blocks on its heartbeat; the leader tokenizes the gang's prompts at its coordinator (`gangReporter`),
  since the head worker's own engine is not the gang's; and the router scores the head's blocks for the gang in the
  ranking a worker gets (`rank.go`). A vLLM expert (data-parallel) gang and a llama.cpp RPC gang publish nothing.
  **Every router hears it at once (ADR-130, PLAN T28.17).** A worker posts each batch as it forms, at most every
  100 ms, on its own call (`POST /admin/v1/nodes/kv-blocks`, feature `kv_block_stream`, `agent/kvpush.go`), not on the
  5 s heartbeat; a leader without the route answers 404 and the batches ride the heartbeat as before (asked again
  every minute). The route takes only a batch that continues a whole set: an unknown worker, another process under
  the id, the first batch after a leader restart and a batch after a gap get 409, and the next batch states
  everything held (`Resync`). It never answers 404. **The leader relays the index to its doors** (feature
  `prefix_index_relay`, `leader/prefixrelay.go`): it logs every change it applies and a door holds one stream of it
  (`GET /admin/v1/prefix-blocks?since=<cursor>`, newline-delimited JSON, a keepalive every 10 s), feeding each record
  to the same `prefixIndex.apply`. A door with no cursor, one from another leader process or one older than the log
  gets a full copy first (a reset, then one cleared batch per node); a node the leader forgets is a forget record. A
  door that hears nothing for 30 s closes the stream and empties its copy (a wrong index routes worse than none), and
  its `/loadz` says `prefix_index.relay_age_s`; it does not prune its copy by its own mirrored node list, which lags
  the relay. Before this a door's index was always empty: measured on the design-partner cell (2026-12-16; two vLLM
  workers with 24,000 cached tokens each, 32 documents of ≈ 800 tokens through a leader and two doors in turn), the
  cache hit was 73–74% through the doors against 88–93% through the leader alone, with 16–20% fewer requests and
  TTFT p95 23–38% longer. **Every router marks what it just sent** (`router/sentmarks.go`): a request's leading
  blocks count as held by the worker or gang it went to for 2 s, so a burst of one new prompt lands on one candidate
  before any engine reports it. **Bounds** (ADR-130 §5): the relay log keeps 60 s, at most 16,384 records and
  262,144 hashes; the marks are a ring of 4,096; a front's copy keeps the 200,000-block cap per node.
  **Peer hits** (`kv_peer_hits`): a worker started with `OPOD_KV_TIER=peer` is credited, beyond its own leading
  blocks, for the further ones the best other `peer` candidate holds, at half a block's weight
  (`router.peerBlockShare`) — local > peer > none, so load can outweigh affinity when a sibling can lend the prefix.
  **CPU-tier hits** (`kv_cpu_tier_hits`, PLAN T24.56): a vLLM worker with KV events and a CPU tier
  (`--kv-offloading-size`) is started with `self_describing_kv_events`, so its CPU-tier `BlockStored` events carry
  tokens like the card's; `kvevents` names them with our hash, reference-counted (vLLM re-announces a block two
  chunks share), and reports them as `kv_blocks.cpu_stored` / `cpu_removed`. The leader keeps them beside the card's
  set (`/loadz` `prefix_index.cpu_blocks`). Under the policy's `routing.prefixBlockTier: cpu-lower` a leading block
  held there beyond the card's is credited at 0.8 of a card block (`router.cpuBlockShare`; measured 0.94–0.96 on a
  1.5B model); the default `gpu` counts the card alone.
- **Request wake** (`request_wake`, `internal/leader/wakeonrequest.go`): a request for a model whose only
  holders sleep resumes one of them from the request path, single-flight per worker, holds the caller for up to
  3 s and serves; past that budget the caller gets `503` + `Retry-After` and the resume finishes for the next.
  A worker the policy snapshot names in `wake.noResumeInPlace` (`wake_no_resume`, T11.31) is never resumed this way —
  a manager gave its card to another workload while it slept — and a request that finds only such sleepers goes on to
  the admission gate, which holds it for `admission.holdMs` until a worker can take it.
- **Sleep tier** (`worker_sleep`): `engines.Sleeper` (vLLM sleep mode) behind the worker's
  `/v1/model/sleep|resume`; the heartbeat says `sleeping`, the leader keeps those placements as
  `sleeping` (not routable), `/readyz` answers `sleeping-workers`, requests get `503 waking`; an engine with
  no sleep mode answers `501 unsupported` and the manager parks the pod instead.
- **Watched files** (`plan_file`, `auth_file`, `policy_file`): the leader polls three mounted files every 10 s and
  applies a change with no restart and no call from the manager — the plan (`/etc/opod/plan.json`, `OPOD_PLAN_FILE`:
  the endpoint's one model, its revision, adapter names and gangs, `internal/leader/planfile.go`), the auth snapshot
  (`/etc/opod-auth/auth.json`, `OPOD_AUTH_FILE`: keys + `requireKeys`, key tombstones `revokedKeys` that a later
  snapshot never undoes, and `issuedAt`, `authfile.go`) and the policy snapshot
  (`/etc/opod-auth/policy.json`, `OPOD_POLICY_FILE`: `routing`, `logging.accessLog`,
  `auth.maxSnapshotAgeSec` — past it `/v1` answers 503 naming the stale snapshot, `authstale.go` — and
  `admission.holdMs`/`maxHeld` — a request that finds no worker slot waits up to that long for one before the 503,
  `admission.go` — and `admission.classes` — one queue per request class, `critical` before `standard` before
  `sheddable`, deficit round robin per flow (the key, or its `team`) inside a class, each class capped at its
  `maxShare` of the slots, the lowest class shed first; the class is the auth snapshot key's and `X-Opod-Class` may
  only lower it, `admission_classes.go` — and `routing.cacheIsolation`, whose requests may share a prefix cache,
  `cachesalt.go` — `policyfile.go`). See "Admission" below. `/loadz` reports the auth snapshot's revision and age (`auth_snapshot`). No plan file = standalone; the auth and policy watchers keep looking for a file that appears after
  boot, and `off` disables them. A bad file keeps the last good snapshot.
- **Admission** (`slot_admission`, `admission_hold`, `admission_classes`; `internal/leader/admission.go`,
  `admission_classes.go`, `admission_slots.go`): the leader dispatches a chat request to a worker only while that
  worker has a free SLOT, and holds the rest in memory, ranked by class. A worker states how many requests its
  engine serves at once on every heartbeat (`slots`): the engine's own number where it gives one (llama.cpp
  `/props` `total_slots`; SGLang's effective running-request limit from `/server_info`), else the number on the line
  the worker launched it with (vLLM `--max-num-seqs`, which the worker always sets — the plan's `max_num_seqs`, else
  256). A gang's slots are its head's: the coordinator is asked once, the head worker's heartbeat stands in. Per
  model the leader keeps a pool — the slots of the workers and gangs that take its requests now (cached, recomputed
  on every capacity change and at least each second) and the requests it has dispatched and not seen complete. A
  request still in flight on a worker that has left the pool (its engine stopped, it drains, its placement went) is
  *stranded*: it took that worker's slots with it and holds none of the workers that remain, until its worker is
  back or it ends (the gate reads the worker from the router's trace; `/gatewayz` `admission.models.<m>.stranded`). A
  request takes a slot when one is free for its class and nobody waits ahead of it; otherwise it waits in its class
  queue. A completion (the answer's last byte) frees one slot and grants exactly one waiter: the highest class below
  its share first, deficit round robin by flow inside it. Each class may hold at most `maxShare` of the slots at once
  (`max(1, floor(share × slots))`; default critical 1, standard 1, sheddable 0.25), so headroom stays free for the
  classes above it. The picker never lands a request on a worker whose slots are all in flight while another has
  one free, and a sticky or prefix pin yields the same way. Budgets: `holdMs` bounds every wait; with `holdMs` 0 a
  request that finds no worker able to serve gets the 503 + `Retry-After` at once (as before), and one that finds
  every slot busy waits with no deadline of the leader's — the queue the engine kept before — bounded by `maxHeld`
  (default 64) and the client's own timeout. A worker that reports no slots is ungoverned: its pool is unbounded,
  which is the old rule (hold only while nothing can serve). The requests waiting in the gate are added to `/loadz`
  `queue_depth` (and the `vllm:num_requests_waiting` alias): past a governed worker's slots the queue is the
  leader's, and an autoscaler scaling on queue depth must still see it. `/gatewayz` `admission.ungoverned_workers` names such
  workers and `opod_admission_ungoverned_workers` counts them. With no classes in the policy every request is
  `standard` with share 1, on the same gate. Only `/v1/chat/completions` passes the gate; embeddings and rerank do
  not. Each
  front — the leader and every live `--role gateway` door — admits against its SHARE of a worker's or gang's slots
  (and of its KV bound), split exactly: the fronts agree on an order — the leader first, then the live doors by id —
  each gets the number divided by the fronts, and the remainder goes one each to the fronts after a start hashed from
  the worker's key, so the shares add up to the number — and every front adds ONE request ready in the engine
  (`frontReady`), so a slot does not idle for a front's dispatch round trip (`admission_slots.go` `frontShare`,
  feature `admission_door_share`, PLAN T10.34). A door mirrors the slots from the leader's registry and learns the
  door list from the spend snapshot it polls every 10 s; the leader counts a door live for 45 s after its last push,
  so a door that dies leaves every count within ~55 s, and meanwhile the requests past a survivor's share wait in its
  queue, never refused. Together the fronts send a worker at most its slots plus one per front (a worker with fewer
  slots than fronts: 1 + 1 from each; a leader with no doors splits nothing and admits the slots + 1), and for up to one 10 s poll after the door list changes two fronts can disagree by a slot
  (`/gatewayz` `admission.slot_scope: split`, `slot_front`, `slot_fronts`). The cost: a request whose worker is full for this front waits even
  when another front has room on it. Measured on the design-partner cell (2026-12-15; 4 slots, 3 fronts, 18 streams):
  the share alone served 3,205–3,339 requests, TTFT p95 669–679 ms; share + 1 served 3,629, p95 506 ms, at most 3 waiting
  in the engine; the per-door count of v0.4.8 3,562, p95 492 ms, 8 waiting. A leader with no doors idled the same way
  (2026-12-16, same worker and load): its exact slots served 3,340–3,353, p95 445–448 ms; slots + 1 served 3,562–3,657,
  p95 402–415 ms. Metrics: `opod_admission_in_flight{model,class}`, `opod_admission_slots{model}`,
  `opod_worker_slots{node}` beside `opod_router_inflight{node}`, `opod_admission_held{class}`,
  `opod_admission_shed_total{class,reason}`, `opod_admission_slot_waits_total{class}`, and the wait itself,
  `opod_admission_wait_seconds{class}` (every admitted request; 0 when a slot was free). The time to first token and
  the usage row's latency are measured from the request's arrival at the leader, before the gate, so both include
  that wait — and so does `/loadz` `ttft_p50_ms` / `ttft_p95_ms`.
- **Admission headers** (`admission_cap_header`, PLAN T34.1; `dispatch.go`, `admission.go` `admissionCap`): an
  admitted chat answer carries `X-Opod-Admission-Cap` — the caller's class cap now, `max(1, floor(share × slots))` —
  absent while admission is unbounded or nothing can serve; a 503 the gate itself wrote carries
  `X-Opod-Admission: shed`, because that request reached no router and may be sent again without being answered
  twice. `opod batch run --concurrency auto` (`internal/batch/limit.go`) starts at 8, follows the cap to cap + a
  quarter, at most 16 more (one request already waiting in the gate when a slot frees; bounded because the gate's
  `maxHeld` is shared by every class, and a margin that filled it would shed a second batch on arrival), up to
  `--max-concurrency`, and sends a marked
  503 again after its `Retry-After` within the line's `--timeout`; any other 503 is the line's answer.
- **KV bound on admission** (`admission_kv_bound`, T23.11; `admission_slots.go`): an engine's slots are how many
  requests it RUNS at once, not how many its KV pool holds — vLLM starts 256 slots whatever its pool. When the plan's
  `workload` states the endpoint's context (`maxContext`, else `inputTokens + outputTokens`) and an engine states its
  pool (`kv_capacity_tokens`), that worker or gang counts `min(slots, max(1, floor(pool ÷ context)))` in the pool and
  in the picker, so the gate queues at the smaller bound instead of handing the engine requests it can only preempt.
  It divides the pool the engine BUILT, never what is free of it right now: the gate already counts the requests in
  flight against the bound, and taking their KV off as well would count each twice. A gang's pool is its
  coordinator's last `/loadz` sample. `/loadz` `admission_bound` says `slots` or `kv` (`kv` only when a pool lowered
  some count; absent when admission is unbounded or nothing serves), and `opod_admission_slots` carries the bounded
  number. `GET /admin/v1/nodes` `slots` stays the engine's own count, and a door, which mirrors only that, still
  bounds by slots. No workload in the plan, no KV bound.
- **Probe header** (`probe_header`): a request carrying `X-Opod-Probe` is served like any other and counted like none
  — not in `/loadz`'s in-flight, `rpm_1m`, `unavailable_1m` or the idle clock — so a prover cannot move the number an
  autoscaler reads (`internal/leader/loadstats.go`).

## Managed mode

A leader run by an external manager sets one switch: `surfaces.managed` (`OPOD_MANAGED=1`). The store
becomes an in-memory, rebuildable cache unless `OPOD_STORAGE_DSN` names one (keys come from the auth
snapshot, nodes from heartbeats, events are pulled by cursor, usage is pushed), and the startup banner reads
`Mode: managed`. It never touches the request path or the stable admin contract; `TestSurfacesOff` walks
the whole contract on a managed leader.

The switch also sets how long a stopping process keeps accepting (`internal/leader/stopping.go`, one routine for the
leader, a gateway and a door). On `SIGTERM`: (1) `/readyz` answers 503, the prefix relay streams end, and every answer
carries `Connection: close` (a GOAWAY on HTTP/2); (2) a managed process accepts for 5 s more, because a Service learns that
a pod is terminating when the pod does, and connections already on their way would be refused; a standalone one skips this;
(3) the listeners close and open requests finish, cut 23 s after the signal; (4) the registry mirror, the load samples and
the usage push end last, with one final push. The whole stop fits Kubernetes' default grace period of 30 s.

There were three more — `ui`, `egress`, `callbacks` (`OPOD_UI`, `OPOD_EGRESS`, `OPOD_CALLBACKS`) — from
the time core still carried a dashboard, vendor egress and callback sinks. Those left with ADR-022, so
the switches gated nothing, and a standalone banner that read "egress on" described a binary with no
egress. They were removed, compatibly: the YAML decode is not strict, so a `config.yaml` that still
carries the three keys loads as before (every file an older binary saved has them), and no code reads or
warns about the variables, so a process started with `OPOD_UI=off` behaves exactly like one started
without it (`internal/config/surfaces_test.go`). A manager may stop rendering them whenever it likes.
The request surface has no switch either, except `OPOD_VERTEX`: OpenAI chat, embeddings and models, rerank (back
since ADR-084) and Anthropic Messages (back since ADR-092). The `protocols` switch left on 2026-09-07 (ADR-022 step 4).
