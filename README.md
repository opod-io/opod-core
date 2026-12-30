# Opod

> **Self-hosted AI for your team. One endpoint. Your hardware.**

[![License](https://img.shields.io/github/license/opod-io/opod-core?color=blue)](LICENSE)
[![Go](https://img.shields.io/github/go-mod/go-version/opod-io/opod-core)](go.mod)
[![CI](https://github.com/opod-io/opod-core/actions/workflows/ci.yml/badge.svg)](https://github.com/opod-io/opod-core/actions/workflows/ci.yml)
[![Auto-release](https://github.com/opod-io/opod-core/actions/workflows/auto-release.yml/badge.svg)](https://github.com/opod-io/opod-core/actions/workflows/auto-release.yml)
[![Contributor Covenant](https://img.shields.io/badge/code%20of%20conduct-Contributor%20Covenant%202.1-5e4b8b)](CODE_OF_CONDUCT.md)
[![Discussions](https://img.shields.io/github/discussions/opod-io/opod-core?label=discussions)](https://github.com/opod-io/opod-core/discussions)

[**opod.io**](https://opod.io) · [**Enterprise: Opod Control Plane**](#-enterprise-opod-control-plane) · [Engines](docs/ENGINES.md) · [Discussions](https://github.com/opod-io/opod-core/discussions) · [Contributing](CONTRIBUTING.md) · [Support](SUPPORT.md) · Apache-2.0

**Maintainer:** [Hadi Honarvar Nazari](https://www.linkedin.com/in/hadi-honarvar-nazari/) — [support@opod.io](mailto:support@opod.io)

> **Pool the GPUs you already own.** Two 24 GB cards in two PCs hold one model that fits neither. An NVIDIA card and an AMD or Intel card can serve the same model. A box with two NVIDIA cards serves one model across both. Every machine sits behind one OpenAI-compatible URL and one API key.
>
> A **heterogeneous GPU cluster** for LLM inference: **NVIDIA, AMD, Intel Arc, Tenstorrent**, Apple Silicon and CPU workers, with **model sharding** (tensor and pipeline parallelism), **KV-cache-aware routing** and the load signals a **GPU autoscaler** needs.
>
> Engine-agnostic: **llama.cpp** (RPC parts, any vendor), **vLLM** (tensor parallel in a box, Ray across boxes), **SGLang**, **TensorRT-LLM**, **MLX-LM** or **Ollama**. Core has no vendor egress: nothing leaves your network.
>
> Point Cursor, Aider, Continue, Codex CLI, any OpenAI SDK — or an Anthropic Messages client such as Claude Code — at Opod.

**The Opod family**

| Part | What it is | Where |
|---|---|---|
| **Opod core** (this repo) | The open runtime: `opod up` (leader) and `opod join` (worker). Apache-2.0, CLI only | here |
| **Opod Control Plane** (`opodcp`) | **The enterprise product on top of core** — see [below](#-enterprise-opod-control-plane) | [opod.io](https://opod.io) · [support@opod.io](mailto:support@opod.io) |

### 🏢 Enterprise: Opod Control Plane

Core is complete on its own: everything on this page is open source with no usage limit. When a **company** runs GPUs for many teams, the work moves from "serve a model" to "run a fleet". That is the **Opod Control Plane**:

| You need… | The Control Plane gives you |
|---|---|
| One install on the cluster you already run | `helm install opodcp` on any Kubernetes (EKS, GKE, AKS, on-prem). On bare metal, `opodcp infra up` installs k3s for you |
| To know which card holds what | A **per-GPU memory ledger**: every card measured, every model's KV cache sized, models packed onto cards instead of one per card |
| Changes without outages | **Verified rollouts** of a new model, engine or image, judged before the old one is removed |
| Capacity that follows load | An autoscaler per endpoint, down to zero and back |
| Who used what | Usage facts per key, team and model, exported to your own store: Postgres, ClickHouse or S3 (Parquet) |
| Your identity system | SSO with any OIDC provider, roles, audit |
| A screen for operators | A web console for endpoints, GPUs, rollouts, keys and usage |

The Control Plane drives core through the same open contract a script would (the `/admin/v1` routes, the mounted plan and auth files), so the leaders keep serving when it is down. **Free for up to 4 GPUs.** Licenses and support: **[opod.io](https://opod.io)** · **[support@opod.io](mailto:support@opod.io)**.

## 🗺️ Where Opod sits

> **Scope (ADR-022, 2026-09-06).** Core is the CLI-only inference runtime: `opod up` / `opod join`, the OpenAI-compatible
> gateway, API keys + join tokens, engine adapters, model load, multi-machine sharding (llama.cpp RPC · vLLM + Ray · SGLang), and a stable `/admin/v1` surface for an
> external manager. A web console, SSO and roles, usage and audit history, rollouts and autoscaling live in the control plane (`opodcp`).
> Rate limits, budgets, hosted-model vendors and prompt checks (PII, injection) are the job of a gateway in front of the leader
> (LiteLLM, for example): core has none of them.

```
      Cursor · Claude Code · Aider · Codex CLI · OpenAI SDK · curl
                                  │
                                  ▼   ONE URL · ONE API KEY
   ╔═════════════════════════════════════════════════════════════════════╗
   ║  LEADER   `opod up`   (no GPU needed)                               ║
   ║  OpenAI + Anthropic API · API keys · usage push                     ║
   ║  router: same model on N workers → load-balance                     ║
   ║          model bigger than any card → split it into a gang          ║
   ╚══════════════════╤═══════════════════════════════════╤══════════════╝
                      │  `opod join` over your LAN / VPN  │
   ┌──────────────────┴───────────────────┐   ┌───────────┴─────────────┐
   │  ONE MODEL SPLIT ACROSS TWO PCs      │   │  ONE BOX, TWO CARDS     │
   │  (a gang: llama.cpp RPC parts)       │   │  (vLLM tensor parallel) │
   │ ┌───────────────┐ ┌────────────────┐ │   │ ┌─────────────────────┐ │
   │ │ gaming PC     │ │ workstation    │ │   │ │ Linux server        │ │
   │ │ NVIDIA 24 GB  │ │ AMD 24 GB      │ │   │ │ 2× NVIDIA 24 GB     │ │
   │ └───────────────┘ └────────────────┘ │   │ └─────────────────────┘ │
   │  one model of about 32 GB            │   │  one model on both      │
   └──────────────────────────────────────┘   └─────────────────────────┘
          (hardware here is an example — see "Which engine for which goal")
```

**One-sentence version:** Opod joins the GPUs on your machines into one inference service — a model can span cards, machines and vendors — and your tools reach it through **one URL and one API key**, with per-user keys and a usage stream. It is a CLI and an HTTP API; there is no UI in core.

---

## 🤔 Why Opod, if Ollama already works?

If you have **one machine** and Ollama does what you need, keep Ollama. Opod starts to pay the day you have a **second GPU**, a **second machine** or a **second user**:

| You want to… | Ollama alone | Opod |
|---|---|---|
| Run a model **bigger than one machine** — two 24 GB PCs serve one model of about 32 GB | ❌ one machine per model | ✅ a gang: llama.cpp RPC (any vendor), vLLM + Ray (NVIDIA), SGLang (NVIDIA, Intel Arc) |
| Put an **NVIDIA, an AMD and an Intel card** under one model | ❌ | ✅ llama.cpp RPC gang |
| Serve from **many machines behind one URL**, load-balanced | ❌ one server per machine | ✅ the leader routes to the least-loaded worker |
| Use the **production engines** — vLLM, SGLang, TensorRT-LLM — for throughput | ❌ its own runtime only | ✅ six engines behind the same URL, mixed in one fleet |
| Give each person **their own API key**, with expiry and a usage record | ❌ no keys | ✅ `opod token create`, a usage record per request, per key |
| Keep a full endpoint fair — interactive users before batch jobs | ❌ | ✅ admission by worker slots and request class |
| Send a repeated prompt to the machine whose cache already holds it | ❌ one server, no routing | ✅ prefix-aware routing across workers |

Ollama stays one of the six engines Opod drives. Opod does not replace an engine; it is the layer across engines and machines.

---

## 🚀 Try it in 60 seconds (one machine)

Pick the block for your machine. Each one ends with a model you can call. On a Mac or a llama.cpp box one process is both leader and engine; the vLLM block runs a leader and a worker side by side. Every other engine — SGLang, TensorRT-LLM, MLX-LM, Ollama, and the ready-made container images — is in **[docs/ENGINES.md](docs/ENGINES.md)**.

### 🍎 Mac (Apple Silicon) — llama.cpp

```bash
# 1. install Opod
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"   # if the installer says so

# 2. install the engine
brew install llama.cpp

# 3. start Opod; it launches llama-server and downloads a 2 GB model on the first run (a few minutes)
OPOD_ENGINE=llamacpp OPOD_DEFAULT_MODEL=llama-3.2-3b-gguf OPOD_PULL_DEFAULT_MODEL=1 opod up
```

### 🐧 Linux + NVIDIA GPU — vLLM

The leader and a worker run on the same box, in two terminals. The worker starts `vllm serve` itself and uses every GPU it finds (tensor parallel).

```bash
# 1. install Opod and the engine
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh | sh
echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc && source ~/.bashrc
pip install vllm                       # needs an NVIDIA driver; see docs/ENGINES.md for the container instead

# 2. terminal 1 — the leader (router only; its "engine not reachable" warning is expected: the worker serves)
opod up

# 3. terminal 2 — a worker that serves a model on this box's GPUs (a 24 GB card or more for this one)
opod token create --node               # prints a join token
OPOD_ENGINE=vllm OPOD_LOAD_MODEL=llama-3.1-8b opod join "http://127.0.0.1:8080?token=<token>"
```

### 🐧 Linux with AMD, Intel or no GPU — llama.cpp

Build llama.cpp for your card (the same build also joins gangs later), then run step 3 of the Mac block:

```bash
git clone https://github.com/ggml-org/llama.cpp && cd llama.cpp
cmake -B build -DGGML_RPC=ON -DGGML_HIP=ON      # AMD · Intel: -DGGML_SYCL=ON · NVIDIA: -DGGML_CUDA=ON · CPU only: no flag
cmake --build build --config Release -j && sudo cp build/bin/llama-server build/bin/rpc-server /usr/local/bin/
```

Packages: `.deb` and `.rpm` builds of Opod are on [Releases](https://github.com/opod-io/opod-core/releases) (`sudo dpkg -i opod_<version>_linux_amd64.deb`); `opod update` swaps the binary in place for an install.sh install.

> 💡 Not sure which engine fits? Run `opod doctor` after step 1 — it inspects your hardware and says what to install.

### What you should see

The Mac block prints this (measured on an M3, 2026-10-31; the first run took about 3 minutes, most of it the download):

```
▶ detected darwin/arm64 · 24 GB RAM · 8 cores
✔ default model: llama-3.2-3b-gguf
▶ auto-spawning llama-server for llama-3.2-3b-gguf on :8089 ...
✔ llama-server ready (auto-spawned)
✔ engine: llamacpp at http://127.0.0.1:8089
✔ model ready: llama-3.2-3b-gguf

  Opod is ready.

  API:        http://localhost:8080/v1
  Health:     http://localhost:8080/healthz

  Admin API key (shown once — store it now):
    sk-orc-<printed once>
```

**Every command supports `--help`** — `opod <cmd> --help` prints usage, flags, and examples.

**Copy that admin key** (also saved in `~/.opod/admin.key`). In another terminal:

```bash
curl http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-orc-<your-key>" -H "Content-Type: application/json" \
  -d '{"model":"llama-3.2-3b-gguf","messages":[{"role":"user","content":"say hi in 5 words"}]}'
```

You should see a JSON response with a 5-word reply. 🎉 On the vLLM box, use `"model":"llama-3.1-8b"`. Tool calls (`tools` in the body) and the Anthropic route (`POST /v1/messages` with `x-api-key`) work on the same URL.

**Or wire up a tool** (Codex CLI, Aider, Cursor, the OpenAI SDK): in any terminal, set:

```bash
export OPENAI_BASE_URL=http://localhost:8080/v1
export OPENAI_API_KEY=sk-orc-<your-key>
codex
```

…and the tool talks to your local model instead of paying for the API. `opod connect <tool>` prints the exact lines for each one.

**If something breaks**, run `opod doctor` — it tells you exactly what to fix. Common issues are in the [Troubleshooting installation](#troubleshooting-installation) section.

---

## 🧩 Pool your GPUs: one model across machines

A model that fits on no single card runs as a **gang**: one model split into parts, one part per GPU, behind the leader's one URL. The machines may have different cards from different vendors.

**1. On the leader** (any machine on the LAN; it needs no GPU):

```bash
opod up
opod token create --node            # prints a join token
```

**2. On each GPU machine**, install llama.cpp with its RPC backend (`rpc-server` and `llama-server` on PATH — a source build with `-DGGML_RPC=ON`; the Homebrew bottle lacks it), then join:

```bash
opod join "http://<leader-host>:8080?token=<token>"   # keep the quotes: ? is a glob in zsh
```

**3. Back on the leader**, split a model across the workers:

```bash
opod node ls                                 # every GPU machine is ready
opod shard create llama-3.2-3b-sharded 2     # small smoke test: the coordinator's worker downloads it; the rpc parts get no copy
opod shard create llama-3.3-70b-sharded      # no count: Opod picks the fewest parts that fit free memory
opod shard ls                                # parts + the coordinator that serves the gang
```

How big a model fits: with no count, Opod asks for the weights plus 20%, and keeps 20% of each card free. Two 24 GB cards take weights of about 32 GB; the 4-bit 70B file (43 GB) needs three. A count you name is not checked against memory.

The 70B entry reads a local GGUF on the leader; `opod model info llama-3.3-70b-sharded` names the file and its path. Requests for the model now go to the gang like any other model. Details, flags and several gangs of one model: [Sharded models](#sharded-models-split-one-brain-across-multiple-machines).

**Two NVIDIA cards in one box** need no gang in Opod: vLLM splits the model across both cards itself. Join that machine with vLLM as its engine; the worker starts `vllm serve` with `--tensor-parallel-size` set to the largest power of 2 that fits its GPU count (pin it with `OPOD_ENGINE_FLAGS='{"tp":"2"}'`):

```bash
OPOD_ENGINE=vllm OPOD_LOAD_MODEL=llama-3.1-8b opod join "http://<leader-host>:8080?token=<token>"
```

### Which engine for which goal

| Goal | Engine | Status |
|---|---|---|
| Try Opod on one machine | llama.cpp (Mac, any GPU, CPU), vLLM (NVIDIA), MLX-LM (Mac), Ollama | ✅ Works. Ollama refuses tool calls through Opod. Install steps per engine: [docs/ENGINES.md](docs/ENGINES.md) |
| One model across **two or more PCs**, any vendor mix | llama.cpp RPC gang (`opod shard create`) | ✅ Proven: mixed-vendor gangs (NVIDIA + AMD, NVIDIA + Intel, all three together) served; an uneven split over a 48 GB and an 8 GB card served (2026-09-29) |
| **Two or more NVIDIA cards in one box** | vLLM or SGLang tensor parallel (the engine's own flag) | Built: the worker sets the flag and the engine does the split. Tensor parallel 2 has served across two NVIDIA machines on both engines; a single box with two NVIDIA cards has not been in our test fleet |
| One model across **two NVIDIA machines** | vLLM + Ray gang (`sharding.engine: vllm`, `--pp`) | ✅ Proven: pipeline parallel 2 served over two 48 GB cards (2026-09-14) and two 8 GB cards (2026-12-25), each pair in two machines. An uneven layer split on it has not served yet |
| One model across machines on SGLang | SGLang's own launcher (`sharding.engine: sglang`) | ✅ Proven over two machines: tensor and pipeline parallel 2 on NVIDIA (2026-10-16), tensor parallel 2 on Intel Arc A770 (2026-11-07). Not run on AMD. A pipeline needs a model whose output layer is not tied to its embeddings; Opod refuses a Llama-family model that ties them, by name |

**What a split across machines costs.** Every token's activations cross the network between parts. On plain ethernet a gang is slower than the same model on one big card; it lets you run a model you could not run at all. Keep the machines on one fast LAN.

---

| | |
|---|---|
| **License** | Apache 2.0 |
| **Language** | Go — one static binary, CLI only |
| **Platforms** | macOS (Apple Silicon), Linux (x86_64, arm64) |

## What's shipped

See [CHANGELOG.md](CHANGELOG.md) for the full feature inventory, grouped by area (gateway, cluster, models, keys, observability, connect snippets, release + ops — and what moved to the control plane). For the per-release diff see [Releases](https://github.com/opod-io/opod-core/releases) .

> **This page describes `main`.** The installer gives you the latest release, **v0.4.10** (December 2026). On `main` and in the next release: `opod node sleep|resume`, `opod status --check`, `opod cache responses`, `opod shard create --dry-run`, and thinking blocks on `/v1/messages` (v0.4.10 refuses extended thinking there). To use them now, [build from source](#build-from-source).

**For new users**: see [QUICKSTART.md](QUICKSTART.md) — 3-minute install + first chat completion.
**For full usage docs**: keep reading this file.
**For contributors**: see [ARCHITECTURE.md](ARCHITECTURE.md).
**For what shipped when**: see [CHANGELOG.md](CHANGELOG.md) and the [releases](https://github.com/opod-io/opod-core/releases). **For what this project will never do**: see [Deliberately out of scope](#deliberately-out-of-scope).

---

## Table of contents

- [Enterprise: Opod Control Plane](#-enterprise-opod-control-plane)
- [Try it in 60 seconds](#-try-it-in-60-seconds-one-machine)
- [Pool your GPUs](#-pool-your-gpus-one-model-across-machines)
- [Why Opod?](#why-opod)
- [Using Opod](#using-opod)
- [Who is this for?](#who-is-this-for)
- [Architecture overview](#architecture-overview)
- [Features](#features)
- [Deliberately out of scope](#deliberately-out-of-scope)
- [Supported models](#supported-models)
- [Supported clients](#supported-clients)
- [Hardware recommendations](#hardware-recommendations)
- [Installation](#installation)
- [Configuration](#configuration)
- [Cluster operations](#cluster-operations)
- [Managing models](#managing-models)
- [Connecting clients](#connecting-clients)
- [API reference](#api-reference)
- [CLI reference](#cli-reference)
- [Troubleshooting](#troubleshooting)
- [FAQ](#faq)
- [License](#license)

---

## Why Opod?

AI coding tools and agents run on tokens, and the bill grows with usage. Every request to a hosted model also sends your code or your data to a third party.

Open-weight models — Qwen3-Coder, gpt-oss, Llama, DeepSeek, GLM — now cover a large share of that work on hardware you own. Running one of them on one machine is easy. Running several of them across a few machines, with different cards, behind one API, with keys and usage records, is the part that is still work.

**Opod is the orchestration layer.** It is one binary and one install command. A machine joins with one command, the leader learns its hardware and what its engine serves, and every request goes to a worker that holds the model. Your tools need a base URL and a key.

### Design principles

1. **One binary, zero dependencies.** Static Go executable. No Python, no Docker (unless you want it), no virtualenv. Curl it down and run.
2. **Zero config to first response.** Smart defaults everywhere. Hardware auto-detected. Model auto-picked.
3. **The CLI tells you the next step.** `opod up` prints the key, a test `curl` and what to run next; `opod doctor` names the fix for what it finds; a mistyped command gets a "did you mean". Juniors should never stare at a blank prompt.
4. **Heterogeneous is invisible.** NVIDIA, AMD, Intel Arc, Tenstorrent, Apple Silicon and CPU workers behind one gateway — the user picks models, not hardware. `opod image ls` says which engine has served on which vendor.
5. **OpenAI-compatible first.** Every OpenAI-shape client connects with a base URL and a key. The few other shapes core serves — Anthropic Messages and a Vertex AI custom container (ADR-092 §1) — are translated onto the same chat path, so every engine serves them; anything else is a shim in front of the gateway, not core's job (ADR-022).
6. **Permissive open source.** Apache 2.0, no usage limit, no telemetry. The separate control plane is proprietary; nothing in core is held back for it or switched off without it.
7. **The CLI is the interface.** You run a cluster with `opod` commands, and the leader's `/admin/v1` routes stand behind them. There is no UI in core (ADR-022): what you can do at a terminal you can do in CI, scripts and SSH sessions, and an external manager drives the same routes.
8. **Adding or switching a model is one action.** `opod model add <id>` checks that the model fits, checks that the upstream exists and pulls the weights; for a sharded catalog entry it forms the gang. The default model is auto-picked from hardware on first `opod up`; to change it later, set `router.default_model` in `~/.opod/config.yaml` and restart, or `OPOD_DEFAULT_MODEL=<id> opod up`.

---

## Using Opod

You have a leader running (the [60-second blocks](#-try-it-in-60-seconds-one-machine) above). This is what daily use looks like.

### Add a machine

```bash
# on the leader: mint a join token
opod token create --node

# on the new machine: install, then join with the engine and the model it serves
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh | sh
OPOD_ENGINE=vllm OPOD_LOAD_MODEL=llama-3.1-8b opod join "http://<leader-host>:8080?token=<token>"   # NVIDIA + pip install vllm
```

The worker registers with the leader over plain HTTP — each must reach the other: the worker dials the leader's port, and the leader dials the worker back on `:8081` (same LAN or your own VPN) — reports its hardware and engine, and heartbeats every 5 s. A worker serves whatever its engine has loaded; `opod model add <id> --node <node-id>` on the leader pulls and warms a model on a specific worker. A second worker with the same model is more throughput: the leader balances between them.

### Give each person a key

```bash
opod token create dave --ttl 30d       # a user key: it can call /v1, not /admin/v1
opod connect cursor --token <key>      # the exact settings for their tool
```

### Call it

```bash
curl http://<leader-host>:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-orc-<your-key>" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "llama-3.1-8b",
    "messages": [{"role":"user","content":"write fizzbuzz in rust"}]
  }'
```

`GET /v1/models` lists what you can put in `model`; `"auto"` is the leader's default model. From a tool that speaks the OpenAI API:

```bash
export OPENAI_BASE_URL=http://<leader-host>:8080/v1
export OPENAI_API_KEY=sk-orc-<your-key>
aider --model openai/llama-3.1-8b
```

### Per-request options

A client can steer one request without touching the config. The body fields are for chat; the first four headers also work on embeddings and rerank. The body wins when both are set, except that `X-Opod-Session` wins over `user`.

| Body field | Header | What it does |
|---|---|---|
| `opod.fallbacks` | `X-Opod-Fallbacks: a,b` | Models to try, in order, when the first one fails. Replaces the catalog's `fallback:` list for this request |
| `opod.num_retries` | `X-Opod-Num-Retries: 2` | Tries each candidate up to N more times (at most 5) before the next one. A stream that has started is never retried |
| `opod.retry_backoff_ms` | `X-Opod-Retry-Backoff-Ms: 200` | The first wait between retries; it doubles, up to 5000 |
| `opod.sort` | `X-Opod-Sort: latency` | Orders the candidates by `latency` or `throughput`. A model name that ends in `:nitro` means `throughput` |
| `user` | `X-Opod-Session: <id>` | Names the conversation (up to 128 bytes). With sticky sessions on, its turns go back to the worker that holds its cache |
| — | `X-Opod-Class: sheddable` | Lowers this request's priority class (`critical`, `standard`, `sheddable`) when the policy file defines classes. It can never raise it |
| — | `X-Opod-Probe: 1` | Marks a health check: served like any request, not counted as load |

```bash
curl http://<leader-host>:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-orc-<your-key>" -H "Content-Type: application/json" \
  -d '{"model":"qwen3.6-27b","opod":{"fallbacks":["qwen3-14b"],"num_retries":1},
       "messages":[{"role":"user","content":"hi"}]}'
```

Every answer carries `X-Opod-Request-Id`: quote it when you look for a request in the logs or the usage records.

### Watch how the hardware is used

```bash
opod status                                  # this host, the models and the nodes
opod status --check                          # one real request through the router, timed (newer than v0.4.10)
opod node ls                                 # every worker and the state the leader acts on
opod model ps                                # what is in the local engine's memory, and what is free
curl http://<leader-host>:8080/loadz         # in flight, queue depth, KV-cache use, tokens/s, time to first token
curl http://<leader-host>:8080/metrics       # the same story for Prometheus
```

`queue_depth` above zero for long, or `kv_used_pct` near 100, means the workers are full: add a worker with the same model. Both near zero on several workers of one model means you have a card to spare: `opod node drain <id>`, then use it for something else. [docs/SCALING-SIGNALS.md](docs/SCALING-SIGNALS.md) explains every number and how an autoscaler reads them.

For who used what, set `OPOD_USAGE_OTLP_ENDPOINT` to an OpenTelemetry collector: the leader sends one record per request with the key, model, tokens, cached tokens, latency and worker. Core stores no usage history itself.

---

## Who is this for?

| You are… | Opod helps you… |
|---|---|
| A **dev team** with a growing API bill | Move the work open models handle well onto hardware you own, with a key and a usage record per person |
| A **regulated org** (legal, health, defense) that can't send code to third parties | Keep 100% of inference on-prem — core has no vendor egress |
| An **AI/ML lab** with mixed-spec workstations and lab Macs | Pool all of it into one cluster behind one API |
| A **solo developer** who wants one endpoint covering their laptop, home server, and lab GPU | Use Cursor or Aider anywhere with the same key |
| A **classroom or research group** | Give every student a real LLM endpoint without per-seat costs |
| An **MSP or platform team** | Offer "internal Claude" as a service to product teams without lock-in |

### Non-goals

- **Training or fine-tuning** — Opod serves inference. Use Axolotl / Unsloth / torchtune for training, import the adapter.
- **Replacing frontier vendor models** — open models won't match the closed frontier for long agentic runs. Opod serves what runs on your hardware; it does not proxy to vendors (that left core with ADR-022).
- **A SaaS product** — Opod is the software you run. The OSS is always complete.

---

## Architecture overview

```
   CLIENTS  (Cursor · Aider · Continue · OpenAI SDKs · curl)
                       │
                       ▼  one endpoint, one key
   ┌──────────────────────────────────────────────────┐
   │  LEADER  (`opod up`)                             │
   │  gateway   OpenAI-compatible · auth · usage push │
   │  router    placement · load · fallback chain     │
   │  admin     /admin/v1 · event stream              │
   │  store     SQLite (nodes, models, keys, gangs)   │
   └────────────────────┬─────────────────────────────┘
                        │  HTTP on your LAN / VPN
        ┌───────────────┼──────────────────┐
        ▼               ▼                  ▼
   ┌──────────────────────────────┐ ┌────────────┐ ┌────────────┐
   │ Workers A + B — ONE model    │ │ Worker C   │ │ Worker D   │
   │ split into a gang:           │ │ 2× NVIDIA  │ │ Mac        │
   │ llama.cpp RPC (any vendor) · │ │ vLLM, TP 2 │ │ MLX-LM     │
   │ vLLM + Ray · SGLang          │ │ whole model│ │ whole model│
   └──────────────────────────────┘ └────────────┘ └────────────┘
     `opod join`: register once, heartbeat every 5 s (HMAC per node)
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for the full design.

---

## Features

### Inference

- OpenAI-compatible API (`/v1/chat/completions`, `/v1/embeddings`, `/v1/models`) and `/v1/rerank` (ADR-084)
- **Anthropic Messages** (`/v1/messages`, `/v1/messages/count_tokens`) on every chat model, translated to the chat path (ADR-092 §1) by the public `pkg/protocol` package: text, base64 images, tools, streaming and thinking (the engine's reasoning comes back as `thinking` blocks), so Claude Code runs on it; server tools, `mcp_servers`, `container`, documents and image URLs are refused `400` with the field named
- **Vertex AI custom container** (`OPOD_VERTEX=1`): the leader also answers Vertex's predict and health routes (`AIP_PREDICT_ROUTE`, `AIP_HEALTH_ROUTE`) and Vertex's gRPC `PredictionService` (`ChatCompletions`, `RawPredict`, `StreamRawPredict`) on its own port. Vertex's IAM authenticates the caller, so the HTTP routes take no key; usage rows say protocol `vertex` / `grpc-vertex`
- SSE streaming with proper client-disconnect handling (no goroutine leaks; bounded drain on cancel)
- Vision (image input) on multimodal models — `image_url` content parts on `/v1/chat/completions` (or Anthropic base64 image blocks) reach an Ollama or vLLM engine. A catalog model without `vision`, or an engine not proven to take images (SGLang, llama.cpp, MLX-LM, TensorRT-LLM), is refused `400` naming `image_url` — never answered about the text alone
- **Tool / function calling and structured output work** (since 2026-10-05), as a loop rather than one exchange. `tools`, `tool_choice` and `response_format` are carried to the engine and the model's `tool_calls` come back — streamed as the engine sent them, or merged when you ask for one answer, with `arguments` left a string for you to parse and an `id` to echo back. Your next request carries the assistant turn's `tool_calls` and each result's `tool_call_id` through to the engine, which is what makes a second turn work at all. **Opod never runs a tool**: it carries the declaration down and the call back up, and your client runs the function, as with any OpenAI-compatible server. An engine that cannot do tools refuses by name rather than answering prose — Ollama does today, because its tool protocol is a different shape; serve that model through vLLM or SGLang. A catalog entry's `capabilities: [chat, tools]` describes the *model*, not this gateway
- `model=auto` resolves to the leader's default model (`router.default_model`) — one name a client can hardcode. There are no prompt heuristics and no vendor chain behind it (ADR-022)
- **Response cache** — embeddings only (chat answers are never cached), cached against a sha256 of the canonicalized request body (object keys sorted; ephemeral fields stripped). Two drivers: in-memory LRU (default) and SQLite-backed (persists across leader restart). Per-request opt-out via `Cache-Control: no-cache` / `no-store`; per-tenant scoping via `opod.cache.namespace` body field. `X-Opod-Cache: hit | miss` response header.
- Typed `engine_unreachable` errors with engine name, endpoint, and start-hint (e.g. `ollama serve`) when the upstream engine isn't responding
- Engine health watchdog on auto-spawned engines (force-restart after 3 consecutive failures, covers hung llama-server)
- LoRA adapters on vLLM workers: configured through `OPOD_ADAPTERS`, added or dropped at runtime through `/admin/v1/adapters`, served as `<model>:<adapter>`

### Cluster

- Sleep tier: a worker's engine can drop its GPU working set and keep the process (vLLM sleep mode) — `POST /v1/model/sleep|resume` on the worker, from the CLI `opod node sleep|resume <id>` (`/admin/v1/nodes/{id}/sleep|resume`); the engine must have been started with sleep mode, `OPOD_SLEEP_MODE=1`; a sleeping worker is resident but not routed to until resumed — and a request for its model resumes it: the leader wakes the worker, holds the request through the wake (up to 3 s) and serves it (`request_wake`)
- Worker unload (`worker_unload`): `POST /v1/model/unload` on a worker is the counterpart of `/v1/model/load` — the engine's unload (Ollama), or a stop of the engine process the worker launched (vLLM, SGLang, llama.cpp); idempotent, `409` while a shard part or an adapter of the model is held there, `501` when the engine cannot. The leader calls it; there is no CLI verb on it yet
- One-command join — `opod join "<leader-url>?token=…"` registers a worker (hardware, and which engine it runs); heartbeats every 5 s carry the models it answers for and, from an engine that loads on request (Ollama), which of them are in memory
- Placement by residency — a worker serves what its engine has loaded (`opod model add <id> --node a,b` pulls and warms it there; on a worker whose engine serves one model per process — vLLM, SGLang, llama.cpp — that would stop what it serves, so it is refused naming both models unless you add `--force`); the router prefers local, then the least-loaded worker
- **Memory lifecycle** — admission control against live engine residency (a machine is never overcommitted), `opod model load --swap` with LRU evict-and-drain, `--pin` to protect a model, desired placements restored on restart, `opod down` releases engine memory by default, `--exclusive` for one-model-per-machine
- Heterogeneous sharding for a model larger than any single node — `opod shard create <model> [N]` orchestrates every part end to end. Three backends, picked by the catalog entry's `sharding.engine`: llama.cpp **RPC parts** (layer-split, the default), a **vLLM + Ray** cluster (tensor and pipeline parallel), and **SGLang's own distributed launcher** (rank 0 serves the group). A model may run **several gangs** under one leader (`--gang <id>`) and the router picks the least loaded ready one
- Live model migration — **built**: `opod model move <id> --from <node> --to <node>` hands a whole model to another worker by overlap, so no request fails and none waits for a cold load (no KV-cache transfer; a gang is rebuilt, not moved)
- **Admission by worker slots, ranked by request class** (`slot_admission`, `admission_classes`): each worker states how many requests its engine serves at once (llama.cpp slots, SGLang's running-request limit, vLLM `--max-num-seqs`); the leader dispatches only into a free slot and holds the rest — `critical` before `standard` before `sheddable`, fair per key or team inside a class, each class capped at its `maxShare` of the slots (sheddable a quarter by default) while a higher class waits; with none waiting a class borrows idle slots, leaving one per worker free for the classes above — so a batch cannot push interactive callers into the engine's own queue, and an idle endpoint still runs a batch at nearly every slot. A worker that states no slot count is ungoverned and named on `/gatewayz`. When the plan's workload states the endpoint's context, a worker counts no more requests than its engine's KV pool holds at that context (`admission_kv_bound`; `/loadz` `admission_bound` says which bound applied).
- **Prefill/decode disaggregation** (`pd_roles`, `pd_handoff`): workers started with `OPOD_WORKER_ROLE=prefill|decode` register their role; the leader prefills a chat on a prefill worker and hands the KV to a vLLM decode worker. A request is served whole on one worker — never failed — when no prefill worker takes requests or the handoff cannot apply. Only a prompt with at least `routing.splitMinTokens` uncached tokens (default 2,048) is split, and only while a prefill worker has fewer than `routing.splitMaxPrefills` prompts in progress (default 4). Proven with both workers on one NVIDIA card (2026-10-26); a pair on two cards has not run yet
- **Front doors** (`opod up --role gateway --leader <url>`): extra copies of the gateway for one endpoint. A door serves `/v1` only — no `/admin/v1`, no join surface, no engine — mirrors the leader's worker list, pushes its usage rows to the leader (the single writer) and polls back the leader's door count and lag bound (`/admin/v1/spend`)
- **One URL for many endpoints** (`opod up --role door --routes <file>`): a door reads each request's `model`, finds the endpoint that answers it in a watched routes file (`{revision, routes[{alias, upstream, model, ca}]}`) and forwards the request there unchanged, streaming included. A name route is a lookup, not a router — no worker choice, no retry, no fallback. An **auto route** maps one name to an ordered list of endpoints (`pick: first` or `least-loaded` from each one's `/loadz`) and tries the next one, up to `maxHops`, on a 429, a 5xx, a context-length refusal or no answer — never once a stream has started. Either way the door holds no credential: the endpoint's leader checks the caller's key, and every answer names the endpoint that served it in `X-Opod-Endpoint`. `GET /v1/models` lists the models whose endpoint accepts the caller's key; an unknown model is OpenAI's `404 model_not_found`
- Cross-platform workers: Mac (MLX), Linux+NVIDIA (vLLM, SGLang, llama.cpp, TensorRT-LLM — one node only, from NVIDIA's own `nvcr.io` image, used as NVIDIA publishes it), Linux+AMD (llama.cpp ROCm and vLLM ROCm both proven on a Radeon host; SGLang ROCm is an Instinct-only upstream build, not run by us), Linux+Intel Arc (llama.cpp SYCL and SGLang XPU both proven on an Arc A770; vLLM XPU needs an Xe2 card and has not served yet), Tenstorrent (vLLM on tt-metal, proven), CPU (llama.cpp)
- No HA leader in core: a leader that dies is restarted by whatever runs it (systemd, Kubernetes); workers re-register by themselves
- **Uneven layer splits, per worker** — `flags.tensor_split` (llama.cpp) and `flags.pp_layer_partition` (vLLM, SGLang) are declared per engine and validated, so a worker can weight its own split toward a bigger card instead of being bounded by the smallest. **On a llama.cpp gang the split is in force too**: a gang's flags reach its coordinator, and on a 48 GB and an 8 GB card `tensor_split` `12,8` left 11.0 GB on the one and 6.4 GB on the other, serving (measured 2026-09-29). **A vLLM or SGLang gang is not there**: `pp_layer_partition` is delivered and each rank loads its share, but the one vLLM gang it was tried on never finished starting, so do not plan a cross-machine split on those engines
- **A worker says when its leader accepts it** (`worker_readyz`): `GET /readyz` on the worker's own port answers `200` only while the leader accepted its last register or heartbeat **and** its engine answers, else `503` saying which; `?join=only` asks the join alone (a gang part whose engine the leader starts later). Point a readiness probe there and keep `/healthz` for startup, so a worker its leader refuses leaves its Service, and a leader restart does not restart the workers
- **A worker says goodbye on `SIGTERM`** — a process being stopped leaves the router's rotation at once, instead of costing a request per shutdown while its heartbeat ages out

### Multi-tenancy

- Per-user API keys with revocation, scopes (admin / user / node), and **TTL expiry** (`--ttl 7d`, `--expires-at 2026-07-01`, `opod token renew/expire`) — a `node` key joins workers and is refused on `/v1`
- **A key is an identity — who is calling, with which scope, until when.** A key minted with `opod token create` carries no limits. Neither does a key a manager delivers in the auth snapshot: rate limits, quotas, model access, accounts, users and billing plans belong to the gateway in front of an endpoint (LiteLLM, for example); every request is recorded per key in the usage stream, which is what such a layer meters from. Older clients that send `rpm_limit`, `tpm_limit`, `quota_daily_tokens` or `allowed_models` to `opod token` are accepted and the fields are ignored.
- An always-on `X-Opod-Request-Id` correlation token on every `/v1/*` response (also embedded in audit rows for traceability)
- OIDC / SSO — **not in core** (explicitly [out of scope](#deliberately-out-of-scope)). Core authenticates API keys only; per-user keys and the event stream cover accountability, and SSO belongs to the control plane

```bash
opod token create dave  --ttl 30d                           # expiring key
opod token renew k_abc --ttl 30d                           # extend expiry
```

### Observability

- Prometheus metrics endpoint (`/metrics`) — per-model RPS, latency, tokens, errors — plus `vllm:num_requests_waiting`, `vllm:num_requests_running` and `vllm:kv_cache_usage_perc` beside the `opod_*` names, so a picker that reads vLLM's names can route to a leader unmodified
- `GET /loadz` for an external autoscaler: in-flight, rpm, waking 503s, TTFT p50/p95, how many workers hold a card with a dead engine, plus the workers' own engine signals (KV-cache %, queue depth, tokens/s, prefix-cache hits) gathered from their heartbeats — a sharded endpoint's pressure comes from its gang coordinator. `OPOD_PROBE_LISTEN` puts the probes on a second, always-plain port so a scraper needs no certificate, and a request marked `X-Opod-Probe` is served like any other and counted in none of it. `GET /gatewayz` is the same idea for the front doors: how many there are and what the endpoint carries across them. See [docs/SCALING-SIGNALS.md](docs/SCALING-SIGNALS.md). How to lay out prompts so the prefix cache is reused: [docs/PROMPT-CACHE.md](docs/PROMPT-CACHE.md)
- Per-call usage records (model, protocol, operation, tokens, cached prompt tokens, request class, latency, time to first token, worker, outcome — `ok`, `error` and `cancelled` alike: a caller who hangs up mid-stream still leaves a record), pushed as one OTLP log record per request to `OPOD_USAGE_OTLP_ENDPOINT` — your collector, or a control plane. The leader keeps no usage table: records wait in a queue bounded by `OPOD_USAGE_QUEUE_MB` (default 64 MiB, about 440,000 records) and leave it only on the receiver's 2xx, so an outage loses nothing until the queue is full; past that the oldest go first, counted on `opod_usage_dropped_total`. Each record carries `opod.leader.boot` + `opod.usage.seq`, a key a receiver deduplicates a resend by
- Admin actions and lifecycle events are recorded and streamed on `/admin/v1/events/stream`, by cursor with replay, to whatever manager or script follows it
- OpenTelemetry / OTLP traces. Set `observability.otlp_endpoint` (or `OPOD_OTLP_ENDPOINT`) to your collector — e.g. `http://localhost:4318` — and Opod emits a full span hierarchy per request: `http.request` → `router.Chat` (covers the whole stream) → `router.Chat.attempt` (one per fallback retry) → `<engine>.Chat` (engine call with prompt/completion token counts). All six engine drivers (ollama, vllm, sglang, mlx, llamacpp, trtllm) export the same span shape. W3C `traceparent` propagation is always on so Opod participates correctly between two services that both export, and every engine call carries the trace on (through the worker, into vLLM, SGLang, llama.cpp, TensorRT-LLM or ollama), so an engine that exports its own spans joins the caller's trace; the leader's own load, unload, wake, tokenize and fallback calls carry it too. Attempt spans name the gang, its head worker and the request class; driver spans carry the engine's cached-token count when it reports one. `OPOD_TRACE_SAMPLE_RATIO` (0–1, default 1) samples the traces the leader starts; a sampled caller is always kept. Empty endpoint = no-op (zero overhead beyond the NoopTracerProvider).
- OTLP logs. Set `OPOD_OTLP_LOGS_ENDPOINT` and the leader's own `slog` records also go to your collector (and through it to Loki, Splunk, Datadog, Elastic…), beside stderr, never instead of it. `log_level` applies to both; a slow or absent collector drops the oldest queued records and never delays a request. A collector that wants a token or sits behind a path: `OPOD_OTLP_HEADERS=Authorization=Bearer <token>` applies to traces and logs, and an endpoint's URL path is kept as a prefix (`https://gw.example.com/otel` → `…/otel/v1/logs`).

### Developer experience

- One-line install (`curl | sh`)
- One-line model add (`opod model add qwen3.6-27b`) with a real progress bar and `--dry-run` preview
- One-line client config (`opod connect <tool>` prints the snippet)
- Interactive picker for `opod model add|info|remove|load|unload` and `opod connect` — no need to memorize IDs
- Shell completion for bash / zsh / fish (`opod completion <shell>`)
- Sensible defaults, no required flags
- `--json` on the read commands, for scripts

---

## Deliberately out of scope

Not "later" — **not this project**. Each was considered and declined for a reason. A pull request that adds one
of these will be declined for the same reason, so the table is here to save you the work.

| | Why not |
|---|---|
| **A web dashboard, SSO, RBAC, teams** | core is CLI-only. Per-key scopes and expiry, the usage records and the audit log are the accountability story on a trusted network. |
| **Cost, billing, or dollar figures** | the usage records count tokens, never money. What a token costs depends on hardware, power and contracts this binary cannot see. |
| **Vendor egress: Bedrock, Vertex, hosted-model key pools** | serving *your* weights on *your* machines is the whole point. Routing to someone else's API is a different product. (Running *as* a Vertex AI container, `OPOD_VERTEX=1`, is the other direction: Vertex calls your leader.) |
| **Audio surfaces** (transcription and speech) | removed in the 2026-09 contraction (ADR-022). `/v1/rerank` came back on 2026-10-06 (ADR-084) because a retrieval stack asks for it, and Anthropic Messages on 2026-10-19 (ADR-092 §1), translated to the chat path so every engine serves it. |
| **Content policies, output filtering, prompt checks** | none of it is in core; the policies belong in the gateway in front of the leader, where the request originates. |
| **Kubernetes, Helm, operators, CRDs** | `opod` runs as a process. Anything that schedules processes across a fleet is an orchestrator's job, not the runtime's. |
| **Training and fine-tuning** | use `axolotl`, `unsloth`, or `torchtune`. |
| **A vector store** | an adapter for SQLite-VSS / pgvector may ship with signed catalogs; running one will not. |
| **Video generation, real-time voice agents** | minutes-per-inference render farms and full-duplex sub-300 ms loops are different operational models. They belong in separate projects that use `opod` for the LLM leg. |
| **Phoning home** | no automatic update check, no telemetry. `opod update` is something you type. |

Everything in the dashboard/fleet-management direction lives in a separate product and is not part of this repo.

---

## Supported models

> **For the complete per-model walkthrough** (system requirements, performance per platform, install + use snippets for every client) see **[MODELS.md](MODELS.md)**.

Opod ships a curated catalog of **49 open-weight models**, embedded in the binary from [`pkg/catalog`](pkg/catalog) (`opod catalog ls`, `opod catalog export <dir>`), spanning everything from 1 B edge models to 1 T-parameter sharded frontier MoE. Any other model also works via `opod model add hf:<owner>/<repo>` (HuggingFace direct) or `opod model add ollama:<name>` (any Ollama-pullable tag). See [`pkg/catalog/README.md`](pkg/catalog/README.md) for the YAML schema if you want to PR an entry; a file dropped in `~/.opod/catalog/` or `$OPOD_CATALOG_DIR` adds or overrides one locally. `opod fetch <repo> <file> --dir <models dir>` makes one GGUF present in a models directory (every part of a split GGUF, `<prefix>-00001-of-0000N.gguf`; `<file>` may sit in a repo folder) — exclusive per file (a second caller waits for the first), written to a temp sibling and renamed only when the byte count matches the server's, skipped when already there — the same pull a worker runs before launching llama-server.

**Signed catalog files.** A catalog entry decides which weights get pulled, so files you add can be signed with [minisign](https://jedisct1.github.io/minisign/): `minisign -S -m my-model.yaml` writes `my-model.yaml.minisig` beside it. Set `OPOD_CATALOG_PUBKEY` (the public key line, or the path of your `minisign.pub`) and every signed file in `~/.opod/catalog/`, `$OPOD_CATALOG_DIR` and the share directories must verify — at every catalog load, and in `opod model add --file my-model.yaml`, which also saves the signature beside its copy. A signature that is present and does not verify is always a refusal that names the file. Unsigned files keep loading unless you also set `OPOD_CATALOG_REQUIRE_SIGNED=1` — that switch is what makes it a boundary, since whoever can write the directory could otherwise just delete the signature. The embedded catalog ships inside the binary and is not subject to any of this, and neither is an unedited `opod catalog export` copy of it.

> 📋 **Picker table — what to install** — full table with size, RAM, chat/code/reasoning/vision/audio/context ratings and license per model: **[MODELS.md → Picker table](MODELS.md#-picker-table--what-to-install)**.

### Shipped catalog at a glance

| Tier | Models |
|---|---|
| **Edge (≤4 GB RAM)** | `llama-3.2-1b`, `llama-3.2-3b`, `nomic-embed-text` (embeddings), `moondream3` (vision) |
| **Consumer big (16-32 GB)** | `gpt-oss-20b` ⭐, `qwen3.6-27b` ⭐, `gemma4-26b`, `gemma4-31b` (vision), `qwen3-30b`, `qwen3-coder-30b`, `qwen3-vl-32b` (vision), `qwen-coder-32b` |
| **Single 80 GB GPU** (or a gang of smaller cards for the `-sharded` ids) | `llama-3.3-70b-sharded`, `gpt-oss-120b`, `llama-4-scout` (10M ctx, multimodal), `glm-4.5-air-sharded` (agentic MoE) |
| **Sharded frontier (≥128 GB combined)** | `step-3.7-flash-sharded` ⭐ (Apache-2.0), `deepseek-v4-flash-sharded`, `nemotron-3-ultra-sharded` (Mamba-MoE, 1M ctx), `glm-4.6-sharded` (agentic coder), `glm-5.1-sharded`, `glm-5.2-sharded` (1M ctx), `kimi-k2.6-sharded` |

⭐ = current top picks (reviewed September 2026). The table is a selection of the 49 catalog entries; [MODELS.md](MODELS.md) has the full picker table with sizes, RAM floors, and licenses.

Run `opod model search` to list everything live with sizes and capabilities, or `opod model info <id>` for one model's full spec. Add `--sort=released` for newest-first, `--since 2026-01-01` to filter by date, or `--json` for machine-readable output. `opod model ls|ps`, `opod node ls|show`, `opod shard ls`, `opod token ls`, `opod status`, `opod config show` and `opod cache ls|prune` also accept `--json`. Running any `opod model add|info|remove|load|unload` or `opod connect` with no ID launches an interactive picker (type to filter; arrow keys to navigate). Output is colored when stdout is a TTY; set `NO_COLOR=1` (or `OPOD_NO_COLOR=1`) to disable.

Engine reliability: when Opod auto-spawned the engine itself (`opod up` with `OPOD_ENGINE=llamacpp`), a health watchdog polls every 30 s and force-restarts the process after three consecutive failures — so a hung `llama-server` no longer requires manual intervention. For user-managed engines (Ollama, vLLM) Opod leaves the process alone but `/v1/chat/completions` now returns a typed `engine_unreachable` error with the engine name, endpoint, and the exact command to start it (`ollama serve`, `mlx_lm.server …`, etc.) when the engine isn't responding.

### Roadmap — model families not yet in catalog

These work today via `opod model add hf:owner/repo` but don't have curated YAML entries with hardware specs:

- **Larger general / agent models** — Qwen3-235B, MiniMax-M2.7, MiMo-V2 sharded variants — pending sharded YAML entries.

Shipped recently (don't fall in this list):
- **Vision (image input)** — `gemma4-12b`, `gemma4-26b`, `gemma4-31b`, `gemma4-e2b`, `gemma4-e4b`, `qwen3-vl-8b`, `qwen3-vl-32b`, `pixtral-12b`, `moondream3`, `mimo-vl-7b`, `llama-4-scout` all take `image_url` content parts on `/v1/chat/completions` when an Ollama or vLLM worker serves them; the other engines refuse an image by name.
- **Embeddings (for RAG)** — `/v1/embeddings` is live; install `nomic-embed-text` and call it from any OpenAI-shape embedding client.
- **Reranking (for RAG)** — `/v1/rerank` is live; `bge-reranker-v2-m3-gguf` serves on llama.cpp started with `--reranking`.
- **Audio (input)** — `mimo-audio`, `gemma4-12b`, `gemma4-e2b`, `gemma4-e4b` declare `audio` capability for future routing; today they serve as `chat` models.

---

## Supported clients

`opod connect <client>` prints a copy-pasteable config snippet for each tool.

The roster is 15 (`opod connect --list`), and it is one list in the code — `internal/control/connect.go`
plus one `snippets/*.tmpl` per client:

| Client (`opod connect <id>`) | Config |
|---|---|
| **Cursor** (`cursor`) | Settings → Models → Override OpenAI Base URL |
| **Aider** (`aider`) | `aider --openai-api-base http://opod:8080/v1` |
| **Continue.dev** (`continue`) | `~/.continue/config.json` → `apiBase` |
| **Zed** (`zed`) | `language_models.openai_compatible.api_url` |
| **Cline / Roo Code** (`cline`, VS Code) | Provider settings panel (OpenAI-compatible provider) |
| **OpenClaw** (`openclaw`) | OSS CLI coding agent — env vars |
| **OpenCode** (`opencode`) | per-provider `baseURL` override |
| **Open WebUI** (`open-webui`) | self-hosted chat UI (Docker) → OpenAI connection |
| **Open Notebook** (`open-notebook`) | OSS NotebookLM alternative → OpenAI provider |
| **goose** (`goose`) | Block's OSS terminal agent |
| **Plandex** (`plandex`) | terminal-native agentic planner |
| **OpenHands** (`openhands`) | autonomous coding agent (formerly OpenDevin) |
| **Codex CLI** (`codex-cli`) | `OPENAI_BASE_URL` / `OPENAI_API_KEY` |
| **OpenAI Python / JS SDK** (`openai-sdk`) | `OpenAI(base_url=…, api_key=…)` |
| **curl** (`curl`) | direct HTTP |

Anything else that speaks the OpenAI shape works without a snippet — point it at the base URL and the key
(LangChain and LlamaIndex, for example, take `openai_api_base`). A tool that speaks the **Anthropic
Messages** shape (Claude Code among them) points at the same base URL: `POST /v1/messages` and
`/v1/messages/count_tokens` are served on every chat model, translated to the chat path (ADR-092 §1). Text,
base64 images, tools, streaming and thinking work: a reasoning model's thinking comes back as `thinking` blocks,
`output_config.effort` becomes the chat `reasoning_effort`, and `cache_control`, `context_management`, signed
thinking from earlier turns and unknown fields are accepted and ignored. Server tools (web search, code execution,
computer, bash, text editor), `mcp_servers`, `container`, documents and image URLs are refused 400 with the field
named. An image inside a tool result (Claude Code reading an image file) reaches the engine as an image in the user
message after the tool result, so it needs a model and engine that take images.

---

## Hardware recommendations

### Solo / dev (1 node)

| Hardware | Models that fit | Good for |
|---|---|---|
| MacBook M2/M3, 16 GB | 3–7B Q4 | Autocomplete, learning |
| MacBook M3/M4 Pro, 24–36 GB | 7–14B Q4 | Real coding work |
| Mac Mini M4 Pro, 64 GB | up to 32B Q4 | Solo agent-grade |
| Linux + RTX 4090 (24 GB) | up to 32B AWQ | Solo agent-grade, batched |

### Team of ~10 (an example)

| Role | Box |
|---|---|
| Big chat/agent model | Linux + 2× RTX 5090 (64 GB total), 128 GB RAM |
| Code completion #1 | Mac Mini M4 Pro 64 GB |
| Code completion #2 | Mac Mini M4 Pro 64 GB |
| Leader (gateway + router, no GPU needed) | Mac Mini base / NUC |
| Network | 10 GbE switch + cables |

This is a starting shape, not a measured capacity. How many people it carries depends on the model, the context length and how much they send at once: start here, watch [`/loadz`](#watch-how-the-hardware-is-used), and add a worker when the queue stays above zero.

### Larger team / production

- 1× H100 80 GB or 2× A100 80 GB for the flagship model
- 2× Mac Mini for completion
- 1× dedicated leader box

Add workers of the flagship model for throughput; the leader balances between them.

---

## Installation

### Prerequisites — read first

Opod is a **gateway** — it doesn't include an LLM engine. You need one of the six it drives. Pick by what you want to do:
- **llama.cpp** `llama-server` + `rpc-server` — **to pool GPUs**: one model split across machines and vendors (NVIDIA, AMD, Intel, CPU). GGUF anywhere; the engine Opod can also launch for you
- **vLLM** — NVIDIA, AMD (ROCm) and Tenstorrent, Linux only (an Intel XPU image exists; it has not served yet): tensor parallel across the cards of one box, and a Ray gang across NVIDIA machines
- **SGLang** — NVIDIA and Intel Arc (an AMD Instinct image exists; it has not been run); RadixAttention prefix caching; its own multi-node launcher. Linux only
- **Ollama** — **the simplest first run** on one machine (Mac, Linux, NVIDIA, CPU). It serves each model whole on one machine, so it cannot be part of a gang, and Opod refuses tool calls on it; serve agent models through vLLM, SGLang or llama.cpp
- **MLX-LM** — fastest on Apple Silicon, one machine
- **TensorRT-LLM** `trtllm-serve` — NVIDIA only, one node; NVIDIA's own container image

Install steps, run commands and proof per engine: **[docs/ENGINES.md](docs/ENGINES.md)**.

### macOS (Apple Silicon)

```bash
# 1. install an engine — llama.cpp here; any other: docs/ENGINES.md
brew install llama.cpp

# 2. install Opod
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh | sh

# 3. add the install dir to PATH if the installer says so, e.g.:
export PATH="$HOME/.local/bin:$PATH"

# 4. start Opod and serve a model on this machine
OPOD_ENGINE=llamacpp OPOD_DEFAULT_MODEL=llama-3.2-3b-gguf OPOD_PULL_DEFAULT_MODEL=1 opod up
```

### Linux (x86_64 or arm64)

```bash
# 1. install an engine — vLLM on NVIDIA here; llama.cpp for AMD, Intel or CPU: docs/ENGINES.md
pip install vllm

# 2. install Opod
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh | sh

# 3. add install dir to PATH if needed
echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc
source ~/.bashrc

# 4. start the leader, then a worker on this box (in a second terminal)
opod up
opod token create --node
OPOD_ENGINE=vllm OPOD_LOAD_MODEL=llama-3.1-8b opod join "http://127.0.0.1:8080?token=<token>"
```

### What the installer does

1. Detects your OS + architecture (macOS or Linux, arm64 or x86_64; on Windows use WSL2). The Intel Mac build is published but not tested
2. Checks for required shell tools (curl, tar, uname)
3. Looks for an inference engine on PATH (`llama-server`, `vllm`, `trtllm-serve`, `mlx_lm.server`, `ollama`) and, when none is there, names the one to install for your machine
4. When Ollama is the engine, detects the broken Homebrew `ollama` formula on macOS and tells you how to fix it
5. Fetches the **latest release** binary from GitHub Releases
6. Verifies SHA-256 against `checksums.txt` and, when `cosign` is installed, the signature of `checksums.txt` (releases after v0.4.8; a missing or bad signature is refused — see SECURITY.md)
7. Installs to `~/.local/bin/opod`, or `~/bin` when only that one exists (`/usr/local/bin/opod` with sudo when your home is not writable)
8. Creates `~/.opod/catalog/` for your own catalog overrides (the bundled catalog is embedded in the binary)
9. Prints next steps + tells you if PATH needs updating

### Installer flags (after `| sh -s --`)

```bash
--help                  show usage
--version <vX.Y.Z>      install a specific version
--install-dir <path>    install to a specific dir
--no-engine             skip the inference-engine check
--dry-run               show what would happen, no writes
```

### Installer env vars (alternative to flags)

```bash
# pin a specific version (skips the GH API lookup — also avoids the 60/hr rate limit)
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh \
  | OPOD_VERSION=v0.4.10 sh

# install to a custom dir
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh \
  | OPOD_INSTALL_DIR=/opt/opod/bin sh

# skip the inference-engine check (CI, custom engine setups)
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh \
  | OPOD_SKIP_ENGINE=1 sh
```

Install **and** join a cluster in one command:

```bash
curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh | \
    sh -s -- join "https://leader.local:8080?token=<TOKEN>"
```

### Upgrade / uninstall

```bash
# upgrade in place (no need to re-run the installer)
opod update              # downloads the latest release, verifies its checksum (and signature, with cosign), swaps the binary
opod update --check      # just check: exit code 10 when an update is available
opod down && opod up     # then restart the leader if it was running

# uninstall — remove binary, catalog, and data dir
rm -f ~/.local/bin/opod       # (sudo-installed? then /usr/local/bin/opod)
rm -rf ~/.opod                 # catalog + data + config (destructive)
```

### Build from source

```bash
git clone https://github.com/opod-io/opod-core
cd opod-core
go build -o opod ./cmd/opod
./opod version
```

Requires Go 1.27+. See [ARCHITECTURE.md → Build from source](ARCHITECTURE.md#build-from-source) for cross-compile + release builds.

### System requirements

- **macOS** 13+ on Apple Silicon (M1 or newer). Intel Macs not tested.
- **Linux** x86_64 or arm64 (Ubuntu 22.04+, Debian 12+, Fedora 39+, RHEL 9+).
- **Linux + NVIDIA**: NVIDIA driver 535+ (for vLLM); CUDA installed via the standard NVIDIA repos.
- **RAM**: 8 GB minimum, 16+ GB recommended; whatever model you load needs to fit.
- **Disk**: 50 GB for the binary + configs + small model cache; 200+ GB if you'll cache 70B-class models.
- **Network**: outbound HTTPS to GitHub + HuggingFace for downloading.

### Troubleshooting installation

| Symptom | Cause | Fix |
|---|---|---|
| `curl: (22) … 404` from installer | No release yet for your platform | Check https://github.com/opod-io/opod-core/releases ; specify `--version` if needed |
| `command not found: opod` after install | Install dir not on PATH | `export PATH="$HOME/.local/bin:$PATH"` in your shell rc |
| `opod up` works, but chat returns 502 `llama-server binary not found` | Homebrew `ollama` formula on Apple Silicon | `brew uninstall ollama && brew install --cask ollama` |
| `opod up` says "engine not reachable" | Ollama daemon not running | `ollama serve &` (Linux: `sudo systemctl start ollama`) |
| `port :8080 is in use` | Another program listens there | `OPOD_LISTEN=:9000 opod up` (not `:8081`: a worker on the same machine listens there) |
| `already running (pid …)` | This host's leader is up already | `opod status`, or `opod down` first |
| `checksum MISMATCH` | Corrupt download or tampering | Re-run installer; if it persists, file a security report (see SECURITY.md) |
| GH API rate-limited during install | Anonymous GH API limit (60/hr) | Wait, or set `OPOD_VERSION` to a release tag (e.g. `OPOD_VERSION=v0.4.10`) to skip the lookup |

---

## Configuration

Opod follows a strict "no config required for defaults" rule. Every flag has a sensible default. The config file is YAML at `~/.opod/config.yaml`, or use env vars (`OPOD_LISTEN`, `OPOD_DATA_DIR`, …).

### Minimal config

No file is written for you: without one, every setting keeps its default. `opod config path` says where to put it and `opod config show` prints what is in force.

```yaml
# ~/.opod/config.yaml
listen: ":8080"
data_dir: "~/.opod"
auth:
  require_keys: true   # set false for local-only dev mode
```

The initial admin key is auto-generated on first `opod up` and printed to stdout (and saved to `~/.opod/admin.key`) — copy it then. There is no `auth.initial_admin_key` field; the key lives in the SQLite store, not the YAML.

### Full reference

Every field below is parsed by `internal/config/config.go`. Anything not in this list is silently ignored.

```yaml
listen: ":8080"                       # HTTP listen address (used by leader and workers)
external_url: ""                      # public URL printed by `opod up` and embedded in `opod connect` snippets; empty → use listen addr
tls_cert: ""                          # PEM cert; with tls_key the ONE listener speaks TLS (gateway, /admin/v1,
tls_key:  ""                          # probes, the join path). Empty → plain HTTP. Workers trust it via OPOD_LEADER_CA
probe_listen: ""                      # e.g. ":8082" — a SECOND, always-plain listener serving only /healthz,
                                      # /readyz, /loadz, /metrics, so a scraper or autoscaler needs no CA
plain_listen: ""                      # a second, always-plain listener serving the WHOLE API (see OPOD_PLAIN_LISTEN)
data_dir: "~/.opod"                  # root for state.db, models, logs
log_level: "info"                     # debug | info | warn | error
catalog_dir: ""                       # empty → the embedded catalog + override dirs (see OPOD_CATALOG_DIR); a path → ONLY that directory
max_body_bytes: 0                     # request-body cap on /v1/chat/completions and /v1/messages
                                      # (+ /count_tokens) in bytes; 0 → built-in 32 MiB. Fixed caps elsewhere: 8 MiB for
                                      # /v1/embeddings and /v1/rerank, 1 MiB for any other /v1 route
trust_proxy_headers: false            # accepted, but nothing reads it today
block_private_targets: false          # accepted, but has NO effect today: nothing in core reads it

storage:
  type: "sqlite"                      # only sqlite ships today
  dsn: "~/.opod/state.db"
  models_dir: "~/.opod/models"

auth:
  require_keys: true                  # set false to disable API-key auth (dev only)
  admin_token: ""                     # seeded as an admin-scope key on every `opod up` (idempotent) — how a
                                      # manager that provisioned this leader calls /admin/v1 without reading admin.key
  join_token: ""                      # seeded as a node-scope key on every `opod up`, so worker joins survive a
                                      # wiped leader DB. EMPTY BY DEFAULT — there is no built-in shared secret

engine:
  preferred: "ollama"                 # ollama | vllm | sglang | mlx | llamacpp | trtllm (a driver's aliases work too)
  ollama_endpoint:   "http://127.0.0.1:11434"
  vllm_endpoint:     "http://127.0.0.1:8000"
  mlx_endpoint:      "http://127.0.0.1:8080"
  llamacpp_endpoint: "http://127.0.0.1:8089"   # llama-server (single-node or RPC coordinator) — port chosen to avoid Opod leader :8080 and worker :8081
  sglang_endpoint:   "http://127.0.0.1:30000"  # the port a worker launches sglang.launch_server on
  trtllm_endpoint:   "http://127.0.0.1:8000"   # the port a worker launches trtllm-serve on

router:
  default_model: ""                   # empty → auto-pick on first up; this is what model="auto" resolves to
  pull_default_model: false           # false = the leader is ROUTER-ONLY and pulls no model of its own
  heartbeat_max_age_seconds: 30       # a worker whose last heartbeat is older takes no new work (0 → 60 s bound)
  sticky_sessions: true               # legacy boolean; superseded by the TTL below
  sticky_session_ttl_seconds: 0       # >0 → pin (user, model) to its last worker
                                      # for this many seconds (KV-cache reuse)
  placement_allowed_fails: 0          # consecutive engine errors before a worker
                                      # is parked in cooldown (circuit breaker);
  placement_cooldown_seconds: 0       # both must be >0 to enable
  latency_fallback_p95_seconds: 0     # 0 = disabled. When >0, the router
                                       # walks the catalog `fallback:` chain
                                       # for a faster candidate FIRST whenever
                                       # the primary's recent p95 latency
                                       # exceeds this many seconds.
  # vendor fallback (claude-*/gpt-* proxying) left core with ADR-022 — nothing leaves your network
observability:
  otlp_endpoint: ""                   # e.g. http://localhost:4318 — empty disables tracing (no-op overhead)
  response_cache:
    enabled: false                    # cache embeddings responses by request hash
    driver: "memory"                  # memory | sqlite
    max_entries: 0                    # memory driver only; 0 → 1000
    default_ttl_seconds: 0            # 0 → 24h

placement:                            # memory lifecycle for this node's local engine
  exclusive: false                    # true → one resident model per machine: every
                                      # load evicts all other non-pinned models first
  reserve_percent: 20                 # % of total RAM held back from the admission
  drain_timeout_seconds: 30           # max wait for in-flight requests before an
                                      # eviction unloads anyway

surfaces:
  managed: false                      # true (OPOD_MANAGED=1) = run by an external manager: the store becomes an
                                      # in-memory cache unless OPOD_STORAGE_DSN names one, and the banner says so.
                                      # A file that still carries the retired `ui`/`egress`/`callbacks` keys loads fine
```

There is no `observability.guardrails:` and no `observability.callbacks:` key: the leader runs no guardrail
(prompt checks are a gateway's job) and the callback sinks left with ADR-022. Beyond this file, a manager steers a leader or a worker through the
**process-environment contract** — `internal/config/env.go`, exported as a table for a manager as
`leader.EnvContract` (`internal/leader/contract.go`) and reproduced below. A test (`TestEnvSurfaceOutsideConfigIsTheAllowlist`) fails
when library code reads a variable that is not on it, so the list is the whole surface, and `TestReadmeEnvTableIsTheContract` fails when the table below and the code disagree.

### Environment variables

**Overrides for a `config.yaml` field** (env wins over the file, the file wins over the default):

| Var | Overrides |
|---|---|
| `OPOD_LISTEN` | `listen` |
| `OPOD_TLS_CERT` / `OPOD_TLS_KEY` | `tls_cert` / `tls_key` — both set = the leader's listener speaks TLS |
| `OPOD_PROBE_LISTEN` | `probe_listen` — the second, always-plain probe listener (`/healthz`, `/readyz`, `/loadz`, `/metrics`) |
| `OPOD_PLAIN_LISTEN` | `plain_listen` — a second, always-plain listener serving the **whole** API (the main listener's own handler), for a load balancer that cannot originate TLS to the leader's certificate. Clear text: bind it only where the network decides who connects. Unset = off |
| `OPOD_DATA_DIR` | `data_dir` |
| `OPOD_STORAGE_DSN` | `storage.dsn` (also what gives a managed leader a durable store) |
| `OPOD_LOG_LEVEL` | `log_level` |
| `OPOD_EXTERNAL_URL` | `external_url` |
| `OPOD_MAX_BODY_BYTES` | `max_body_bytes` |
| `OPOD_TRUST_PROXY_HEADERS` | `trust_proxy_headers` |
| `OPOD_BLOCK_PRIVATE_TARGETS` | `block_private_targets` — accepted, but has no effect today: do not rely on it to block private addresses |
| `OPOD_ENGINE` | `engine.preferred` |
| `OPOD_OLLAMA_ENDPOINT` / `OPOD_VLLM_ENDPOINT` / `OPOD_SGLANG_ENDPOINT` / `OPOD_MLX_ENDPOINT` / `OPOD_LLAMACPP_ENDPOINT` / `OPOD_TRTLLM_ENDPOINT` | the corresponding `engine.*_endpoint` |
| `OPOD_VLLM_API_KEY` | bearer token sent to a vLLM server (no YAML equivalent). The old unprefixed `VLLM_API_KEY` still works as a deprecated fallback; the prefixed form wins when both are set |
| `OPOD_REQUIRE_KEYS` | `auth.require_keys` (`1/true` or `0/false`) |
| `OPOD_ADMIN_TOKEN` | `auth.admin_token` — seeded as an admin-scope key at every `opod up` |
| `OPOD_JOIN_TOKEN` | `auth.join_token` — on a leader, seeded as a node-scope key, so joins survive a wiped leader DB; on a worker, the token `opod join` presents when its URL has no `?token=` (which keeps it out of the process list) |
| `OPOD_DEFAULT_MODEL` | `router.default_model` |
| `OPOD_PULL_DEFAULT_MODEL` | `router.pull_default_model` — `1` lets the leader pull that model into its own engine |
| `OPOD_HEARTBEAT_MAX_AGE_SECONDS` | `router.heartbeat_max_age_seconds` (default 30; `0` falls back to a 60 s bound) |
| `OPOD_STICKY_SESSION_TTL_SECONDS` | `router.sticky_session_ttl_seconds` |
| `OPOD_LATENCY_P95_SECONDS` | `router.latency_fallback_p95_seconds` — when primary p95 exceeds this, prefer a faster fallback. 0 = disabled (default) |
| `OPOD_PLACEMENT_ALLOWED_FAILS` / `OPOD_PLACEMENT_COOLDOWN_SECONDS` | `router.placement_allowed_fails` / `router.placement_cooldown_seconds` — the per-worker circuit breaker; both must be > 0 |
| `OPOD_OTLP_ENDPOINT` | `observability.otlp_endpoint` (OTLP/HTTP collector URL or bare `host:port`). A URL path is kept as a prefix: `/v1/traces` is added after it unless it already ends in it (`…/otel` → `…/otel/v1/traces`). Headers: `OPOD_OTLP_HEADERS` |
| `OPOD_EXCLUSIVE` | `placement.exclusive` (truthy `1/true`) — one resident model per machine |
| `OPOD_PLACEMENT_RESERVE_PERCENT` | `placement.reserve_percent` (default 20) |
| `OPOD_PLACEMENT_DRAIN_TIMEOUT_SECONDS` | `placement.drain_timeout_seconds` — eviction drain bound (default 30) |
| `OPOD_MANAGED` | `surfaces.managed` — `1` = run by an external manager (in-memory store unless `OPOD_STORAGE_DSN`, banner reads `Mode: managed`, keeps accepting for 5 s after `SIGTERM`) |

**The process-environment contract** (`internal/config/env.go`): variables that steer a leader, a front door
or a worker and have **no YAML equivalent** — this is the surface a control plane or a systemd unit renders.
`side` says which process reads it.

| Var | Side | What it does |
|---|---|---|
| `OPOD_PLAN_FILE` | leader | the mounted plan the leader serves within (default `/etc/opod/plan.json`; absent = standalone) |
| `OPOD_AUTH_FILE` | leader | the mounted auth snapshot — keys, `requireKeys`, key tombstones (`revokedKeys`), `issuedAt`, the worker-certificate policy (default `/etc/opod-auth/auth.json`; `off` = no watcher) |
| `OPOD_POLICY_FILE` | leader | the mounted policy snapshot — routing weights, access log, the auth snapshot's optional age bound (`auth.maxSnapshotAgeSec`), the admission gate — a request waits for a free worker slot, ranked by class (`admission.holdMs`, `admission.maxHeld`, and per request class `admission.classes[]{name, holdMs, maxHeld, maxShare}`) (default `/etc/opod-auth/policy.json`; `off` = no watcher) |
| `OPOD_COORDINATOR_NODE` | leader | pin the llama.cpp RPC coordinator to a node id (`local` = the leader itself). Default: the worker with the most **GPU** memory, falling back to host RAM for a worker with no card |
| `OPOD_OTLP_LOGS_ENDPOINT` | leader | the leader's own log records over OTLP/HTTP, beside stderr (URL or bare `host:port`). A URL path is kept as a prefix: `/v1/logs` is added after it unless it already ends in it (`https://gw.example.com/otel` → `…/otel/v1/logs`). Bounded queue, never blocks. Empty = off |
| `OPOD_OTLP_HEADERS` | leader | headers for the leader's trace and log exports (`OPOD_OTLP_ENDPOINT`, `OPOD_OTLP_LOGS_ENDPOINT`), `k=v,k=v` (the `OTEL_EXPORTER_OTLP_HEADERS` form), e.g. `Authorization=Bearer <token>`. A value may hold `=` but not `,`, and is sent as written (no percent-decoding). Unset = none. A value that is not `k=v` turns that export off with a warning; the leader still starts. So does an endpoint that is not a usable URL |
| `OPOD_USAGE_OTLP_ENDPOINT` | leader | OTLP/HTTP logs URL the leader pushes one usage record per request to (e.g. `http://collector:4318/v1/logs`); a record leaves the queue only on a 2xx. Empty = records are held in the bounded queue and nothing is sent |
| `OPOD_USAGE_OTLP_HEADERS` | leader | headers for that push, `k=v,k=v` (the `OTEL_EXPORTER_OTLP_HEADERS` form), e.g. `Authorization=Bearer <token>` |
| `OPOD_USAGE_QUEUE_MB` | leader | the usage queue's size in MiB (default 64): each record's encoding plus its slot. Past it the oldest record is dropped and counted (`opod_usage_dropped_total`) |
| `OPOD_TRACE_SAMPLE_RATIO` | leader | the share of the traces the leader starts that it records, `0`–`1`, when `OPOD_OTLP_ENDPOINT` is set; unset = `1` (every request). A request that arrives with a `traceparent` follows its caller's sampling decision whatever the ratio. Anything else fails the start |
| `OPOD_ROLE` | leader | `leader` (default), `gateway` — a front door that serves `/v1` only for one endpoint (`opod up --role gateway`) — or `door`, one URL for many endpoints chosen by `model` (`opod up --role door`) |
| `OPOD_LEADER_URL` | leader | the leader a **gateway** mirrors and pushes to (`http://host:8080`); required with `OPOD_ROLE=gateway` (`--leader`) |
| `OPOD_GATEWAY_ID` | leader | this door's name in the leader's door count; unset = the hostname |
| `OPOD_DOOR_ROUTES` | leader | the routes file a **door** watches, `{revision, routes[{alias, upstream, model, ca}]}`; required with `OPOD_ROLE=door` (`--routes`) |
| `OPOD_VERTEX` | leader | `1` = also serve a Vertex AI custom container: `POST` on `AIP_PREDICT_ROUTE` (`{instances, parameters}` → `{predictions}`, or a chat body passed through) and `GET` on `AIP_HEALTH_ROUTE`. Vertex's IAM authenticates the caller, so these routes take no key; usage rows say protocol `vertex` |
| `AIP_PREDICT_ROUTE` | leader | the predict route Vertex sets on its container; default `/v1/vertex:predict` |
| `AIP_HEALTH_ROUTE` | leader | the health route Vertex sets on its container; default `/v1/vertex/health` |
| `OPOD_ACCELERATOR` | worker | the vendor the manager placed this worker on (`nvidia\|amd\|intel\|tt\|none`); unset = what the worker detects |
| `OPOD_ENGINE_FLAGS` | worker | JSON map of engine flags from the plan (`tp`, `max_model_len`, `ctx`, `ngl`, …) |
| `OPOD_ADAPTERS` | worker | JSON list of LoRA adapters `[{name, source, rank}]`, served as `<model>:<name>` |
| `OPOD_KV_EVENTS` | worker | `1` = vLLM or SGLang publishes its prefix-cache events on localhost and the worker reports block hashes on its heartbeat, so the leader can route by what a worker holds. On the head worker of a vLLM Ray or SGLang gang the leader starts the gang's engine with the publisher, and the head's blocks are scored for the gang |
| `OPOD_SLEEP_MODE` | worker | `1` = vLLM starts with sleep mode on (the sleep autoscale tier) |
| `OPOD_WORKER_ROLE` | worker | `prefill` \| `decode` for disaggregated serving; unset = a whole worker |
| `OPOD_DRAIN_SECONDS` | worker | how long a stopping worker lets the requests already running on it finish (it says goodbye at once; the engine stops when nothing is in flight or the bound passes). `0` = stop at once; unset = `10`. Give the pod a longer grace period |
| `OPOD_KV_TIER` | worker | `cpu` \| `peer`: the tier below VRAM the engine keeps its KV cache in, stated on registration; with `peer` the leader counts a prefix a sibling peer holds as a peer hit for this worker. Unset = VRAM only |
| `OPOD_GANG_PART` | worker | `<gang>/<index>`: the place in a gang this worker was started for (0-based, in the plan's order), `<gang>/@<node>` for a part the scheduler placed (the plan's part on that node), or `<gang>/*` for a part with no known place. When a leader re-forms a gang its plan declares, it sends the parts in the plan's order with the plan's head as the coordinator, and waits until every part has registered. Unset = not a gang part |
| `OPOD_PLAN_REVISION` | worker | the plan revision this worker process was started for; the leader splits traffic per revision |
| `OPOD_ADVERTISE_ADDR` | worker | the `host:port` the leader should dial (overlay / multi-NIC hosts) |
| `OPOD_BIND_ADDR` | worker | the `host[:port]` the worker listens on, and the host its llama.cpp gang processes (`rpc-server`, the `llama-server` coordinator) bind, when the advertised address is not one this host owns (NAT, a port forward). Unset = the advertised address. `0.0.0.0` is taken only when you set it, with a warning: llama.cpp's `rpc-server` has no authentication |
| `OPOD_NODE_ID` | worker | a stable node id across restarts (else `node.yaml`, else `POD_NAME`, else random) |
| `POD_NAME` | worker | the pod's name, injected by any Kubernetes manifest; a worker with no `OPOD_NODE_ID` and no `node.yaml` takes `n_<pod name>` as its id rather than a random one per restart |
| `OPOD_LEADER_CA` | worker | PEM certificate the worker trusts for a TLS leader — exactly that one |
| `OPOD_NODE_CERT` / `OPOD_NODE_KEY` | worker | the client certificate this worker presents to its leader; its SPIFFE SAN `spiffe://<domain>/opod/node/<id>` **is** the worker's identity (feature `mtls`). With it set, `opod join <leader-url>` needs no `?token=`: the worker mints the secret the leader signs its calls back with and hands it over in the register |
| `OPOD_VRAM_BUDGET_GB` | worker | the slice of the card this worker may use (shared placement); also `opod join --vram-budget` |
| `OPOD_CARD_MIB` | worker | the card's memory in MiB, as the manager measured it. The engine launch turns `OPOD_VRAM_BUDGET_GB` into the engine's own memory knob against it (feature `card_mib`). Unset → `nvidia-smi` is asked, and a host without it (AMD, Intel) starts the engine with no budget applied |
| `OPOD_GPU_INDEX` | worker | the device index the worker was pinned to (informational; also `opod join --gpu`) |
| `OPOD_LOAD_MODEL` / `OPOD_LOAD_REPO` / `OPOD_LOAD_FILE` | worker | the catalog id this worker loads itself once its engine answers, with `OPOD_LOAD_REPO` / `OPOD_LOAD_FILE` overriding the catalog's repo and file. No call to its own API |
| `OPOD_FETCH_RESULT` | worker | a path `opod fetch` writes its result to once the weights are in the cache: one JSON line (`adminapi.FetchResult`) — the path, and whether the repository publishes a model-transparency signature (`model.sig`): `unsigned`, `unverified` or `unknown`. A manager points it at `/dev/termination-log` to read the result from the pod's status. The signature is looked for, **not verified** |
| `OPOD_CATALOG_DIR` | both | a catalog directory merged over the catalog embedded in the binary. Every source that exists is merged by id and a later one wins: embedded → `/usr/local/share/opod/catalog` → `/usr/share/opod/catalog` (.deb/.rpm) → `$OPOD_CATALOG_DIR` → `~/.opod/catalog` (most authoritative). Nothing else is searched — not `./catalog`, not a `catalog/` beside the binary. `catalog_dir` in `config.yaml` is a different switch: it reads that one directory **alone** |
| `OPOD_CATALOG_PUBKEY` | both | a [minisign](https://jedisct1.github.io/minisign/) public key — the base64 line, or a file holding it. A catalog file with a `<file>.minisig` beside it must verify against this key; one that does not is **always refused**. The embedded catalog is never checked. Unset → signatures are ignored |
| `OPOD_CATALOG_REQUIRE_SIGNED` | both | `1` → a directory catalog file with **no** signature is refused too (needs `OPOD_CATALOG_PUBKEY`) |
| `OPOD_SKIP_SOURCE_CHECK` | both | `1` → never HEAD-check a model's upstream (air-gapped mirrors) |
| `OPOD_MODEL_REVISION` | both | pin the model's Hub revision (commit sha, tag or branch); cached under `<repo>@<rev>` so two revisions coexist. Empty = `main`, which moves |
| `OPOD_MODEL_SHA256` | both | the expected sha256 of the model file; a mismatch removes the file and fails the load |
| `HF_TOKEN` | both | Hugging Face token for gated repositories |
| `HF_ENDPOINT` | both | Hugging Face Hub base URL (a mirror); default `https://huggingface.co` |
| `HF_HOME` | worker | where the Hugging Face library an engine pulls with keeps its files; the worker reads the served model's `generation_config.json` there. Default `~/.cache/huggingface` |
| `HF_HUB_CACHE` | worker | that library's cache directory itself, when it is not `HF_HOME/hub` |

A few more are read outside that contract, by the CLI rather than by a serving process:
`OPOD_MODELS_DIR` (the default `--dir` for `opod fetch` and `opod cache`), `OPOD_TOKEN` and `OPOD_BASE_URL`
(which key and leader the CLI talks to — the admin verbs too: `shard *`, `model ps|load|unload|move`, `model add --node`, `node drain|undrain|sleep|resume|remove`, `status`, `cache responses`, `config show`), `OPOD_API_KEY` and `OPOD_BATCH_INPUT_URL` / `OPOD_BATCH_OUTPUT_URL` /
`OPOD_BATCH_ERROR_URL` (for `opod batch run`), `OPOD_UNLOAD_ON_EXIT`, `OPOD_NO_COLOR` / `NO_COLOR`, and `EDITOR`
(for `opod config edit`).

### Not yet configurable (roadmap)

These features are mentioned elsewhere in this README but have no YAML knob today. The list is here so you don't waste time guessing.

- **Mesh backend selection** — only the LAN backend ships today; there are no `mesh.*` config keys. The `tailscale` (tsnet) backend has an interface defined in `internal/mesh/` but no implementation.
- **OIDC / SSO** — out of scope for core (see [Deliberately out of scope](#deliberately-out-of-scope)). `internal/auth/` ships API keys only.
- **Automatic replication / a placement policy engine** — `internal/scheduler/` ships gang orchestration, the part-count picker, GGUF distribution and `model move`; nothing decides on its own that a hot model needs a second replica, or moves one to balance a fleet. That is deliberate — an external manager owns capacity (ADR-022). What *is* tunable today: `placement.*` (admission, reserve, drain), `router.placement_allowed_fails` / `placement_cooldown_seconds` (the circuit breaker), and the load-aware routing weights a manager mounts in the policy snapshot (`routing.kvWeight`, `kvSaturationPct`, `prefixAffinity`, and `stickyTtlSeconds`, which overrides `router.sticky_session_ttl_seconds` live).
- Replication and a **mesh backend** (above) are the two real gaps. `/metrics` is no longer one of them: it is served on the main listener *and*, when `probe_listen` / `OPOD_PROBE_LISTEN` is set, on a second always-plain port beside `/healthz`, `/readyz` and `/loadz`. What is still missing there is a way to serve *only* metrics, or to authenticate them.
- **Per-node config** — `~/.opod/node.yaml` records the last join (node id, leader URL, address, time — never the token), but only the node id is read back, by the next `opod join`; it holds no settings. A worker takes its engine endpoints from its own `config.yaml` or env vars.

### Per-node engine override

Workers run their own engine binary. To point a worker at a non-default endpoint, set env vars before `opod join`:

```bash
OPOD_ENGINE=vllm OPOD_VLLM_ENDPOINT=http://127.0.0.1:8000 opod join "http://leader:8080?token=..."
```

---

## Cluster operations

### Start the leader

```bash
opod up
```

Re-running it after a stop reuses the store and the admin key (saved in `~/.opod/admin.key`). One leader runs per data directory and port: a second `opod up` refuses with `already running (pid …)`, or with `port :8080 is in use` when another program holds the port.

### Add a node

1. On the leader: `opod token create --node`
2. On the new machine: `curl -fsSL https://raw.githubusercontent.com/opod-io/opod-core/main/installer/install.sh | sh -s -- join "<leader-url>?token=<token>"` (keep the quotes: `?` is a glob in zsh)

The token is a node-scoped key (`sk-orc-<your-key>`): the shared secret between leader and worker, so mint it only on a network you trust and give it an expiry with `--ttl` if you like. The new node registers with the leader over HTTP, heartbeats every 5 s, and from then on signs its calls with a per-node HMAC. `opod join --gpu <index> --vram-budget <GB>` pins the worker to one GPU and a memory budget when several workers share a machine.

A node id belongs to the key that first registered it: a second worker that presents the same id with a **different** node key is refused `node <id> is bound to a different key`, so one token cannot take over another's node. A worker that joins with a client certificate (`OPOD_NODE_CERT` / `OPOD_NODE_KEY`, SPIFFE id `spiffe://<domain>/opod/node/<id>`) needs no token: the certificate names the node, it takes over a node a token bound before certificates were checked, and no token acts as a node a certificate registered while the leader checks certificates. An admin key acts as any node.

Each worker answers `GET /readyz` on its own port (`:8081`): `200` only while the leader accepts it and its engine answers. Use it as the worker's readiness check.

### Remove a node

```bash
opod node drain <node-id>   # no new requests or shard parts go to it; what is in flight finishes
opod node undrain <node-id> # changed your mind: back in rotation
opod node remove <node-id>  # forget it
opod node sleep <node-id>   # vLLM started with OPOD_SLEEP_MODE=1: give the GPU memory back, keep the engine running; the next request wakes it
opod node resume <node-id>  # wake it now
```

A drained node stays drained — across heartbeats and a worker restart — until you `undrain` it. `opod node ls` shows the state the leader acts on: `draining` for a drained node, `lost` for one whose heartbeats stopped (`router.heartbeat_max_age_seconds`), `engine-silent` for one that heartbeats but whose engine has not answered it for that long (it gets no new requests until the engine answers again; a single slow answer changes nothing), whatever the stored row says. `drain`, `undrain` and `remove` go through the running leader — so its router forgets a removed node's cached connection, cooldown and placements at once — and write the store directly only when no leader answers; each says which it did. A sharded model with a part on it stops serving, and when every worker that holds a model is drained, requests for that model get `503` with `Retry-After` and a message that says it is a drain — other models on the same leader keep serving.

### Move a model to another worker

```bash
opod model move llama-3.2-3b --from <node-id> --to <node-id>
```

Another worker takes over a whole (non-sharded) model, and no request fails or waits for a cold load, because the two **overlap**: the target loads the model itself while the source keeps serving; only when the target's own heartbeat shows it serving does the router stop choosing the source; requests already on the source finish (`placement.drain_timeout_seconds`); then the source unloads. A target that never serves (30 minutes by default — a cold target downloads the weights inside that) is unloaded again and **the source is left serving, untouched**. The command prints each step when the move ends; the same steps are events `model.move_started|loaded|flipped|drained|finished|aborted` while it runs.

It refuses up front what cannot work, with the reason: the source does not hold the model, or serves LoRA adapters of it (drop them first — a move does not carry adapters); the target takes no new work (drained, lost), cannot hold the model **beside** what it already has (the model is resident twice during the overlap — the message has the numbers), or runs a one-model-per-process engine (vLLM, SGLang, llama.cpp) that already serves another model, which a load would stop — both models are named; a sharded model (rebuild the gang with `opod shard create`).

What it is not: no KV cache moves, so a conversation the source was serving recomputes its prompt on the target at its next turn (slower first token, same answer). An Ollama source keeps the weights installed after the unload; its placement is marked `released` — not routed to, also after a leader restart — until the model is loaded there again or the weights are removed, and the command says so. A move needs the running leader from start to end (there is no store-only path, unlike `node drain`); a leader that restarts mid-move abandons it safely — the source serves again and the target's copy is simply a second replica.

**The node's weight cache.** Models are pulled once per node into `$OPOD_MODELS_DIR` and shared by every worker on it.
`opod cache` is how that space is reclaimed safely: it only ever considers files this binary fetched (each carries a
marker written at download time), it takes the same per-file lock a download takes, and it defaults to a dry run.

```bash
opod cache ls                                   # what is cached, what is ours, when it was last used
opod cache prune --keep qwen3-14b-q4.gguf       # what would go if nothing else referenced it
opod cache prune --keep … --min-age 24h --apply # actually delete, oldest unused first
```

A file nothing references still survives until it has gone unused for `--min-age`, so a rollback inside that window
finds its weights warm. A file without that marker is never deleted, whatever the disk pressure.

Pinned revisions live one level down, in `<repo>@<rev>/`, and both commands reach them. A pinned GGUF is listed and
pruned like any other file (`org-model@v1/model-q4.gguf`). A safetensors snapshot (`opod fetch --snapshot`) is **one
entry** with the directory's total size: it is pruned whole — under every one of its files' locks — or not at all, and
one file in it that this binary did not write leaves the whole directory alone. `--keep` takes a file name (kept wherever
it is cached), a path under the models directory, or a snapshot directory name (`org-model@<rev>`).

### End-to-end multi-node walkthrough

This walkthrough gives each machine its **own whole model** — the router sends each request to the machine that holds its model. To make two machines serve **one** model together, use a gang instead: the [Pool your GPUs](#-pool-your-gpus-one-model-across-machines) steps above, and [Sharded models](#sharded-models-split-one-brain-across-multiple-machines) below.

For a leader that serves a small model itself (llama.cpp on a Mac) and one NVIDIA worker (vLLM) on the same LAN:

```bash
# === on the leader machine (a Mac) ===
brew install llama.cpp
OPOD_ENGINE=llamacpp OPOD_DEFAULT_MODEL=llama-3.2-3b-gguf OPOD_PULL_DEFAULT_MODEL=1 opod up
opod token create --node           # in another terminal: prints the worker join token

# === on the worker machine (Linux + NVIDIA) ===
pip install vllm
OPOD_ENGINE=vllm OPOD_LOAD_MODEL=llama-3.1-8b opod join "http://<leader-host>:8080?token=<token>"
# the worker starts `vllm serve` and reports llama-3.1-8b on its heartbeat

# === back on the leader ===
opod node ls                        # both nodes visible
# requests for "llama-3.2-3b-gguf" stay on the leader
# requests for "llama-3.1-8b" go to the worker automatically

# === from your laptop ===
curl http://<leader-host>:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-orc-..." -H "Content-Type: application/json" \
  -d '{"model":"llama-3.1-8b","messages":[{"role":"user","content":"hi"}]}'
# served by the worker, transparently
```

### Sharded models (split one brain across multiple machines)

For a model too large to fit on any single machine, Opod can split it across N workers using `llama.cpp`'s RPC backend. Opod orchestrates the whole thing — no SSHing into each box.

**Prereqs:**
- `llama-server` on PATH on whichever machine runs the coordinator — by default the shard worker with the most **GPU** memory, so install llama.cpp there (`brew install llama.cpp`, or your distro's build).
- `rpc-server` on PATH on every worker that will host a part. (At time of writing this needs a source build of llama.cpp with `-DGGML_RPC=ON`; the Homebrew bottle doesn't include it. The `opod-worker-llamacpp-*` container images carry the pair already.)
- A catalog entry with `sharding.required: true`. `source.type: file` + `source.path` is a local GGUF the leader can read (the bundled `llama-3.3-70b-sharded` entry, in [`pkg/catalog`](pkg/catalog), is that shape); a `huggingface` source with a `file:` is downloaded for you by the coordinator's host. Only that host gets the file.
- N workers already joined and `ready` (`opod node ls`).

**One command on the leader:**

```bash
opod model add llama-3.3-70b-sharded
# auto-detects sharding.required=true → delegates to `opod shard create`

# or explicitly:
opod shard create llama-3.3-70b-sharded 2
```

What Opod does:

1. Picks 2 workers — one with a GPU before one without, then the biggest card, then the most RAM — and refuses up front, with the numbers, if it cannot find them
2. Picks the coordinator host — the shard worker with the most GPU memory, or the one named by `head` in `POST /admin/v1/shards/create` / `OPOD_COORDINATOR_NODE`
3. Sends `POST /v1/process/start` to every OTHER worker → launches `rpc-server -p 50052`, and waits for each to be TCP-reachable (readiness probe). The coordinator's own worker runs no rpc-server: llama-server serves that part's layers on its host's GPU, so one card never holds two parts (with `OPOD_COORDINATOR_NODE=local` the coordinator is no part and every worker runs one)
4. On the coordinator host, launches `llama-server -m <gguf> --rpc <worker2>:50052 --port 9001 --metrics` — `--rpc` lists the other parts
5. Waits for the coordinator to be reachable
6. Persists shard rows + a `placements` row pointing the model at the coordinator
7. The Router routes any request for `llama-3.3-70b-sharded` to that gang's coordinator, which fans out to the rpc-server parts internally

**Manage from the CLI:**

```bash
opod shard ls                              # show every part + coordinator, per gang
opod shard remove llama-3.3-70b-sharded    # stops coordinator + every rpc-server, deletes rows
```

**Several gangs of one model.** A *gang* is one complete serving copy — N parts plus the coordinator that
fronts them — and a model may have several. A second gang is throughput, not a bigger model, and the router
picks the least loaded gang whose coordinator is ready:

```bash
opod shard create llama-3.3-70b-sharded --nodes a,b            # the default gang
opod shard create llama-3.3-70b-sharded --gang g1 --nodes c,d  # a second copy; the first keeps serving
opod shard remove llama-3.3-70b-sharded --gang g1              # removes that one only
```

A create **without** `--gang` still replaces every gang of the model — what it has always meant.
`DELETE /admin/v1/shards/{model_id}/{gang_id}` is the API half.

**Which engine splits the model** is the catalog entry's `sharding.engine`: `llamacpp` (RPC parts, layer-split,
the default), `vllm` (a Ray cluster — real tensor *and* pipeline parallelism, `--tp` / `--pp`), or `sglang`
(SGLang's own distributed launcher, rank 0 serving the group). llama.cpp has no tensor split, so `--tp 2` on
an RPC gang is refused and says which backends have one.

Every create is checked before anything is touched — the model must be a sharded catalog entry, `--nodes` must name
workers the leader knows, and the split must fit the backend (vLLM and SGLang need `tp × pp` = the gang's GPUs). A
refused create answers 409, changes nothing (the model's serving gangs keep serving) and names the shapes that fit.
`opod shard create <model> … --dry-run` runs the same check and prints what would form, sending nothing.

`opod shard create <model> --nodes a,b,c` pins the parts to named workers instead of letting Opod pick; the same routes are `GET|POST|DELETE /admin/v1/shards…` for a manager.

`opod shard create <model>` with no count picks one: the smallest number of equal parts that fits the live workers' free memory — 1 when the model fits one worker, never more parts than workers or than the model's layers — and prints what it picked and why; when nothing fits it refuses and names the numbers. This is a default of the command only. A count, `--nodes` or `--tp`/`--pp` you give is sent untouched, and `POST /admin/v1/shards/create` never picks: a body without a count means the catalog's `default_shards`.

**Caveats:**
- Shard crash recovery is automatic for up to 5 restarts with exponential backoff (1s, 2s, 4s, 8s, 16s). After that the process enters `crashloop` state and the admin must intervene — typically by re-running `opod shard create`. Both `rpc-server` and the `llama-server` coordinator restart this way. See `internal/agent/supervisor.go`.
- The coordinator runs on the shard worker with the most **GPU memory** — it holds the KV cache, and picking by host RAM once put it on an 8 GB card behind a 31 GB host and llama.cpp died allocating its KV buffer. The leader runs it only when the shard set has no workers. `OPOD_COORDINATOR_NODE=<node-id>` pins it (`local` forces the leader), and `POST /admin/v1/shards/create` can name a `head`.
- When you give a count, the *parts* go to the strongest workers (a GPU first, then the biggest card, then the most RAM) whatever they already hold; name them with `--nodes` to choose. With no count, the picker reads free memory (above).

### List nodes

```bash
opod node ls
# ID             HOSTNAME             OS/ARCH      ADDRESS                STATE      LAST HB
# local          mac-studio-1         darwin/arm64 127.0.0.1:8080         ready      2026-06-01T10:12:44Z
# n_abc123       mac-mini-1           darwin/arm64 192.0.2.50:8081        ready      2026-06-01T10:12:43Z
# n_def456       gpu-tower            linux/amd64  192.0.2.51:8081        draining   2026-06-01T10:12:42Z
# n_ghi789       lab-mac              darwin/arm64 192.0.2.52:8081        lost       2026-06-01T10:06:40Z
```

`STATE` is what the leader acts on, computed at read time from the row: `ready`, `joining`, `draining`,
`lost` (heartbeats stopped) or `engine-silent` (still heartbeating, but its engine has not answered it for
the heartbeat bound). `LAST HB` is the last heartbeat's time (RFC 3339). `opod node ls --json` prints the same rows.

### Inspect a node

```bash
opod node show n_abc123
```

Prints its state and last heartbeat, platform and memory, address, and the models its engine has loaded. Add `--json`
for every field of the record.

---

## Managing models

### Browse the catalog

```bash
opod model search coding
opod model search vision
```

### Add a model

```bash
opod model add qwen3-coder-30b                  # from catalog
opod model add hf:Qwen/Qwen3-32B-AWQ            # from HuggingFace (scheme prefix)
opod model add ollama:phi3:mini                 # any Ollama tag
opod model add file:/abs/path/my-finetune.gguf  # pre-downloaded GGUF
opod model add --file ./my-model.yaml           # from a user-supplied catalog YAML
```

**Four ways to install a model:**

1. **Curated catalog** — the 49 entries embedded from `pkg/catalog` (`opod catalog ls`). Hardware-floor checks apply.
2. **Scheme prefix** (`hf:` / `ollama:` / `file:`) — one-liner for anything the engine supports; no hardware check.
3. **`--file <my.yaml>`** — install from a user-written catalog YAML. The file is copied into `~/.opod/catalog/` so it persists and shows up in `opod model search` / `info` next run.
4. **Drop-in dir** — write a YAML to `~/.opod/catalog/<id>.yaml` directly, then `opod model add <id>` treats it like a built-in entry. Same schema as `pkg/catalog/*.yaml` (`id`, `display_name`, `source.{type,repo,ollama_name,path}`, `hardware`, `capabilities`).

This:
1. Checks the entry's `hardware.min_ram_gb` (and `min_vram_gb`) against the cluster — an install that overshoots the floor is refused with a clear error. Pass `--force` to override (e.g. when you know swap or a quantization knob will save you).
2. **Verifies the upstream exists** — a 5s HEAD against the Ollama registry / HuggingFace. A typo'd `hf:owner/repo` or renamed tag is refused immediately with the URL that 404'd, instead of "succeeding" and failing later at engine launch. Network trouble only warns (never blocks); `OPOD_SKIP_SOURCE_CHECK=1` for air-gapped mirrors. `--dry-run` shows the same check as a "Source check" row.
3. Records the model in the registry
4. Pulls the weights — on this node's engine, or on each worker named by `--node a,b` (a worker whose engine serves one model per process is refused, naming both models, unless you add `--force`). Every pull is atomic. An interrupted download resumes only when you pinned the file's digest (`OPOD_MODEL_SHA256`, or `opod fetch --sha256`), because only then can the result be checked; without one it starts over
5. Launches or asks the engine for the model, and for an entry with `sharding.required: true` hands off to `opod shard create`
6. The gateway serves it as soon as a heartbeat reports it loaded

### List active models

```bash
opod model ls
# ID                     STATUS     SOURCE                         INSTALLED
# qwen-coder-14b         ready      ollama:qwen2.5-coder:14b       2026-06-01T10:12:44Z
# qwen3-30b              ready      ollama:qwen3:30b               2026-06-02T08:03:10Z

opod model ps          # what is resident in engine memory right now, and how much is free
```

### Load, unload, and pin (memory lifecycle)

Installed ≠ resident: a model on disk loads into RAM on its first request. The
memory commands control what occupies RAM *right now*, with admission control
so a machine is never overcommitted:

```bash
opod model load qwen-coder-14b         # bring into RAM now; REFUSES if it doesn't fit
opod model load qwen-coder-14b --swap  # evict least-recently-used models to make room
opod model load nomic-embed-text --pin # pinned: never evicted, no idle TTL
opod model unload qwen-coder-14b       # drain in-flight requests, then release RAM
```

How it works:

- **Admission** checks the model's footprint (weights + ~20% overhead) against
  (total minus a 20% OS reserve, tunable via `placement.reserve_percent`).
- **`--swap`** evicts only as many models as needed, least-recently-used first
  (by each model's last request), never pinned ones. Victims are **drained** — the router
  stops sending them requests and in-flight ones finish (up to
  `placement.drain_timeout_seconds`, default 30) — then unloaded and
  audit-logged (`model_evicted`). Evicted models stay installed and reload on
  demand.
- **Loaded/pinned models are remembered** (desired placements in SQLite) and
  restored in priority order on the next `opod up`.
- **`opod up --exclusive`** (or `placement.exclusive: true`, or
  `OPOD_EXCLUSIVE=1`) enforces one resident model per machine: every load
  evicts all other non-pinned models first. Good for single-GPU boxes.
- **`opod down` releases memory by default** — it's a deliberate teardown.
  Ctrl-C of `opod up` keeps models warm for fast dev restarts (Ollama's
  ~5-min idle TTL frees them anyway); opt into immediate release there with
  `--unload-on-exit`.

> Residency reporting requires Ollama today. Other engines degrade gracefully:
> processes are killed (memory freed) on shutdown by the process supervisor.

### Pick a container image for a model

Workers also ship as container images — one engine on one accelerator per image, listed with their limits in
[`images/README.md`](images/README.md). The same list is embedded in the binary as data
([`images/images.yaml`](images/images.yaml)), so a person, a script or an agent can ask which image serves a model
without a checkout or a registry call:

```bash
opod image ls                                        # every image: engine, vendor, platforms, gang, proven
opod image show vllm-nvidia                          # what the node must provide, limits, how to pin it
opod image recommend llama-3.1-8b --vendor nvidia    # the image for a catalog model on that accelerator
opod image recommend hf:Qwen/Qwen2.5-7B-Instruct --json
```

`recommend` is a lookup, not a measurement: it walks the model's `recommended_engines` in order, keeps the engines
whose images load the entry's weights (a GGUF file → llama.cpp; a safetensors Hugging Face repo → vLLM or SGLang; an
Ollama-library entry → no image), narrows a model that must be split across workers to images that can join a gang
(`rpc`, `ray`, `sglang`), and stars one pick per vendor — images proven on hardware first. Everything it passed over is listed
with the reason. Whether the model fits a card is `min_vram_gb` in the answer and your call. Every sub-verb takes
`--json`; image fields are `name`, `repository`, `role`, `engine`, `vendor`, `arch`, `dockerfile`, `base`, `weights`,
`gang`, `proven`, `hardware`, `families`, `requires`, `upstream`, `summary`, `notes` (plus `tag` on a release binary — there is no floating `latest`, pin a digest).

### Remove a model

```bash
opod model remove qwen-coder-14b
```

### LoRA adapters

LoRA adapters are loaded from the worker's `OPOD_ADAPTERS` environment and can be added or dropped at runtime through the leader's `/admin/v1/adapters`; there is no `opod model adapter` CLI verb yet. A runtime add works within what the engine was started for: vLLM fixes `--enable-lora` and `--max-lora-rank` at launch (the worker passes them for the adapters and the largest `rank` in `OPOD_ADAPTERS`), so a worker started with no adapter, or asked for a `rank` above its launch value, answers `409` naming both numbers instead of relaying the engine's error.

---

## Connecting clients

### Fastest: `opod connect <client>`

```bash
opod connect cursor                               # OpenAI-shape: Cursor, Aider, Zed, OpenClaw, Codex CLI, …
opod connect open-webui                           # Open WebUI: a self-hosted chat front end (Docker)
opod connect open-notebook                        # OSS NotebookLM clone (sources → chat + podcast)
opod connect goose                                # Block's OSS terminal agent
opod connect plandex                              # terminal-native agentic planner (MIT)
opod connect openhands                            # autonomous coding agent (formerly OpenDevin)
opod connect codex-cli                            # OpenAI's official CLI
opod connect opencode                             # terminal coding agent w/ per-provider baseURL
opod connect --list                               # full client roster (15 today)

# Overrides
opod connect cursor --model qwen-coder-14b        # suggest a specific model
opod connect aider --base-url https://opod.lan   # override gateway URL
OPOD_TOKEN=sk-orc-<your-key> opod connect aider           # use a non-default token
opod connect aider --token sk-orc-<your-key>               # same, via flag
```

Anything that speaks the OpenAI API shape connects with one line. The full roster today: **cursor**, **aider**, **continue**, **zed**, **cline**, **openclaw**, **opencode**, **open-webui**, **open-notebook**, **goose**, **plandex**, **openhands**, **codex-cli**, **openai-sdk**, **curl**. Tools that speak the Anthropic Messages shape (Claude Code, qwen-code, hermes) use the same base URL: `/v1/messages` is served on every chat model (ADR-092 §1).

Token comes from `--token`, then `$OPOD_TOKEN`, then `~/.opod/admin.key` (written when you ran `opod up`). Base URL comes from `--base-url`, then `external_url` in `~/.opod/config.yaml`, then `http://localhost:<listen>`.

### Reversing: `opod disconnect <client>`

```bash
opod disconnect aider              # prints the unset commands for the env vars connect set
opod disconnect cursor             # GUI steps to clear the override
opod disconnect --list             # same 15 clients
```

Prints the exact commands to roll back whatever `opod connect` set up — does NOT modify any shell, editor, or config file. You run the commands when you're ready. Once disconnected, the client talks straight to its vendor again (`api.openai.com`); nothing about your Opod host needs to change. Re-run `opod connect <client>` anytime to go back.

### For a teammate: `opod token create <name>`

```bash
opod token create alice           # a user-scope API key, printed once
opod connect cursor --token <key> # the snippet for their tool, with that key
```

### No dashboard in core

Core is CLI-only since ADR-022: `/` answers 404, and nothing in this binary serves a page. A console — connect cards, a playground, keys, teams — is the control plane's (`opodcp`), a separate product that drives core through `/admin/v1`.

### Reference snippets (manual)

If you can't run `opod connect`, the snippets below are the same content you'd get from the CLI. Substitute your own base URL + token where shown.

### Cursor

Settings → Models → Add Model:
- Name: `opod`
- Provider: OpenAI Compatible
- Base URL: `http://<leader-host>:8080/v1`
- API Key: `sk-orc-<your-key>`

### Continue.dev

`~/.continue/config.json`:

```json
{
  "models": [
    {
      "title": "Opod - Qwen3-Coder",
      "provider": "openai",
      "model": "qwen3-coder-30b",
      "apiBase": "http://<leader-host>:8080/v1",
      "apiKey": "sk-orc-<your-key>"
    }
  ]
}
```

### Aider

```bash
aider --openai-api-base http://<leader-host>:8080/v1 \
      --openai-api-key sk-orc-<your-key> \
      --model openai/qwen3-coder-30b
```

### OpenAI Python SDK

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://<leader-host>:8080/v1",
    api_key="sk-orc-<your-key>",
)

resp = client.chat.completions.create(
    model="auto",
    messages=[{"role": "user", "content": "write a haiku about caching"}],
)
print(resp.choices[0].message.content)
```

## API reference

### Gateway surface

| Method | Path | Notes |
|---|---|---|
| `POST` | `/v1/chat/completions` | Streaming + non-streaming; accepts `image_url` content parts on an Ollama or vLLM engine (others refuse `400`). Returns typed `engine_unreachable` errors with engine name + start hint when the upstream engine is down. Every body field the gateway does not model (`seed`, `logprobs`, `top_k`, `user`, …) reaches a vLLM / SGLang / llama.cpp / MLX-LM engine verbatim and `logprobs` come back; `model`, `messages`, `stream`, `stream_options` and `cache_salt` (the leader's cache isolation, `routing.cacheIsolation`) stay opod's; `n` or `best_of` above 1 is refused `400`. |
| `POST` | `/v1/embeddings` | Embedding models (e.g. `nomic-embed-text`): Ollama's own API, or the OpenAI `/v1/embeddings` of a vLLM / SGLang / MLX-LM / llama.cpp engine |
| `POST` | `/v1/rerank` | `{model, query, documents, top_n, return_documents}` → `results` most relevant first, each `{index, relevance_score, document.text}`. Served by a reranker model on vLLM, SGLang, or llama.cpp started with `--reranking`; Ollama and MLX-LM have no rerank route and answer `501 rerank_not_supported` (ADR-084) |
| `GET` | `/v1/models` | Lists the models a request can be answered for now: installed on the leader, or held by a worker that takes new work. A model held only by drained or lost workers is not listed; one that is merely asleep (sleeping workers, or a plan that scales to zero) is, because a request for it is how it wakes (`503` + `Retry-After`) |
| `POST` | `/v1/messages` | Anthropic Messages (streamed or not) on every chat model, translated to the chat path (`pkg/protocol`): system, text and base64 images, `tool_use` / `tool_result`, tools and `tool_choice`, `thinking` (the engine's reasoning as `thinking` blocks) and `output_config`. `cache_control`, `context_management` and unknown fields are ignored; server tools, `mcp_servers`, `container`, documents and image URLs are refused `400` in Anthropic's envelope (ADR-092 §1). Usage rows say protocol `anthropic` |
| `POST` | `/v1/messages/count_tokens` | Anthropic's token count for a Messages body |
| `POST` / `GET` | `AIP_PREDICT_ROUTE` / `AIP_HEALTH_ROUTE` | Only with `OPOD_VERTEX=1`: Vertex AI's predict (`{instances, parameters}` → `{predictions}`) and health routes, no key (Vertex's IAM authenticates). Vertex's gRPC `PredictionService` is served on the same port over HTTP/2 |

The legacy `/v1/completions` route and the Responses API are not served.

### Opod admin surface

| Method | Path | Notes |
|---|---|---|
| `GET` | `/healthz` `/readyz` | Liveness / readiness. `/readyz` answers 200 with a mode: local engine · `router-only` · `shard-coordinator` · `sleeping-workers` · `sleeping` (parked on purpose) · `waking` (workers registered, nothing serving yet). Failing the probe would turn the honest `503 waking` into a connection error, so it almost never does. No key |
| `GET` | `/loadz` | Load for an external autoscaler: in-flight, rpm, waking 503s, plus the workers' engine signals (`kv_used_pct`, `queue_depth`, `tokens_per_s`, `prefix_hit_pct`, `workers`, `reporting`). `workers` = workers that can take a new request for the plan's model now: a drained, lost or sleeping one is not counted, and neither is its pressure. No key |
| `GET` | `/metrics` | Prometheus exposition. No key |
| `GET` | `/gatewayz` | The front doors. On a **leader**: how many doors it has heard from, the endpoint's total and per-door in-flight / rpm, the door-liveness window and the spend lag bound. On a **door**: how stale its mirrored registry is and how big its backlog is. No key, no key ids, no prompts. Not part of the frozen contract |
| `GET` | `/admin/v1/version` | Binary version + contract version |
| `GET` | `/admin/v1/capabilities` | The frozen route list, feature flags, and the engine drivers linked into this binary |
| `GET` | `/admin/v1/status` | The compact summary behind `opod status --json` |
| `GET` | `/admin/v1/config` | Effective config, secrets redacted (read-only: config is edited in the file) |
| `POST` | `/admin/v1/healthcheck` | One real completion through the gateway: did it answer, how fast, which engine |
| `GET` | `/admin/v1/nodes` | List nodes |
| `POST` | `/admin/v1/nodes/register` | (scope=admin or node) Worker registration |
| `POST` | `/admin/v1/nodes/heartbeat` | (scope=admin or node) Worker heartbeat with loaded models, the engine's load sample and whether it sleeps |
| `POST` | `/admin/v1/nodes/kv-blocks` | (scope=admin or node) A worker's prefix-cache changes, sent as they happen, so the leader routes on what each worker holds |
| `GET` | `/admin/v1/prefix-blocks` | The leader's relay of that index to its front doors (newline-delimited JSON) |
| `POST` | `/admin/v1/nodes/{id}/drain` `/undrain` | Take a worker out of rotation (no new requests or shard parts; in-flight finishes; survives heartbeats and a re-register) / put it back. The leader's own `local` node is refused |
| `POST` | `/admin/v1/nodes/{id}/sleep` `/resume` | Sleep tier: the worker's engine drops its GPU working set / wakes (vLLM sleep mode; engines without one answer 501 `unsupported`) |
| `DELETE` | `/admin/v1/nodes/{id}` | Forget a node |
| `GET` | `/admin/v1/models` | List installed models |
| `GET` | `/admin/v1/catalog` | List catalog entries |
| `POST` | `/admin/v1/models` | Install a model (auto-delegates to shard orchestration if `sharding.required`; `nodes` pulls and warms it on named workers) |
| `DELETE` | `/admin/v1/models/{id}` | Uninstall (auto-handles sharded teardown) |
| `POST` | `/admin/v1/models/{id}/load` | Bring a model into engine memory under admission control (`swap`, `pin`, `priority`); 409 `needs_swap` / `blocked_by_pinned`, 422 `impossible` |
| `POST` | `/admin/v1/models/{id}/move` | Move a whole model between workers by overlap (feature `model_move`). Body `{from, to, ready_timeout_seconds?, drain_timeout_seconds?}`. `200 {model, from, to, steps[], note?}`; `404` unknown model or node; `409` a refusal made before anything was touched (the reason is the message); `502 {error, steps[]}` a move that aborted — the last step says what serves now. Synchronous; the steps are also events `model.move_*` |
| `POST` | `/admin/v1/models/{id}/unload` | Drain in-flight requests, drop the model from engine RAM (weights stay; cleared from desired placements so it stays unloaded across restarts). Engines that don't support it return `status:"noop"` |
| `GET` | `/admin/v1/memory` | Live engine residency + the desired set (what `opod model ps` prints) |
| `POST` | `/admin/v1/adapters` | Load a LoRA adapter on every worker holding the base model, no restart. Body `{name, source, rank?}`; answered per worker. vLLM sizes its LoRA slots at start, so a worker whose engine was started without adapters, or for a smaller rank than `rank`, refuses with both numbers — that adapter needs the worker restarted with it in `OPOD_ADAPTERS` |
| `DELETE` | `/admin/v1/adapters/{name}` | Drop one |
| `GET` | `/admin/v1/tokens` | List API keys (no hash, no plaintext) |
| `POST` | `/admin/v1/tokens` | Create a key — returns plaintext ONCE |
| `PATCH` | `/admin/v1/tokens/{id}` | Edit a key's expiry (`expires_at` / `ttl_seconds`) |
| `DELETE` | `/admin/v1/tokens/{id}` | Revoke a key |
| `POST` | `/admin/v1/usage/push` | A front door's usage rows (feature `gateway_spend`), deduplicated by a row id the door mints, then queued with the leader's own records for the usage push. Also the door's heartbeat, carrying its own load |
| `GET` | `/admin/v1/spend` | The snapshot each door polls: `{ts, doors, gateways, lag_bound_ms}` — how many doors the leader believes are serving, their names, and the published lag bound. Per-key ceilings and shares left with the per-key policy (2026-09-28) |
| `GET` | `/admin/v1/gateways` | The doors the leader has heard from — including one that stopped pushing |
| `GET` | `/admin/v1/shards` | List shards across all models, per gang |
| `GET` | `/admin/v1/shards/processes` | Process state of the parts the leader supervises (`running` · `starting` · `stopped` · `failed` · `crashloop`) |
| `POST` | `/admin/v1/shards/create` | Orchestrate a sharded model. `409` when the workers for the shape cannot be found (never the leader's own row, a draining or a silent node) — refused with the numbers, the gang being replaced left serving |
| `DELETE` | `/admin/v1/shards/{model_id}` | Tear down every gang of a sharded model |
| `DELETE` | `/admin/v1/shards/{model_id}/{gang_id}` | Tear down one gang (feature `shard_groups`); the model keeps its placement while any gang is left |
| `GET` | `/admin/v1/events/stream` | Lifecycle + admin-action events, by cursor with replay |
| `GET` | `/admin/v1/events` | Server-Sent Events. Push-on-change for the `models`, `nodes`, `shards`, `usage` and `audit` topics. Sends a 25 s `keepalive` comment so proxies don't idle. Auth via Bearer or `?key=` query param. |
| `GET` | `/admin/v1/cache/stats` | Response-cache driver + counters |
| `DELETE` | `/admin/v1/cache` | Flush the response cache (`?namespace=…` or `?all=1`) |

All `/admin/v1` routes require an admin key (`opod token create --admin`), except the three worker routes (`nodes/register`, `nodes/heartbeat`, `nodes/kv-blocks`), which also accept a node key. The subset an external manager may rely on across releases is frozen in `internal/leader/contract.go` and served by `/admin/v1/capabilities`; see [ARCHITECTURE.md → Stable admin surface](ARCHITECTURE.md#stable-admin-surface-v1).

### Model routing rules

`model` field in the request determines backend:

| Model name | Routes to |
|---|---|
| exact catalog ID (`qwen3-coder-30b`) | that model: its gang if it is sharded, else the leader's own engine if it holds it, else the least loaded live worker that does |
| `auto` | the leader's **default model** (`router.default_model`, auto-picked on first `opod up`). Not a heuristic and not a vendor chain — those left with ADR-022 |
| an engine-native name (`qwen2.5-coder:14b`) | whichever node reports it loaded; no catalog entry is needed |
| a vendor id (`gpt-4o`, `claude-…`) | nothing. Core does not proxy to a vendor; the request fails at the engine, which has no such model |

---

## CLI reference

The CLI is core's interface: a cluster is run with the commands here, and the leader's `/admin/v1` routes do the same from a script (runtime LoRA adapters are API-only today). `opod model add|info|remove|load|unload` and `opod connect` open an interactive picker (type to filter, ↑↓/enter) when called without an ID.

```
# --- lifecycle ---
opod up [--no-wizard] [--auto-pull=false] [--exclusive] [--unload-on-exit]
        [--config PATH] [--role gateway --leader http://leader:8080]
        [--role door --routes FILE]
                                  Start the local node (first-run wizard picker
                                  installs a starter model unless --no-wizard is
                                  set — only with router.pull_default_model /
                                  OPOD_PULL_DEFAULT_MODEL=1, off by default;
                                  --exclusive = one resident model per machine).
                                  --role gateway starts a FRONT DOOR for another
                                  leader's endpoint: /v1 only, no /admin/v1, no join
                                  surface, no engine — its worker list mirrored from
                                  --leader and its usage pushed there.
                                  --role door is one URL for many endpoints: each
                                  request goes to the endpoint its model names in
                                  --routes; no store, no engine, no credential
opod down [--no-unload]          Stop the local node and release engine memory
                                  (--no-unload leaves models resident)
opod status [--json]             Show local + cluster status, and the front doors the leader hears from
opod status --check [--json] [MODEL]
                                  Send one real request through the router and time it (no MODEL: one that is loaded)
opod cache responses [--flush [--namespace N]] [--json]
                                  The leader's response cache: hits and misses, or drop it
opod join "<url>?token=…" [--gpu N] [--vram-budget GB]
                                  Join an existing cluster as a worker (optionally
                                  pinned to one GPU and a memory budget). Without
                                  ?token= it uses $OPOD_JOIN_TOKEN, which keeps the
                                  token out of the process list
opod doctor [--json]             Diagnose common problems; each one with its fix
opod update [--check] [--version vX.Y.Z] [--force] [--yes]
                                  Check / install the latest (or a pinned) Opod release
opod upgrade                     Alias for `update`
opod completion <bash|zsh|fish>  Print a shell completion script
opod version                     Print version
opod version --features          Print the leader's feature keys (the leader image's io.opod.leader.features label)

# --- nodes ---
opod node ls [--json]            List nodes
opod node show <id> [--json]     Inspect a node (--json: every field)
opod node drain <id>             Drain a node (no new requests or shard parts; in-flight finishes)
opod node undrain <id>           Put a drained node back in rotation
opod node sleep <id>             Free a vLLM worker's GPU memory, engine kept running
opod node resume <id>            Wake it now (a request for its model also does)
opod node remove <id> [--yes]    Forget a node (prompts unless --yes)

# --- models (non-sharded) ---
opod model search [q] [--sort=released] [--since YYYY-MM-DD] [--json]
                                  Search catalog with optional date filters
opod model ls [--json]           List installed models
opod model add <id> [--force] [--dry-run] [--node a,b] [--file file.yaml]
                                  Install a model. --dry-run previews size/RAM/
                                  engine/ETA without pulling weights; --node pulls
                                  and warms it on the named workers.
opod model info <id> [--json]    Full details for one catalog model
opod model remove <id> [--yes]   Uninstall a model (prompts unless --yes)
opod catalog ls                  List the catalog embedded in the binary
opod catalog export <dir>        Write it out as files (overrides go beside them)

# --- container images (embedded manifest; offline, read-only) ---
opod image ls [--engine E] [--vendor V] [--json]
                                  The published images: engine, vendor,
                                  platforms, gang (rpc | ray | sglang | -), proven
opod image show <image> [--json] One image: node requirements, limits, base
opod image recommend <model> [--vendor V] [--json]
                                  Which image serves a catalog model (or
                                  hf:/file: id), one pick per vendor + why not

# --- memory lifecycle (which models occupy RAM right now) ---
opod model load <id> [--swap] [--pin] [--priority N]
                                  Bring a model into engine RAM with admission
                                  control: refuses when it doesn't fit; --swap
                                  evicts least-recently-used models (drained
                                  first, audit-logged); --pin exempts from
                                  eviction + the engine's idle TTL. Loaded/pinned
                                  models are restored on the next `opod up`.
opod model unload <id>           Drain, then drop from engine RAM (weights stay
                                  on disk; stays unloaded across restarts)
opod model move <id> --from <node> --to <node>
                                  Another worker takes the model over by overlap:
                                  the source serves until the target does, in-flight
                                  requests finish, then the source unloads. Refused
                                  up front when it cannot work; needs the leader
opod model ps [--json]           Models resident in engine memory + what is free

# --- weights on a node ---
opod fetch <hf-repo> <file> [--dir D] [--revision R] [--sha256 S]
                                  Make one GGUF present: exclusive per file, atomic,
                                  digest-checked, skipped when already there
opod fetch --snapshot <hf-repo>[@rev] [--dir D]
                                  The same for a safetensors model: the file set
                                  vLLM / SGLang loads, under <dir>/<repo>@<rev>/
                                  Either mode, refused by the Hub, fails BY NAME:
                                  hub-token-missing (no HF_TOKEN, and the repo is
                                  gated or private), hub-token-refused (the token is
                                  not accepted), hub-access-denied (the token is good
                                  and its account may not read this repo)
                                  --log-format text|json picks the progress lines'
                                  format (default text)
opod cache ls [--dir D] [--json] What is cached, what is ours, when it was last used
opod cache prune [--dir D] [--keep a.gguf,repo@rev] [--min-age 24h] [--target-free GB]
                 [--sweep 24h] [--apply] [--json]
                                  Reclaim space; a dry run unless --apply, and never
                                  a file this binary did not fetch; --sweep also clears
                                  crashed pulls older than that (0 = off)
opod cache kv-prune --dir D --max-gb N [--keep a,b] [--every 10s] [--apply] [--json]
                                  Keep a disk KV tier (an engine's kv_tier_fs dir)
                                  under N GiB: oldest blocks first, down to 90%;
                                  --every repeats it; touches only the tier's files

# --- offline batches (a generic OpenAI batch client) ---
opod batch run (--input <file|url> | --input-url <signed url>) --base-url <url>
               --dir D [--concurrency 8|auto] [--max-concurrency 256] [--file-order]
               [--model-map alias=id] [--ca PEM]
               [--ready-timeout D] [--drain 20s] [--timeout 10m] [--progress-every 5s]
               [--output-url <signed PUT>] [--error-url <signed PUT>]
               [--status-url <…/v1/batches/<id>>]
                                  Send an OpenAI batch input (JSONL: custom_id,
                                  method, url, body) at bounded concurrency and
                                  write OpenAI's output.jsonl + errors.jsonl in D.
                                  D is the progress record: run again to resume.
                                  A line is NEVER sent twice — one in flight at a
                                  kill lands in errors.jsonl as "interrupted".
                                  D belongs to one input and one run at a time:
                                  another input is refused, and a second run
                                  waits up to --ready-timeout, then is refused
                                  (default 0: refused at once). The same wait
                                  covers a server that is not answering yet.
                                  Lines sharing a leading prompt are sent
                                  together, so the engine's prefix cache reuses
                                  it; --file-order sends in file order instead.
                                  --concurrency auto starts at 8 and follows the
                                  leader's X-Opod-Admission-Cap (what the batch
                                  class may hold now — its share, or the slots
                                  it may borrow when nothing higher waits —
                                  plus a quarter,
                                  at most 16 more),
                                  up to --max-concurrency; a 503 the leader's gate
                                  wrote (X-Opod-Admission: shed) is sent again
                                  after its Retry-After, within --timeout.
                                  SIGINT cancels at the next line; SIGTERM cancels
                                  only when the --status-url batch is no longer
                                  validating or in_progress, else exits 75 to be resumed.
                                  --output-url/--error-url PUT the (partial)
                                  results either way, with no key (the URL is
                                  the credential; $OPOD_BATCH_*_URL by default).
                                  Key: $OPOD_API_KEY, else $OPENAI_API_KEY.
                                  Unset flags read $OPOD_BATCH_INPUT_URL,
                                  $OPOD_BASE_URL and, for --ca, $OPOD_LEADER_CA

# --- sharded models (one model split across N machines) ---
opod shard create <model> [N] [--nodes a,b,c] [--tp N] [--pp N] [--gang ID] [--dry-run]
                                  Orchestrate a sharded model across N workers
                                  (--nodes pins them; --tp/--pp for a vLLM or SGLang
                                  gang; --gang names a SECOND copy of the model that
                                  serves in parallel. Without --gang, a create
                                  replaces every gang of the model. --dry-run checks
                                  the shape and creates nothing)
opod shard ls [--json]           List every part + coordinator, per gang
opod shard remove <model> [--gang ID] [--yes]
                                  Tear down a sharded model, or just one gang
                                  (prompts unless --yes)

# --- API keys / tokens ---
opod token create [name]         Issue an API key (--admin, --node, --ttl 7d, --expires-at DATE)
opod token ls [--json]           List API keys
opod token renew <id>            Extend expiry (--ttl DURATION | --expires-at DATE)
opod token expire <id> [--in D]  Expire a key now (or in DURATION, e.g. --in 1h)
opod token revoke <id>           Revoke a key

# --- connecting clients ---
opod connect <client>            Print the copy-paste config snippet for a client
                                  (--list shows the 15-client roster; --model,
                                  --base-url, --token overrides; --retries N adds
                                  X-Opod-Num-Retries)
opod disconnect <client>         Print the rollback commands for a client (--list)

# --- config ---
opod config show [--json]        Show effective runtime config (secrets redacted)
opod config path                 Print config file path
opod config edit                 Print the editor command for the config file
```

Output is colored when stdout is a TTY. Set `NO_COLOR=1` (or `OPOD_NO_COLOR=1`) to disable. Top-level subcommand typos get a "did you mean ..." suggestion via Damerau-Levenshtein over the registered subcommand list.

---

## Troubleshooting

### `opod up` fails to start

```bash
opod doctor
```

Common issues:

- Port 8080 in use → set `listen: ":9000"` in config (a worker on the same machine uses `:8081`)
- macOS firewall blocking the listen port → System Settings → Network → Firewall → allow incoming connections for `opod`
- Insufficient memory → pick a smaller model (`opod model add llama-3.2-3b`)

### A node won't join

- Token revoked or expired — mint a fresh one on the leader: `opod token create --node`
- Clock skew >5 minutes between leader and node (the HMAC replay window) — fix NTP
- `node <id> is bound to a different key` — that node id was registered by another node key. Join with the same token, join with a node certificate, or forget the old row on the leader (`opod node remove <id>`) first
- Leader unreachable from the worker — joining happens over plain LAN HTTP today (no built-in tailnet/mesh; there are no `mesh.*` config keys). Make sure the worker can reach `http://<leader-host>:8080` directly (same LAN or VPN, no firewall in between), and the leader can reach the worker on `:8081`; set `OPOD_ADVERTISE_ADDR=<ip>:8081` on the worker when its default address is the wrong one

### Slow inference

- Check the load the workers report: `curl http://<leader-host>:8080/loadz` (KV-cache use, queue depth, tokens/s, TTFT p50/p95). Saturated under load: add a worker with the same model, or upgrade.
- Check engine reachability and the host's own limits: `opod doctor`.
- Sticky sessions are **off by default** — set `router.sticky_session_ttl_seconds` (or `OPOD_STICKY_SESSION_TTL_SECONDS`) so a user's turns come back to the worker that still holds their prefix. A manager's policy snapshot can set `routing.stickyTtlSeconds` instead, live; 0 there keeps the start value.
- On a GPU worker, is the model actually on the card? An accelerated worker passes `--n-gpu-layers` for llama.cpp, but a plan that pins `ngl` wins — a partial offload serves slowly and looks fine.
- Model is CPU-falling-back? Check the leader's stderr where `opod up` is running — engine driver errors are logged there. Per-node log streaming is on the roadmap.
- A model too big for one box? Split it: `opod shard create <model>`.

### A client shows "model not found"

- Make sure the model ID in your request matches an installed catalog ID (`GET /v1/models` lists them); core does not proxy vendor model ids.
- `opod model ls` to confirm what's loaded.

---

## FAQ

**Can I run Claude or GPT on my hardware?**
No — those are closed-weight proprietary models, and core does not proxy to vendor APIs (that surface left with ADR-022). Opod serves open-weight models on your hardware; the control plane can front a vendor as a *remote endpoint* when you want one in the same fleet.

**Do I need a GPU?**
For real coding work, yes — either an NVIDIA GPU on Linux or an Apple Silicon Mac. CPU-only works via llama.cpp for tiny models (3B and under) and is useful for testing only.

**Can I mix Macs and NVIDIA boxes in one cluster?**
Yes. That's a core design goal. There are no "pools": a worker serves whatever its own engine has loaded, and the router picks per request among the workers that hold the model asked for — so a Mac running MLX and a Linux box running vLLM can back the same model id, or different ones.

**Does Opod work without internet?**
Yes, after initial model download. Nodes talk to the leader directly over your LAN — there's no external coordination service to reach. For air-gapped installs, point `opod model add` at a local mirror and set `OPOD_SKIP_SOURCE_CHECK=1` to skip the upstream-registry probe.

**How is this different from Ollama?**
Ollama is a great single-node inference engine: each model runs whole on one machine. Opod is the layer across machines. It routes and load-balances whole models — Ollama is one of its six engines for that — and it splits **one** model across several machines and vendors (llama.cpp RPC, vLLM + Ray, SGLang), which Ollama cannot. Opod also adds per-user keys, a usage stream and the Anthropic Messages API in front of every engine.

**How is this different from vLLM?**
vLLM is a single-node inference server. Opod orchestrates vLLM (and others) across your fleet.

**How is this different from exo?**
exo is the closest project conceptually. Opod differs by: (1) an OpenAI-compatible gateway with per-user API keys, (2) explicit placement + sharding on three backends (llama.cpp RPC, vLLM + Ray, SGLang), (3) multi-tenant API keys with scopes, expiry and a per-key usage stream, (4) Prometheus metrics, OTLP traces and a typed event + usage stream, (5) Go single-binary install.

**Does Opod train models?**
No. Use Axolotl / Unsloth / torchtune for training. Bring back a LoRA adapter; Opod will serve it.

**Why Go and not Rust?**
Go ships a static binary as fast as Rust for this workload, with a faster development loop. We may rewrite hot paths in Rust if measurements justify it.

**Is there a hosted version?**
Not initially. The product is the software you run.

**Can I use my own Tailscale account?**
Opod has no built-in tailnet integration today — clustering is plain LAN HTTP, and there are no `mesh.*` config keys. Running Opod *over* a Tailscale network you manage yourself works fine (it's just IP connectivity between your machines); a built-in tsnet backend is a possible future addition.

**Does Opod support AMD GPUs?**
Yes on Linux + ROCm. Both the llama.cpp and the vLLM worker images have served on a Radeon RX 7900 XTX host
(single card; peer-to-peer between consumer Radeon cards faults, so tensor parallel across two of them is a
machine limit, not an image one). SGLang's ROCm build is Instinct-only upstream, so a Radeon card serves
through llama.cpp or vLLM instead. Per-image limits are in [`images/README.md`](images/README.md) and in
`opod image show <image>`.

**Does Opod support Intel and Tenstorrent?**
Yes, on Linux. On an Intel Arc A770, llama.cpp (alone and inside mixed-vendor gangs) and SGLang (one card, and tensor
parallel over two machines) have served; vLLM needs a newer Xe2 card and has not served there yet. On Tenstorrent, vLLM has
served on one Blackhole chip and on four chips in one machine.

**Can I run this on Windows?**
Workers no (no MLX, no native vLLM). Leader/CLI yes via WSL2. Native Windows isn't a near-term priority.

---

## Also known as / search terms

Opod is a **self-hosted LLM gateway** and **inference router**. If you found this repo searching for an alternative to a hosted service or a frontend for a local engine, the answer is yes:

- **LiteLLM alternative** (Go binary instead of Python) — one OpenAI-compatible gateway in front of your own engines, plus multi-node routing (no vendor proxying).
- **Pool consumer GPUs / multi-GPU home lab** — two 24 GB cards in two PCs serve one model of about 32 GB; NVIDIA, AMD and Intel cards in one gang; two cards in one box with vLLM tensor parallel.
- **Ollama frontend / multi-machine Ollama** — Opod puts several Ollama (or vLLM / MLX-LM / llama.cpp) nodes behind one gateway with keys and usage records. Each Ollama node serves whole models; to split one model across machines, those nodes run llama.cpp or vLLM instead.
- **Private inference cluster / on-prem LLM gateway** — keep all inference on a trusted LAN or Tailscale; nothing leaves your network.
- **Self-hosted Cursor / Aider / Continue backend** — drop-in OpenAI-compatible URL for IDE coding tools.
- **AI gateway with per-user keys + usage records + audit** for teams that want open models on their own hardware.
- **Sharded inference orchestrator / distributed LLM inference** — split a model larger than any single machine across multiple workers via `llama.cpp` RPC (layer split), vLLM + Ray (tensor and pipeline parallelism), or SGLang's distributed launcher; several gangs of one model behind one URL.
- **Heterogeneous GPU cluster / multi-vendor GPU inference** — NVIDIA (CUDA), AMD (ROCm), Intel Arc (SYCL), Tenstorrent, Apple Silicon (MLX) and CPU workers behind one endpoint; one llama.cpp gang can mix vendors. What has served per engine × vendor: [`images/README.md`](images/README.md).
- **KV-cache-aware routing / prefix caching** — the leader routes by each worker's KV-cache use and by the prompt prefixes its engine already caches, isolates caches per team or key, bounds admission by the KV pool, and hands KV from prefill to decode workers (prefill/decode disaggregation on vLLM).
- **GPU autoscaling signals** — `/loadz` gives KEDA, an HPA or your own loop the numbers that matter for inference: in flight, queue depth, KV pressure, time to first token, dead engines. vLLM sleep mode frees the GPU and wakes on the next request. Scale to zero and VRAM-aware placement of new replicas are the [Opod Control Plane](#-enterprise-opod-control-plane)'s.
- **Multi-LoRA serving** — LoRA adapters on vLLM workers, added and dropped at runtime, served as `<model>:<adapter>`.
- **Claude Code with local models / Anthropic API compatible** — `/v1/messages` on every chat model, translated to the engine's chat path; also a Vertex AI custom container.
- **vLLM / SGLang / llama.cpp / TensorRT-LLM cluster manager** — one gateway, one key system and one usage record per request over every engine; see [docs/ENGINES.md](docs/ENGINES.md).

Related concepts: local LLM, on-prem AI, private GPT, air-gapped LLM, GGUF, safetensors, tensor parallelism, pipeline parallelism, model parallelism, GPU pooling, GPU sharing, VRAM budget, multi-tenant inference, model placement, fallback chain, OpenTelemetry tracing, Prometheus metrics.

---

## License

Apache License 2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE). Contributions are accepted under the
[Developer Certificate of Origin](https://developercertificate.org/) (`git commit -s`); there is no CLA.

You can use Opod commercially, modify it, fork it, embed it, redistribute it, and compete with it. The only requirements are (a) keep the license + notice, (b) state significant changes you made. No copyleft, no usage limit. The control plane (`opodcp`) is a separate proprietary product with a free tier of 4 GPUs in total, summed across cells.

## Acknowledgments

Opod stands on the shoulders of:

- **vLLM** — for fast NVIDIA inference
- **SGLang** — for RadixAttention and a prefix cache that survives across requests
- **MLX-LM** — for Apple Silicon inference
- **llama.cpp** — for GGUF everywhere, and the RPC backend that lets one model span cards of any vendor
- **TensorRT-LLM** — for NVIDIA's own serving stack
- **Ollama** — for proving the developer-experience bar
- **LiteLLM** — for showing what one gateway in front of many models should feel like
- **Hugging Face** — for the open-weight model ecosystem

---

**Project links**

- Website: https://opod.io
- GitHub: https://github.com/opod-io/opod-core
- Maintainer: [Hadi Honarvar Nazari](https://www.linkedin.com/in/hadi-honarvar-nazari/) — `support@opod.io`
- Security disclosures: see [SECURITY.md](SECURITY.md)
