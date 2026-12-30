# Catalog

Every YAML file in this directory is one entry in Opod's model catalog. The files are embedded in the `opod` binary and surfaced through `opod model search`, `opod model info <id>`, `opod model add <id>` and `opod catalog ls|export`. An operator adds or overrides one locally with a file in `~/.opod/catalog/` or `$OPOD_CATALOG_DIR`.

Adding a model is usually a one-file PR: drop in `pkg/catalog/<id>.yaml` and open a pull request. No code change required.

## File layout

- One file per model. Filename is `<id>.yaml` (kebab-case, matches the `id:` field).
- Either `.yaml` or `.yml` is accepted; we standardize on `.yaml`.
- Nested directories are not scanned — entries must live at the top level of the directory.

## Schema

The types are in [`catalog.go`](catalog.go) beside this file; `internal/models/catalog.go` loads them. Anything not in this schema is silently ignored.

### Required fields

| Field | Type | Description |
|---|---|---|
| `id` | string | Unique catalog ID, used in CLI/API calls. Kebab-case. Must match the filename. |
| `display_name` | string | Human-readable name for listings. |
| `source` | object | Where to fetch weights from. See [Source](#source). |
| `size_bytes` | int | On-disk weight size in bytes. Used for the picker and for placement. |
| `quant` | string | Quantization label (`q4_k_m`, `q8_0`, `f16`, `bf16`, `nvfp4`, …). Core only displays it; a control plane reads the weight format from it (`nvfp4`: NVIDIA's 4-bit float, Blackwell cards only). |
| `context_window` | int | Maximum tokens the model accepts (input + output). |
| `capabilities` | []string | One or more of: `chat`, `tools`, `reasoning`, `code`, `fim`, `vision`, `audio`, `embedding`, `rerank`. They describe the model for search. Three also change behavior: an image sent to a model without `vision` is refused, and `tool_parser` / `reasoning_parser` apply only with `tools` / `reasoning`. (`audio` is a discovery tag: core takes no audio input.) |
| `recommended_engines` | []string | Engines that can serve this model, in preference order. One or more of: `llamacpp`, `vllm`, `sglang`, `trtllm`, `ollama`, `mlx` (the first four are the engines the worker images run). |
| `hardware` | object | Minimum hardware. See [Hardware](#hardware). |
| `tags` | []string | Free-form search tags (`small`, `code`, `vision`, `apache-2.0`, …). |
| `license` | string | Short identifier (SPDX where possible) of the model's release license. Examples: `apache-2.0`, `mit`, `llama-3-community`, `llama-4-community`, `gemma`, `lfm-open`, `nvidia-open`. CI fails on an entry without one. Surfaced in `opod model info` so commercial users see it before install. |

### Optional fields

| Field | Type | Description |
|---|---|---|
| `sharding` | object | Set when the model must be split across multiple nodes. See [Sharding](#sharding). |
| `license_url` | string | Canonical license text URL — usually the HuggingFace LICENSE file. Rendered alongside `license` in `opod model info`. |
| `released` | string | Model's public release date in `YYYY-MM-DD` form. Lets users sort the catalog by recency and gauge how stale an entry is. Approximate is fine — use the first of the month if a precise day isn't known. Rendered in `opod model info`. |
| `trained_context` | int | The window the weights were trained for, when `context_window` is reached only with rope scaling (YaRN) that the engine must be told to apply. Unset = `context_window` is the trained one. |
| `architecture` | map | Optional model shape: `params`, `layers`, `heads`, `kv_heads`, `head_dim`, `hidden_size`, `experts` (0 = dense), `mtp_layers`. A control plane validates a split against it (TP must divide `heads`, PP ≤ `layers`, expert parallel needs `experts`); `hidden_size` is the hidden dimension from config.json (not always `heads` × `head_dim`), which a control plane sizes a vLLM worker's activation memory from offline; `mtp_layers` is the checkpoint's multi-token-prediction layers (config.json `num_nextn_predict_layers`), which the `mtp` speculative method drafts with. Set the rest only when not every layer keeps K and V for every token, since they lower the KV-cache estimate: `kv_lora_rank`, `qk_rope_head_dim`, `qk_nope_head_dim`, `v_head_dim` (multi-head latent attention, DeepSeek-V2/V3 style), `sliding_window` + `sliding_layers` (gpt-oss: 12 layers at 128 tokens), `state_layers` + `state_bytes` (hybrid models with a fixed state per sequence, LFM2). Core reads only `layers`: `opod shard create` with no part count never picks more parts than the model has layers. Leave it out when unsure — unknown is never refused. |
| `tool_parser` | map | Per engine id, the tool-call parser the engine needs for this model (`{vllm: hermes, sglang: qwen25, trtllm: qwen3}`). vLLM, SGLang and TensorRT-LLM return a tool call as plain text unless started with one, and spell the same family differently; a worker starting one of them for a `tools` model adds the flags (vLLM `--enable-auto-tool-choice --tool-call-parser <name>`, SGLang `--tool-call-parser <name>`, TensorRT-LLM `--tool_parser <name>`) unless the plan's `extra` already names a parser, and a worker started with none refuses a request carrying `tools` by name. Leave an engine out when its parser for the model is not known: it then starts with none. llama.cpp and Ollama parse tool calls themselves and need no key. |
| `reasoning_parser` | map | Per engine id, the reasoning parser vLLM or SGLang needs to move this model's thinking out of `content` into `reasoning_content` (`{vllm: deepseek_r1, sglang: deepseek-r1}`). Only on a model with the `reasoning` capability; llama.cpp extracts thinking on its own. A plan turns it off with `workers[].flags.reasoning: off`. |
| `fallback` | []string | **Generic** ordered fallback list — tried when the router can't classify the primary's failure into a more specific category (engine down, model not loaded, 503, timeout). Tried in order; the first that succeeds wins. Transparent to the client — the response carries the requested model name. Operators see a `router fallback` line in the leader's log and `opod_router_fallback_total` on `/metrics`. |
| `fallback_on_context_length` | []string | Typed fallback — replaces `fallback` when the primary rejects with a context-length-exceeded error. Typically points at long-context variants. Empty falls through to `fallback`. |
| `fallback_on_content_policy` | []string | Typed fallback — replaces `fallback` when the engine or server behind the leader answers with a content-policy error. Typically points at a permissively-aligned open-weight model. Empty falls through to `fallback`. |

**Restricted-license tag convention.** Any entry whose license is not in the permissive set (`apache-2.0`, `mit`, `bsd-2-clause`, `bsd-3-clause`, `lfm-open`) must also carry the tag `restricted-license`. CI enforces this. Users can then `opod model search restricted-license` to find every model with extra terms.

### Source

```yaml
source:
  type: ollama | huggingface | file
  # type: ollama
  ollama_name: "llama3.2:1b"             # the tag passed to `ollama pull`

  # type: huggingface
  repo: "bartowski/Llama-3.3-70B-Instruct-GGUF"
  file: "Llama-3.3-70B-Instruct-Q4_K_M.gguf"   # specific file within the HF repo

  # type: file
  path: "/var/lib/opod/models/llama-3.3-70b-q4_k_m.gguf"   # local FS path
```

| Field | When |
|---|---|
| `type` | always |
| `ollama_name` | `type: ollama` |
| `repo` | `type: huggingface` |
| `file` | `type: huggingface`, for a GGUF: the file in the repo. Leave it out for a safetensors repo (vLLM, SGLang). Without it llama-server picks a GGUF from the repo itself; a sharded llama.cpp entry must name it |
| `path` | `type: file` |

### Hardware

```yaml
hardware:
  min_ram_gb: 16      # required
  min_vram_gb: 12     # optional, GPU-only paths
```

`min_ram_gb` is the unified-memory floor on Apple Silicon (where RAM and VRAM are the same pool), and the system-RAM floor everywhere else. `min_vram_gb` is checked against the biggest GPU found; a machine where none is found is judged on RAM alone. `opod` uses these to refuse `opod model add` on under-spec hardware (override with `--force`).

For sharded models, `min_ram_gb` is the **combined** requirement across all shards.

### Sharding

For models too large for any single node — set this and the auto-orchestrator splits the model across workers: llama.cpp RPC parts (`engine: llamacpp`), a vLLM Ray gang (`engine: vllm`) or SGLang's own launcher (`engine: sglang`).

```yaml
sharding:
  required: true
  default_shards: 2          # used when the admin API is called without a count (the CLI picks one from free memory)
  engine: llamacpp           # llamacpp (RPC parts), vllm (a Ray gang) or sglang (its own launcher)
  rpc_port_base: 50052       # llama.cpp: the first port tried for a part's rpc-server
  coordinator_port: 9001     # llama.cpp: the first port tried for the coordinator (llama-server --rpc <list>)
```

Prereqs for a sharded llama.cpp entry to serve traffic:

1. The GGUF reaches the coordinator's host, and only that host: a `type: huggingface` entry (with `file:`) is downloaded there; a `type: file` entry must be readable on the leader at `source.path`, and the leader uploads it there (checked by sha256, skipped when already present). The other parts get their tensors over RPC.
2. `llama.cpp` built with `-DGGML_RPC=ON` is installed on every shard host (provides `llama-server` + `rpc-server`).
3. Enough workers have joined.

A `vllm` or `sglang` entry needs that engine on every part host instead (and Ray for vLLM).

Then either `opod model add <id>` or `opod shard create <id>` (both pick the smallest part count that fits the workers' free memory), or `opod shard create <id> <N>` explicitly.

## Capabilities reference

| Capability | What it does | API surface |
|---|---|---|
| `chat` | Model accepts conversational messages | `POST /v1/chat/completions` |
| `tools` | Model supports tool/function calling | `POST /v1/chat/completions`; tool blocks in request/response |
| `vision` | Model accepts image content blocks | `POST /v1/chat/completions` with `image_url`, on an Ollama or vLLM engine |
| `audio` | Model accepts audio content (discovery tag) | none in core; declare on models with audio understanding |
| `embedding` | Model returns vector embeddings | `POST /v1/embeddings` |
| `rerank` | Cross-encoder reranking | `POST /v1/rerank` (vLLM, SGLang, or llama.cpp started with `--reranking`) |
| `reasoning`, `code`, `fim` | What the model is good at | search tags; `reasoning` also turns on `reasoning_parser` |

The router picks by model id, not by capability: a request names its model, and a chat-only model asked for embeddings answers with the engine's own error.

## Examples

### Smallest chat model

```yaml
id: llama-3.2-1b
display_name: Llama 3.2 1B Instruct
source:
  type: ollama
  ollama_name: llama3.2:1b
size_bytes: 1321000000
quant: q4_k_m
context_window: 131072
capabilities: [chat]
recommended_engines: [ollama, llamacpp]
hardware:
  min_ram_gb: 2
tags: [small, fast, smoke-test, restricted-license]
license: llama-3-community
license_url: https://www.llama.com/llama3_2/license/
```

### Embedding model

```yaml
id: nomic-embed-text
display_name: Nomic Embed Text v1.5 (768-dim, 8K ctx)
source:
  type: ollama
  ollama_name: nomic-embed-text
size_bytes: 274000000
quant: f16
context_window: 8192
capabilities: [embedding]
recommended_engines: [ollama, vllm, llamacpp]
hardware:
  min_ram_gb: 2
tags: [embedding, retrieval, nomic, apache-2.0]
license: apache-2.0
```

### Sharded large model

```yaml
id: llama-3.3-70b-sharded
display_name: Llama 3.3 70B (sharded, manual GGUF)
source:
  type: file
  path: /var/lib/opod/models/llama-3.3-70b-q4_k_m.gguf
size_bytes: 42949672960
quant: q4_k_m
context_window: 131072
capabilities: [chat, tools]
recommended_engines: [llamacpp]
hardware:
  min_ram_gb: 48      # combined across shards
tags: [sharded, large, restricted-license]
license: llama-3-community
sharding:
  required: true
  default_shards: 2
  engine: llamacpp
  rpc_port_base: 50052
  coordinator_port: 9001
```

### Model with fallback chain

```yaml
id: qwen3-coder-30b
display_name: Qwen3 Coder 30B
# … other fields …
fallback:
  - qwen-coder-14b         # try next if 30B is unavailable
  - qwen-coder-7b          # last resort
```

When a request for `qwen3-coder-30b` can't be served (engine down, 503, timeout), the router tries the fallback chain in order. The response is returned to the client with `model: "qwen3-coder-30b"` — the fallback is invisible to the client. Operators see it in the leader's log and on `/metrics`.

### Model with typed fallback chains

`fallback_on_context_length` and `fallback_on_content_policy` let you target the alternative that's actually appropriate for the failure class. The router classifies the primary's error before walking the chain.

```yaml
id: qwen-coder-14b
display_name: Qwen 2.5 Coder 14B Instruct
# … other fields …
fallback:                          # generic engine-down / 503 / timeout
  - qwen-coder-7b
fallback_on_context_length:        # prompt too long for this model's 32K window
  - qwen3-coder-30b                # 256K window
fallback_on_content_policy:        # the server behind the leader refused on policy
  - qwen3-14b
```

Behavior:

- `fallback_on_context_length` fires only when the classifier identifies a context-length error (`n_ctx`, `exceed_context_size`, "maximum context length", …).
- `fallback_on_content_policy` fires on refusal patterns in the error text (`content_policy_violation`, "unable to help", "guardrail").
- An empty typed list short-circuits to `fallback`.

Traces tag the choice as `opod.fallback.classifier = generic | context-length | content-policy`. The metric `opod_router_fallback_total{op,reason}` separates the buckets.

## Submitting a new catalog entry

1. Pick a canonical kebab-case ID. Match the filename.
2. Verify the model actually loads in at least one engine you list under `recommended_engines`.
3. Measure `size_bytes` from the downloaded weight files (or `ollama show <tag> --modelfile` for Ollama entries).
4. Set `hardware.min_ram_gb` conservatively — better to refuse install on borderline hardware than to crash the engine.
5. Open a PR. Two CI tests guard the catalog:
   - **Per-PR**: `cmd/opod/docs_drift_test.go` parses every YAML and asserts that the filename matches the `id:` field, that a `license:` is set, and that a restricted one carries the tag.
   - **Daily, and on a push that touches the catalog**: `.github/workflows/catalog-live.yml` HEADs every entry's `source:` against Ollama / HuggingFace and fails if a tag is gone (renamed, deleted, repo private). Run it locally with `CATALOG_LIVE_CHECK=1 go test -run TestCatalogSourcesReachable ./cmd/opod/`.

For models that need GGUF prep or aren't on Ollama, include the prep steps as a top-of-file comment (see `llama-3.3-70b-sharded.yaml` for an example).

If you want a model added but don't want to author the YAML yourself, open a [catalog request issue](https://github.com/opod-io/opod-core/issues/new?template=catalog_request.yml).
