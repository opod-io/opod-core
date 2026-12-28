# opod-worker-vllm-tt

vLLM on Tenstorrent, on Tenstorrent's own `tt-inference-server` tt-metal image.

**The engine starts itself.** tt-metal's vLLM is `run_vllm_api_server.py` — env- and
model-spec-configured, started by `start-engine.sh` in this directory, model loaded at startup. `vllm serve
<model>`, which the agent runs on model load for the NVIDIA/AMD images, does not apply. So this image
sets `OPOD_ENGINE_START` and opod connects to the OpenAI API rather than launching anything, which is
the contract core's vLLM driver already documents. Core carries no Tenstorrent-specific code: the
driver's `tt-openai`/`tenstorrent`/`tt` aliases exist because the wire protocol is identical.

Consequences worth knowing:

- **The model is fixed at pod start**, by the base image's own env. `POST /v1/model/load` will not swap
  it, so an endpoint changes model by rolling the pod — which is what a rollout does anyway.
- **The device arrives from the device plugin.** `tenstorrent.com/tt: 1` is enough; nothing mounts
  `/dev/tenstorrent` by hand (proven with a claim probe, 2026-09-11).
- **1 GB hugepages are a gate for serving, not a performance knob.** The host provides them
  (Tenstorrent's `tenstorrent-hugepages.service` mounts `/dev/hugepages-1G`); the container must see that
  mount. Without it tt-metal only *opens* the chips — which is all the 2026-09-11 check did — and then dies
  in firmware init with `TT_ASSERT … local_chip.cpp:246: channel < get_num_host_channels()` right after
  `No hugepage mapping at device 0` (2026-09-15, on a host booted with `iommu=pt`). Tenstorrent's launcher
  bind-mounts it; a pod needs the same (`hostPath` or a `hugepages-1Gi` request with a `HugePages-1Gi`
  emptyDir).
- **The engine must be stopped, never killed.** An engine that dies by `SIGKILL` can leave the chip hung: the
  next start fails with `failed to initialize FW! Try resetting the board`, and only `tt-smi -r` on the host
  clears it. The engine runs as the base's own user, and root in a pod that drops `CAP_KILL` may not signal
  another user's process, so `start-engine.sh` sends the stop as that user and waits for the engine to close the
  device. Give the pod a grace period longer than its drain. The newer base
  `0.26.1-09acccb-6098002` (vLLM 0.30) stops with a shutdown timeout of 0 s, so it kills its own engine process: the chip
  was hung after one stop (2026-12-27).
- **Converted weights are kept per build.** `start-engine.sh` appends the tt-metal commit to `TT_CACHE_PATH`, so
  a new image never reads files an older one wrote. The first start of a new build converts again.
- **Ethernet firmware below 1.7.0** makes tt-metal fall back to single-erisc mode. Fine for one chip;
  it is the thing to check first when multi-chip performance disappoints.

Verified on a 4× Blackhole p150b Quietbox, tt-kmd 2.11.0: tt-metal opened all four chips (2026-09-11), one
chip served through an opod leader and worker (2026-09-15), and one worker served on four chips as a single
tensor group (2026-09-21).

## What a plan must supply

The base server is configured by environment, not by `vllm serve <id>`. The Opod Control Plane translates a
plan's model into that contract; started by hand, you supply it. `start-engine.sh`
also passes the spec and the weights on under the names newer bases read (`RUNTIME_MODEL_SPEC_JSON_PATH`,
`MODEL_WEIGHTS_DIR`):

| env | meaning |
|---|---|
| `TT_MODEL_SPEC_JSON_PATH` | the model spec as JSON, for one model on one device. The base carries every spec of its release in `/home/container_app_user/model_specs/model_spec.json` (model → device → engine → implementation), and tt-inference-server publishes the same as `release_model_spec.json`: take the one entry, then set `device_model_spec.vllm_args.model` and `served_model_name` as below. |
| `CACHE_ROOT` | a writable volume; `start-engine.sh` gives it to the engine's user, and the server keeps weight symlinks there |
| `TT_CACHE_PATH` | `$CACHE_ROOT/tt_metal_cache/cache_<model>/<P150\|P150x4\|…>` — the converted-weights cache, reused across restarts |
| `MODEL_WEIGHTS_PATH` | a directory of HF safetensors + tokenizer. The server names it by the spec's `hf_model_repo`, so any copy of the same weights works |
| `HF_HUB_OFFLINE=1` + spec `vllm_args.model` = the weights path, `served_model_name` = the repo id | without these vLLM fetches `config.json` from the Hub, which for a gated repo needs `HF_TOKEN` even when the weights are mounted |
| `/dev/hugepages-1G` | bind-mounted from the host (see above) |
| `VLLM_API_KEY` or `JWT_SECRET` | turn on the base's own auth; leave both unset, opod talks to it on loopback |

The server listens on the spec's `service_port` (8000 by default), which matches `OPOD_VLLM_ENDPOINT`.

**Models this build supports** (`tt-metal/models/tt_transformers/model_params/`): Llama-3.1-8B/70B,
Llama-3.2-1B/3B and the 11B/90B Vision pair, Mistral-7B-v0.3, Qwen2.5-7B/32B/72B, the Qwen2.5-VL family,
Qwen3-32B, Qwen3-VL-32B, gemma-3-27b, phi-4.

**A spec made for another base does not carry over.** The spec's `vllm_args` become the server's arguments, and they
change between releases: `override_tt_config` is an argument on `55fd115` and unknown on `c49bb76`. Regenerate the
spec when you change the base.

**The base image is chosen by the spec, not by recency.** Each spec names the tt-metal and vLLM commits it
was validated on for one (model, device) pair. On Blackhole, in tt-inference-server 0.28.0 unless it says otherwise:

| Device | LLM specs | image tag of the base |
|---|---|---|
| P150 (one p150a/b) | Llama-3.1-8B-Instruct, EXPERIMENTAL | `0.18.0-c49bb76-6b4a3a7` (the default here) |
| P150X4 (Quietbox) | Llama-3.1-8B(-Instruct), last named in release 0.20.0 | `0.10.0-55fd115-aa4ae1e` |
| P150X4 | Llama-3.1/3.3-70B, FUNCTIONAL | `0.10.1-555f240-22be241` |
| P150X8 | Llama-3.1-8B, Llama-3.x-70B, Qwen3-32B | `0.10.1-555f240-22be241` or `0.10.0-…`, as the spec says |

**Measured on one p150a of one host, Llama-3.1-8B-Instruct, 2026-12-27**, the vendor's default precision (BFP4/BFP8), 1024 tokens in
and out, tokens per second:

| Base | 1 user | 8 | 32 |
|---|---|---|---|
| `0.18.0-c49bb76-6b4a3a7` (the default here), in an opod worker | 26 | 199 | 644 |
| `0.10.0-55fd115-aa4ae1e` | 26 | 203 | 619 |
| `0.10.1-555f240-22be241` | 26 | 196 | 583 |

The default follows the spec and closes the device on a stop. Through an opod leader it answered a short question in 0.22 s, and a worker
that was deleted served again after 122 s, twice, with the chip healthy (its converted weights were already on the node; the first
start took about five minutes).

Qwen2.5-7B is specified only for Wormhole (N300, N150X4), so it cannot be the Blackhole proof model.
