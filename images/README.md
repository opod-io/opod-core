# opod images

One engine on one accelerator per image, always FROM the official upstream image plus a thin
opod layer (`opod` binary, which embeds the catalog, + `entrypoint.sh`), pushed to `ghcr.io/opod-io/opod-*` and
digest-pinned by consumers. Never build on cluster nodes.

**Two lanes (since 2026-09-05):**
- **Local (default, zero Actions minutes):** `images/build.sh --push [--multi] [image…]` on the Mac.
  Cross-compiles `opod` natively, feeds it to the Dockerfiles' `opod` stage via
  `--build-context opod=dist/linux-<arch>`, and pushes only the thin top layers. Tag `dev-<sha>`.
  Login once with `gh auth refresh -s write:packages && gh auth token | docker login ghcr.io -u
  "$(gh api user -q .login)" --password-stdin`.
- **CI release lane** (`.github/workflows/images.yml`, tags `v*` + manual dispatch): same Dockerfiles,
  `sha` + `X.Y.Z` + `X.Y` + tag, registry cache. It builds every image the chart can reference —
  including the AMD and Intel vLLM workers and the Tenstorrent one, whose bases are 7–30 GB, so those
  jobs free the runner's disk first. A first push of a package the workflow has not created itself is
  refused (`permission_denied`) until that package grants `opod-core` write under *Manage Actions access*:
  linking a package to a repo is not access, and no API sets it.

**No floating `latest`, in either lane** (ARCHITECTURE §7): a moving tag is the rolling upstream tag we
forbid everywhere else, and consumers pin a digest anyway (the chart's `engineImages`, re-pinned per
rollout by ADR-017). **A dirty tree cannot be pushed** — `ALLOW_DIRTY=1` if you must, and the tag then
says `-dirty`.

**Every upstream base is pinned by digest** (`<ref>:<tag>@sha256:…`) — in each Dockerfile's `FROM`/`ARG BASE`,
in `build.sh` and in `images.yml`, the same digest in all three (`cmd/opod/images_drift_test.go` holds both rules).
The tag stays in the reference for the reader; the digest is what is pulled, and for a multi-arch base it is the
index digest. A tag like `full-cuda` moves with every upstream release, so an unpinned build is not reproducible
from its commit. Moving a pin is deliberate: `images/build.sh refresh-bases [--dry-run]` re-resolves every pinned
tag (read-only, `crane` or `docker buildx`, no daemon) and rewrites the three places together — review the diff,
rebuild, commit the pins on their own. An override (`VLLM_AMD_BASE=…`, `--build-arg BASE=…`) should name a digest too.

**Signed, with an SBOM (CI lane only).** Every image the release lane pushes is signed keyless through Sigstore and
carries a **package-level SPDX SBOM** as an attestation — every package, version and license in the image, most of
which is someone else's base. Package-level on purpose: with a record per file the vLLM image's document is 36 MB and
the public transparency log rejects the attestation (16 MB is accepted), so until 2026-09-19 only the leader and the
llama.cpp CPU/CUDA workers ever carried one. Read it without pulling the image:
`cosign verify-attestation --type spdxjson --certificate-identity-regexp 'https://github.com/opod-io/opod-core/'
--certificate-oidc-issuer https://token.actions.githubusercontent.com <image>@<digest> | jq -r .payload | base64 -d`.
An image pushed from the local lane has neither.

**Multi-arch.** Only the leader and the CPU worker have a base that exists for arm64 (a kind cluster on
Apple silicon pulls it); the GPU bases are amd64-only. `--multi` builds `<tag>-amd64` and `<tag>-arm64`,
composes the index under `<tag>` from a name computed once, and **reads it back** to prove both
platforms are there — a mistyped target once published two-arch indexes to ghcr packages called
`opod-leaderatest` / `opod-worker-llamacpp-cpuatest` while the real tags stayed single-arch for two days.

The llama.cpp **RPC pairs** (`/opt/llama-rpc`: `rpc-server` + the `llama-server --rpc` coordinator) that need a
compiler are built **once per `LLAMA_RELEASE`** and substituted for the Dockerfile's `rpc-<vendor>` stage in both
lanes: `ghcr.io/opod-io/llama-rpc-cuda:<rel>` (~60 min of nvcc), `llama-rpc-rocm:<rel>` (HIP, Radeon and Instinct
targets in one binary), `llama-rpc-sycl:<rel>` (oneAPI icpx) and `llama-rpc-cpu:<rel>` (plain C++, one half per
architecture). Each is `--target rpc-export` of its Dockerfile, built by CI dispatch or
`images/build.sh rpc-build cuda|rocm|sycl|cpu`; `build.sh` refuses to build a worker whose pair it cannot read
rather than compile it under emulation. Bootstrap one from an already published worker without compiling:
`RPC_SOURCE=<image> images/build.sh rpc-bootstrap [vendor]`.

**After a `LLAMA_RELEASE` bump, `proven: true` on a gang row has to be earned again.** A new release can break a
pair without breaking a single-card serve: the SYCL reorder optimization once attached backend data that the RPC
server refuses, and only an all-Intel gang showed it (fixed by `GGML_SYCL_ENABLE_OPT=0`, `e763153`). Before the
bump ships, form a two-part gang on each vendor whose row says `gang: rpc` and `proven: true`
and send it a request; set `proven: false` on any that does not answer.

**The `io.opod.llamacpp.rpc=true` label.** Upstream's llama.cpp images are built without the RPC backend, so the
image name does not say whether a worker can be a part of a gang — and a part on an image without `rpc-server`
fails at process launch. Every worker image whose final stage really carries the pair (`/opt/llama-rpc` plus the
`rpc-server` entry point) states it as an OCI label, set in the Dockerfile next to the `COPY` that makes it true:
today `opod-worker-llamacpp-nvidia`, `-amd`, `-intel` and `-cpu`. No other image has it, and a llama.cpp image built
some other way (upstream's own, a fork without the pair) has no label and should be treated as single-node only.
Read it from the registry without pulling: `crane config <image> | jq '.config.Labels'`, or
`docker buildx imagetools inspect <image> --format '{{json .Image.Config.Labels}}'`. A drift test holds label ↔ pair.

**The `io.opod.leader.features` label.** The leader image states what its `opod` speaks: the label's value is
`opod version --features` — the leader's feature keys, comma-separated and sorted, the same list
`/admin/v1/capabilities` advertises (`tls_listener`, `probe_port`, `wake_no_resume`, …). `build.sh` runs that command
natively from the same checkout it cross-compiles, and the CI lane (`images.yml`) runs it in the leader's matrix row,
so the label and the binary come from one source; a test holds the command's output equal to the advertised map. A
manager that pins a leader by digest can read it from the registry before any pod of that image runs — for example to
decide whether the pinned leader has a TLS listener. An image without the label (built before it existed, or some
other way) says nothing, and a reader should assume the oldest leader. Read it the same way as the label above.

**The `io.opod.gpu.families` label.** The GPU generations the image's compiled code was built for, comma-separated:
`nvidia:turing,nvidia:ampere,…`, `amd:cdna`, `intel:xe2`. Engine and vendor alone do not say it: SGLang's ROCm build
covers Instinct (`amd:cdna`) only, vLLM's also covers `amd:rdna3` and `amd:rdna4`. Both lanes stamp it from the image's
`families` row in `images.yaml`; print the value with `images/build.sh families opod-worker-vllm-amd`. An image without
the label says nothing: treat its families as unknown, not as none.

**`images.yaml` is this table as data** — engine, vendor, platforms, weight format, gang scheme (`rpc` | `ray` | `sglang` | none),
whether the image has served on the hardware it names, what the node must provide, and its limits. It is embedded in
the binary and printed by `opod image ls | show <image> | recommend <model>` (`--json` for a script or an agent), so
"which image serves this model on that accelerator" has one answer that needs no checkout. **A new image is a row in
four places** — `build.sh`, `images.yml`, this table and `images.yaml`; `cmd/opod/images_drift_test.go` fails until
the manifest names the same Dockerfile, base tag and platforms as `build.sh`, and until `gang: rpc` matches the `io.opod.llamacpp.rpc` label above.

| Image | Dockerfile | BASE |
|---|---|---|
| `opod-leader` | `leader/` | debian:bookworm-slim |
| `opod-worker-llamacpp-nvidia` | `worker-llamacpp/` (`Dockerfile.rpc-cuda`) | ghcr.io/ggml-org/llama.cpp:full-cuda **plus the prebuilt RPC pair** from `llama-rpc-cuda:<rel>` (there is no plain `Dockerfile` in that directory — every llama.cpp worker has a per-vendor one) |
| `opod-worker-llamacpp-amd` | `worker-llamacpp/` (`Dockerfile.rpc-rocm`) | ghcr.io/ggml-org/llama.cpp:full-rocm **plus a source-built RPC pair** in `/opt/llama-rpc` from `llama-rpc-rocm:<rel>` (the base is built without `GGML_RPC`). Compiled with upstream's full target list — Instinct (gfx908, gfx90a, gfx942) and Radeon (gfx1030, gfx1100–1102, gfx1150–1151, gfx1200–1201) in one binary — because upstream's ROCm release tarball carries RDNA targets only and compiled GPU code does not fall back. The tarball-lifted pair was proven 2026-09-15 on a 3× RX 7900 XTX (gfx1100) host; the source-built one still owes its run on hardware. The image itself served a whole model on one Radeon RDNA3 card (2026-10-23, 2026-10-25). |
| `opod-worker-llamacpp-cpu` | `worker-llamacpp/` (`Dockerfile.rpc-cpu`) | ghcr.io/ggml-org/llama.cpp:full (CPU; dev clusters, kind CI, a GPU-less node the plan names — the control plane's vendor "none") **plus a source-built RPC pair** in `/opt/llama-rpc` since 2026-09-14 (the upstream image has no rpc-server and no `--rpc`), so a CPU worker can be a part of a gang — the laptop gang drills (A12, D10) need no GPU. A few minutes of C++ on the build platform, never emulated: the local lane builds arm64 natively on Apple silicon, CI builds amd64 |
| `opod-worker-llamacpp-intel` | `worker-llamacpp/` (`Dockerfile.rpc-sycl`) | ghcr.io/ggml-org/llama.cpp:full-intel (SYCL/oneAPI; Arc A770 / Pro B60 with the i915/xe driver) **plus a source-built RPC pair** from `llama-rpc-sycl:<rel>`: upstream's own Intel recipe (same oneAPI image and level-zero) with `GGML_RPC=ON`, because neither the base nor the sycl release tarball carries an RPC backend. Served whole-model on an Arc A770 2026-09-18, as the Intel part of mixed-vendor RPC gangs, and as an all-Intel gang across two hosts (2026-10-28, which needs `GGML_SYCL_ENABLE_OPT=0` on the rpc-server, `e763153`); the B60 has not served |
| `opod-worker-vllm-nvidia` | `worker-vllm/` | vllm/vllm-openai:v0.33.0 |
| `opod-worker-vllm-amd` | `worker-vllm/` | vllm/vllm-openai-rocm:v0.33.0 — vLLM's own ROCm image, **one build for Instinct and Radeon** (gfx90a, gfx942, gfx950, gfx1100/1101, gfx1150/1151, gfx1200/1201; no RDNA2). It replaces AMD's `rocm/vllm`, which vLLM's docs mark deprecated, and it carries `nixl_rocm` for the KV connector, so nothing is compiled on top. The node's amdgpu driver must run ROCm 10.0 userspace (served on amdgpu 6.10.5). Override with `VLLM_AMD_BASE=`. ~25 GB base; not built by default. |
| `opod-worker-sglang-nvidia` | `worker-sglang/` | lmsysorg/sglang CUDA (`v0.5.21-cu130`, CUDA 13: NVIDIA driver 580 or newer). The agent runs `sglang.launch_server` on model load, as for any engine core drives. **A multi-node gang IS supported** since T8.10 (feature `shard_sglang`): a catalog entry with `sharding.engine: sglang` launches the same command on every part with `--dist-init-addr`/`--nnodes`/`--node-rank`, and **rank 0** serves the group. That is tensor parallel across a node by construction, which ADR-068 allows and logs loudly rather than refusing. `opod image ls` shows it as gang `sglang`. **One shape is refused:** a pipeline (`pp > 1`) of a Llama-family model with tied word embeddings crashes SGLang v0.5.21's last stage, so core refuses it by name (`sglang_pp_tied_llama`) before forming the gang — use tensor parallelism, one stage, or vLLM |
| `opod-worker-sglang-amd` | `worker-sglang/` | lmsysorg/sglang ROCm — **Instinct only**: the tags are `…-mi30x` (MI200/MI300) and `…-mi35x` (MI350), with no RDNA build at all, so a Radeon card serves through llama.cpp or vLLM instead. Override with `SGLANG_AMD_BASE=` |
| `opod-worker-sglang-intel` | `worker-sglang/` | lmsysorg/sglang `…-xpu` — upstream's target is **Arc B-series / Arc Pro B-series (Xe2)**; an **Arc A770 (Xe-HPG) served too** (2026-10-31, default `triton` attention backend), and through opod on 2026-11-07: one card, and a tensor-parallel gang of 2 across two A770 hosts (SGLang's own launcher, rank 0 serves). No Xe2 card has served yet. Override with `SGLANG_INTEL_BASE=` |
| `opod-worker-vllm-intel` | `worker-vllm/` | vllm/vllm-openai-xpu:v0.33.0 — vLLM's own XPU image (**Xe2/Xe3** — Arc B-series, Arc Pro B60 — and Max; **not Arc A-series**: on an A770 (2026-09-19, then on `intel/vllm` 0.21) the engine started with `--dtype=half` and fp64 emulation, loaded the model, and died on the first request with upstream's `Only XE2/XE3 cutlass kernel is supported currently` — use `opod-worker-llamacpp-intel` there; no Xe2 card has served through this image yet). Single-card serving until an Intel node proves more: we have run no Ray gang on the XPU backend. The base ships its oneAPI runtime as Python wheels and starts with plain `vllm serve`, so the worker's entrypoint needs no setup script. Override with `VLLM_INTEL_BASE=` |
| `opod-worker-vllm-tt` | `worker-tt/` | Tenstorrent's `tt-inference-server` vLLM build — **the tag must match the tt-metal and vLLM commits of the model spec being served**, see `worker-tt/README.md`. Serving proven on a Blackhole p150b 2026-09-15; needs `/dev/hugepages-1G` and a mounted model spec, which the control plane's Tenstorrent render supplies. Override with `VLLM_TT_BASE=` |
| `nvcr-trtllm-nvidia` | none — **run upstream, never built here** | `nvcr.io/nvidia/tensorrt-llm/release:1.2.1`, exactly as NVIDIA publishes it (T19.15). NVIDIA's container license forbids distributing a modified copy, so opod pushes no derived image: the chart names nvcr.io by digest, the worker pod copies `opod` and `entrypoint.sh` in from the leader image through an init container, and pulling it is the owner's acceptance of NVIDIA's terms. `trtllm-serve` on the PyTorch backend (safetensors, no engine build); one node only (multi-node needs MPI) |

**ghcr visibility.** Worker and leader packages must be **public** — nodes pull them anonymously and no
cluster should need a registry token to run them. A package first
published from a laptop starts **private**; the OCI `image.source` label links it to `opod-io/opod-core`,
but linking does not change visibility, and no REST API can. It is a one-click flip in the package's
settings page. Because that flip is manual and per package, a newly published image is private until
someone does it, and an endpoint on that vendor `ImagePullBackOff`es meanwhile — so check rather than
assume. This page deliberately no longer names which packages are private: the answer changes with a
click and a dated list here went stale twice. Check it from a machine with no credentials:
`docker logout ghcr.io && crane manifest ghcr.io/opod-io/<image>:<tag>` — an anonymous pull that works is
the only proof that matters.

Raw build (any lane): `docker buildx build --platform linux/amd64 -f images/worker-llamacpp/Dockerfile.rpc-cuda --build-arg BASE=… --build-arg LLAMA_RELEASE=… --build-context rpc-cuda=docker-image://ghcr.io/opod-io/llama-rpc-cuda:<rel> -t opod-worker-llamacpp-nvidia .` (`build.sh` passes the same arguments; without the `rpc-cuda` context the pair compiles locally)
Env contract: see `entrypoint.sh` header. Weights persist under `/data/models` (mount it).
