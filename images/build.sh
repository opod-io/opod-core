#!/usr/bin/env bash
# images/build.sh — the LOCAL image lane (zero GitHub Actions minutes).
#
# Cross-compiles `opod` for linux/amd64 on this machine, then builds every image
# with buildx on top of the official upstream base and pushes ONLY the thin opod
# layers to ghcr.io (base layers are already there). Nothing compiles under
# emulation: the Go build is native, and the llama.cpp RPC pairs (CUDA, ROCm,
# SYCL, CPU) come from the prebuilt ghcr.io/opod-io/llama-rpc-<vendor>:<LLAMA_RELEASE>
# images.
#
#   images/build.sh [--push] [--multi] [--dry-run] [--tag T] [image ...]
#       images: leader llamacpp-nvidia llamacpp-amd llamacpp-cpu llamacpp-intel vllm-nvidia
#               vllm-amd vllm-intel vllm-tt sglang-nvidia sglang-amd sglang-intel   (default: everything but
#               those six, whose bases are 7-25 GB and whose hardware proof is still owed)
#       ARCH=arm64 builds linux/arm64 instead (a local kind on Apple silicon; leader + llamacpp-cpu only —
#       the GPU bases are amd64). Tag gets a "-arm64" suffix so it never shadows the amd64 image.
#       --multi builds BOTH arches and publishes the two-arch index under the plain tag
#               (leader + llamacpp-cpu only; --push required, since an index lives in the registry).
#       tag:    dev-<short sha> unless --tag. There is no floating tag: a moving `latest`
#               is the rolling upstream tag ARCHITECTURE §7 forbids, and the CP re-pins a
#               digest per rollout anyway (ADR-017).
#       A dirty working tree cannot be pushed (ALLOW_DIRTY=1 to override): a published image
#               whose tag names a commit that does not contain it is unreproducible.
#   images/build.sh prune
#       keep the Mac lean: drop local opod-*:dev-* tags (they live in ghcr once pushed) and trim the
#       buildx cache to BUILD_KEEP (default 60GB: enough to hold every upstream base so nothing re-pulls).
#   images/build.sh rpc-bootstrap [cuda|sycl]
#       one-time: publish llama-rpc-<vendor>:<LLAMA_RELEASE> by lifting /opt/llama-rpc out of
#       a published worker image named by RPC_SOURCE (no compile). Re-run only after bumping LLAMA_RELEASE,
#       and then it must be a real build:  images/build.sh rpc-build [cuda|sycl]
#       (cuda ~60 min of nvcc, sycl a oneAPI icpx build; both amd64-only → an amd64 box or CI dispatch
#       `images.yml` with rpc=true / rpc_sycl=true. cpu builds natively per arch, here or in CI,
#       and its two halves are joined into one index.) Default vendor: cuda.
#   images/build.sh refresh-bases [--dry-run]
#       every upstream base is pinned as <ref>:<tag>@sha256:<digest> (ARCHITECTURE §7) in the Dockerfiles,
#       in this script and in .github/workflows/images.yml. This re-resolves each pinned <ref>:<tag> against
#       its registry and rewrites the digest in all three, so moving a base is one deliberate, reviewable
#       commit and never a side effect of a build. --dry-run prints what would move. Read-only against the
#       registries; needs `crane` or `docker buildx` (no daemon).
#   images/build.sh families <image-name>
#       prints the io.opod.gpu.families label value images/images.yaml declares for that image (empty when
#       it declares none). The CI lane stamps the label from this, so both lanes read one declaration.
#
# One-time login (token stays in the Docker credential store, never in the repo):
#   gh auth refresh -s write:packages && gh auth token | docker login ghcr.io -u "$(gh api user -q .login)" --password-stdin
set -euo pipefail
cd "$(dirname "$0")/.."

REG=${REG:-ghcr.io/opod-io}
SOURCE_URL=${SOURCE_URL:-https://github.com/opod-io/opod-core}
# vLLM publishes its own image per silicon: vllm/vllm-openai (CUDA),
# vllm/vllm-openai-rocm and vllm/vllm-openai-xpu, at one release. AMD's rocm/vllm
# and the ROCm/vllm fork are retired in their favour (vLLM's docs mark
# rocm/vllm deprecated). The ROCm image is ONE build for Instinct and Radeon:
# gfx90a, gfx942, gfx950, gfx1100/1101, gfx1150/1151, gfx1200/1201 (its
# PYTORCH_ROCM_ARCH) — no RDNA2. It carries nixl_rocm, which vLLM's NIXL
# connector imports on ROCm. ~25 GB base pull.
VLLM_AMD_BASE=${VLLM_AMD_BASE:-vllm/vllm-openai-rocm:v0.33.0@sha256:4fcd39b758b660c4e9c345c021e2ea8f0ccdb31e3c32507d676cc3005ae83fba}
# vLLM's XPU image (Arc B-series / Arc Pro B60, Data Center GPU Max). Single-card
# serving only until an Intel node proves more: vLLM's XPU backend has no Ray
# gang path we have run, so a plan that asks for one is refused upstream of this
# image, not by it. The digest is the amd64 manifest (the index also carries an
# attestation entry).
VLLM_INTEL_BASE=${VLLM_INTEL_BASE:-vllm/vllm-openai-xpu:v0.33.0@sha256:010bdc441c72ee222f459d3b688bb41317525f1bd7223afe6218490b0c526832}
# SGLang on AMD is published per Instinct generation and for Instinct ONLY: the
# tags are …-mi30x (MI200/MI300) and …-mi35x (MI350), with no RDNA build at all,
# so a Radeon card cannot run this image — llama.cpp or vLLM serve those. The
# v0.5.2-rocm630 tag this used to name never existed on Docker Hub.
SGLANG_AMD_BASE=${SGLANG_AMD_BASE:-lmsysorg/sglang:v0.5.19-rocm700-mi30x@sha256:590a815c128d7d5c83ef771ad768c9f8be82f64f7d0dbd98dc7b9f085b268a58}
# SGLang on Intel XPU: upstream's own -xpu image, built for Arc B-series and Arc Pro
# B-series (Xe2). The digest is the amd64 manifest (the index also carries an
# attestation entry).
SGLANG_INTEL_BASE=${SGLANG_INTEL_BASE:-lmsysorg/sglang:v0.5.22-xpu@sha256:faa2df98ab10ce10250fb2a2062f62876417611397008faf026a6425432332de}
# Tenstorrent's own tt-metal + vLLM release image. ~17 GB uncompressed, so the
# build is a thin layer on a very fat base — bump the tag deliberately and check
# it against the tt-kmd version on the fleet, which tt-metal is strict about.
# The tag must match the tt-metal/vLLM commits of the model spec being served
# (see images/worker-tt/README.md): the default is the one tt-inference-server
# 0.28.0 names for Llama-3.1-8B-Instruct on one Blackhole P150.
VLLM_TT_BASE=${VLLM_TT_BASE:-ghcr.io/tenstorrent/tt-inference-server/vllm-tt-metal-src-release-ubuntu-22.04-amd64:0.18.0-c49bb76-6b4a3a7@sha256:b1d9d8421069c0bc83541defa11769c5d92b4e87c49326bbbb04e29f0b158c91}
ARCH=${ARCH:-amd64}
PLATFORM=linux/$ARCH
LLAMA_RELEASE=$(sed -nE 's/^ARG LLAMA_RELEASE=(.*)$/\1/p' images/worker-llamacpp/Dockerfile.rpc-cuda)
# The prebuilt RPC pair per compiled vendor, substituted for the Dockerfile's
# rpc-<vendor> stage. One LLAMA_RELEASE for every llama.cpp image: it is read
# from the CUDA recipe and passed to each build, so the files cannot drift.
rpc_image() { echo "$REG/llama-rpc-$1:$LLAMA_RELEASE"; }
# which compiled RPC pair a worker image substitutes, or nothing
rpc_vendor_of() {
  case "$1" in
    llamacpp-nvidia) echo cuda ;;
    llamacpp-intel)  echo sycl ;;
    llamacpp-cpu)    echo cpu ;;
    llamacpp-amd)    echo rocm ;;
  esac
}

log() { printf '\033[1;34m▶ %s\033[0m\n' "$*" >&2; }
die() { printf '\033[1;31m✘ %s\033[0m\n' "$*" >&2; exit 1; }

# name  dockerfile  base  arches
# arches is the platforms the BASE exists for: the GPU bases are amd64-only, so
# only the leader and the CPU worker can carry a two-arch index (kind on Apple
# silicon pulls the arm64 half).
spec() {
  case "$1" in
    leader)          echo "opod-leader images/leader/Dockerfile - amd64,arm64" ;;
    llamacpp-nvidia) echo "opod-worker-llamacpp-nvidia images/worker-llamacpp/Dockerfile.rpc-cuda ghcr.io/ggml-org/llama.cpp:full-cuda@sha256:d6dcdd0a3d39c1a3a81931cc5c61f1ee2ace5f37554ea1c580c8deb510519c88 amd64" ;;
    llamacpp-amd)    echo "opod-worker-llamacpp-amd images/worker-llamacpp/Dockerfile.rpc-rocm ghcr.io/ggml-org/llama.cpp:full-rocm@sha256:ea6085645c4d4c19222b1a85ad371bbd858f8ba40e65cf6e14bc63dd37dd6293 amd64" ;;
    llamacpp-cpu)    echo "opod-worker-llamacpp-cpu images/worker-llamacpp/Dockerfile.rpc-cpu ghcr.io/ggml-org/llama.cpp:full@sha256:779bba28f1d17087e851bf8d3654aab51185f645997d2f4f298fcb770a6b941a amd64,arm64" ;;
    llamacpp-intel)  echo "opod-worker-llamacpp-intel images/worker-llamacpp/Dockerfile.rpc-sycl ghcr.io/ggml-org/llama.cpp:full-intel@sha256:bc5cb9bb2615b4c31e445e9a6f2135df5dc784a78507d61f8aaf423bd6b99980 amd64" ;;
    vllm-nvidia)     echo "opod-worker-vllm-nvidia images/worker-vllm/Dockerfile vllm/vllm-openai:v0.33.0@sha256:d825baf9ce4b1b6bfc5ecc7b79880c7e6748c65a72d697ce3d47607aafa84c6e amd64" ;;
    vllm-amd)        echo "opod-worker-vllm-amd images/worker-vllm/Dockerfile $VLLM_AMD_BASE amd64" ;;
    vllm-intel)      echo "opod-worker-vllm-intel images/worker-vllm/Dockerfile $VLLM_INTEL_BASE amd64" ;;
    sglang-nvidia)   echo "opod-worker-sglang-nvidia images/worker-sglang/Dockerfile lmsysorg/sglang:v0.5.21-cu130@sha256:b1259f3ea3275f66237c498ea388919729018bc9f01c3d638391e06e2cf3f469 amd64" ;;
    sglang-amd)      echo "opod-worker-sglang-amd images/worker-sglang/Dockerfile $SGLANG_AMD_BASE amd64" ;;
    sglang-intel)    echo "opod-worker-sglang-intel images/worker-sglang/Dockerfile $SGLANG_INTEL_BASE amd64" ;;
    vllm-tt)         echo "opod-worker-vllm-tt images/worker-tt/Dockerfile $VLLM_TT_BASE amd64" ;;
    *) die "unknown image '$1' (leader|llamacpp-nvidia|llamacpp-amd|llamacpp-cpu|llamacpp-intel|vllm-nvidia|vllm-amd|vllm-intel|sglang-nvidia|sglang-amd|sglang-intel|vllm-tt)" ;;
  esac
}

# families <image-name> — the GPU architecture generations that image's compiled
# code was built for, read from images/images.yaml, which is where they are
# DECLARED. It is stamped on the image as a label so an orchestrator can refuse
# a Radeon card an Instinct build (or an Arc A-series card an Xe2-only build)
# at plan time instead of discovering it as a kernel fault at first token.
#
# Reading the manifest rather than repeating the list here is the point: the
# four-place drift rule already covers images.yaml, and a copy in this file
# would be a fifth place to forget.
families() {
  awk -v want="  - name: $1" '
    $0 == want { inimg = 1; next }
    inimg && /^  - name: / { exit }
    inimg && /^    families: / { sub(/^    families: \[/, ""); sub(/\]$/, ""); gsub(/ /, ""); print; exit }
  ' images/images.yaml
}

# leader_features — the feature keys this tree's leader advertises on
# /admin/v1/capabilities, comma-separated: `opod version --features`, run from
# the SAME source as the image's binary (natively — dist/linux-* is a Linux
# binary and does not run on the Mac). Stamped on the leader image as
# io.opod.leader.features, so a control plane can read what a pinned leader
# speaks (its TLS listener first) from the image itself instead of guessing
# from a digest that is not its own chart's. One source, so it cannot drift.
# Sets LEADER_FEATURES once, in this shell (not in a $(…) subshell, where a
# die would only end the subshell and stamp an empty label).
leader_features() {
  [ -n "${LEADER_FEATURES:-}" ] && return 0
  LEADER_FEATURES=$(go run ./cmd/opod version --features) \
    || die "could not list the leader's features (go run ./cmd/opod version --features)"
  [ -n "$LEADER_FEATURES" ] || die "the leader advertised no features"
}

push=0 multi=0 dry=0 tag="" images=()
while [ $# -gt 0 ]; do
  case "$1" in
    --push) push=1 ;;
    --multi) multi=1 ;;
    --dry-run) dry=1 ;;
    --tag) tag=$2; shift ;;
    -h|--help) sed -n '2,45p' "$0"; exit 0 ;;
    rpc-bootstrap|rpc-build|prune|refresh-bases|families) mode=$1 ;;
    -*) die "unknown flag $1" ;;
    *) images+=("$1") ;;
  esac; shift
done
named=(${images[@]+"${images[@]}"})   # what was typed (bash 3.2-safe when empty); the rpc-* modes read their vendor from it
[ ${#images[@]} -eq 0 ] && images=(leader llamacpp-nvidia llamacpp-amd llamacpp-cpu llamacpp-intel vllm-nvidia)

run() { if [ $dry = 1 ]; then printf '  %q' "$@"; echo; else "$@"; fi; }

# refresh-bases: the digest a pinned <ref>:<tag> resolves to today. For a
# multi-arch base this is the INDEX digest, so one pin serves every platform.
resolve_digest() {
  if command -v crane >/dev/null 2>&1; then crane digest "$1"
  # The `Digest:` line, not `--format`: some buildx versions ignore the format
  # and print the whole manifest list.
  else docker buildx imagetools inspect "$1" | awk '/^Digest:/ && !d { d = $2 } END { print d }'; fi
}
refresh_bases() {
  local files=(images/*/Dockerfile* images/build.sh .github/workflows/images.yml)
  # A reference starts with a letter or digit: in `${VAR:-ref}` the `-` is the
  # shell's, and a pattern that let it start one read the pin as `-ref`.
  local pin_re='[A-Za-z0-9][A-Za-z0-9./_-]*:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}'
  local pinned ref old new moved=0 edits=()
  while read -r pinned; do
    ref=${pinned%@*} old=${pinned#*@}
    new=$(resolve_digest "$ref") || die "cannot resolve $ref — a registry that needs a login, or a tag upstream deleted"
    [[ $new =~ ^sha256:[0-9a-f]{64}$ ]] || die "$ref resolved to '$new', which is not a digest"
    if [ "$new" = "$old" ]; then log "unchanged  $ref"; continue; fi
    log "moved      $ref  ${old:0:19}… → ${new:0:19}…"
    moved=$((moved+1)); edits+=(-e "s|$pinned|$ref@$new|g")
  done < <(grep -ohE "$pin_re" "${files[@]}" | sort -u)
  [ $moved -gt 0 ] || { log "every base is already at today's digest"; return 0; }
  if [ $dry = 1 ]; then log "$moved base(s) would move (dry run: nothing written)"; return 0; fi
  # One pass at the end, through a temp file + rename: this script is one of the
  # files, and the running shell keeps reading the old inode.
  local f
  for f in "${files[@]}"; do
    sed "${edits[@]}" "$f" > "$f.refresh"
    if [ -x "$f" ]; then chmod +x "$f.refresh"; fi
    mv "$f.refresh" "$f"
  done
  log "$moved base(s) re-pinned — review the diff, rebuild, and commit the pins on their own"
}
if [ "${mode:-}" = refresh-bases ]; then refresh_bases; exit 0; fi
if [ "${mode:-}" = families ]; then
  [ ${#named[@]} -eq 1 ] || die "usage: images/build.sh families <image-name>"
  families "${named[0]}"; exit 0
fi

[ $dry = 1 ] || docker info >/dev/null 2>&1 || die "Docker daemon not running (open -a Docker)"

case "${mode:-}" in
  prune)
    log "removing local dev tags"
    docker images --format '{{.Repository}}:{{.Tag}}' | grep -E "^$REG/opod-[a-z-]+:dev-" | xargs -r docker rmi >/dev/null || true
    log "trimming build cache to ${BUILD_KEEP:-60GB}"
    run docker builder prune -f --keep-storage "${BUILD_KEEP:-60GB}" | tail -1
    docker system df
    exit 0 ;;
  rpc-bootstrap|rpc-build)
    vendor=${named[0]:-cuda}
    case "$vendor" in cuda|sycl|cpu|rocm) ;; *) die "$mode takes cuda, sycl, rocm or cpu, not '$vendor'" ;; esac
    out=$(rpc_image "$vendor")
    if [ "$mode" = rpc-bootstrap ]; then
      src=${RPC_SOURCE:?set RPC_SOURCE to the published worker image to lift /opt/llama-rpc from — there is no floating :latest to guess}
      log "publishing $out from $src (/opt/llama-rpc lifted, no compile)"
      run docker buildx build --platform $PLATFORM -t "$out" --push - <<DF
FROM scratch
COPY --from=$src /opt/llama-rpc /opt/llama-rpc
DF
    else
      # The CPU pair is plain C++ and builds natively on whatever this machine is
      # (arm64 here, amd64 in CI), so it is published per architecture and the two
      # halves are joined into one index. The CUDA and SYCL pairs need amd64 GPU
      # toolchains and are refused anywhere else rather than run under emulation.
      if [ "$vendor" = cpu ]; then
        a=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
        log "rpc build for $LLAMA_RELEASE → $out-$a (native $a)"
        run docker buildx build --platform "linux/$a" -f images/worker-llamacpp/Dockerfile.rpc-cpu --target rpc-export \
          --build-arg LLAMA_RELEASE="$LLAMA_RELEASE" -t "$out-$a" --push .
        log "join the index once both halves exist:  docker buildx imagetools create -t $out $out-amd64 $out-arm64"
      else
        [ "$(uname -m)" = x86_64 ] || [ $dry = 1 ] || die "rpc-build compiles for amd64 — run it on an amd64 box or dispatch images.yml; never emulated on this $(uname -m) machine"
        log "REAL rpc build for $LLAMA_RELEASE → $out ($vendor compiler, amd64 only)"
        run docker buildx build --platform linux/amd64 -f "images/worker-llamacpp/Dockerfile.rpc-$vendor" --target rpc-export \
          --build-arg LLAMA_RELEASE="$LLAMA_RELEASE" -t "$out" --push .
      fi
    fi
    exit 0 ;;
esac

sha=$(git rev-parse --short HEAD)
dirty=""; git diff --quiet HEAD -- 2>/dev/null || dirty="-dirty"
# S1: a pushed image must be reproducible from the commit its tag names. A dirty
# tree can still be built and loaded locally; it just cannot reach the registry.
if [ $push = 1 ] && [ -n "$dirty" ] && [ "${ALLOW_DIRTY:-0}" != 1 ]; then
  die "working tree is dirty — commit first, or ALLOW_DIRTY=1 to push an unreproducible image
     $(git status --porcelain | head -5)"
fi
[ -n "$tag" ] || tag="dev-$sha$dirty"
version="$sha$dirty"

# build <arch> <tag> — one image for one platform.
build_one() {
  local arch=$1 t=$2 dist=dist/linux-$1
  local args=(docker buildx build --platform "linux/$arch" -f "$file"
        --build-context "opod=$dist"
        --build-arg "VERSION=$version"
        # The standard OCI provenance labels. ghcr uses image.source to link a
        # package to its repository, which is also what makes a package
        # published from a public repo inherit public pull.
        --label "org.opencontainers.image.source=$SOURCE_URL"
        --label "org.opencontainers.image.revision=$sha"
        --label "org.opencontainers.image.licenses=Apache-2.0"
        -t "$REG/$name:$t")
  local fams; fams=$(families "$name")
  [ -n "$fams" ] && args+=(--label "io.opod.gpu.families=$fams")
  [ "$img" = leader ] && args+=(--label "io.opod.leader.features=$LEADER_FEATURES")
  [ "$base" != "-" ] && args+=(--build-arg "BASE=$base")
  case "$img" in llamacpp-*) args+=(--build-arg "LLAMA_RELEASE=$LLAMA_RELEASE") ;; esac
  local rv; rv=$(rpc_vendor_of "$img")
  if [ -n "$rv" ]; then
    local pair; pair=$(rpc_image "$rv")
    # The substituted pair must exist, or buildx would fall back to compiling
    # the rpc-<vendor> stage locally — under emulation, for an hour.
    [ $dry = 1 ] || docker buildx imagetools inspect "$pair" >/dev/null 2>&1 \
      || die "$pair is not readable — log in to ghcr (see the header), or if it was never published build it once: images.yml dispatch (rpc=true / rpc_sycl=true) or 'images/build.sh rpc-build $rv' on amd64"
    args+=(--build-context "rpc-$rv=docker-image://$pair")
  fi
  [ $push = 1 ] && args+=(--push)
  log "$name:$t (linux/$arch)$( [ $push = 1 ] && echo ' → push' )"
  run "${args[@]}" .
}

compile() {
  local arch=$1
  log "cross-compiling opod ($version) → dist/linux-$arch/opod"
  run env GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$version" -o "dist/linux-$arch/opod" ./cmd/opod
}

for img in "${images[@]}"; do
  read -r name file base arches <<<"$(spec "$img")"
  [ "$img" = leader ] && leader_features
  if [ $multi = 1 ]; then
    # The index is composed from per-arch tags and then VERIFIED, because the one
    # thing that can silently go wrong here is publishing under a name nobody
    # reads: a mistyped target once created ghcr packages called
    # "opod-leaderatest" while the real :latest stayed single-arch for two days.
    [ "$arches" = amd64,arm64 ] || die "$img has an amd64-only base — --multi cannot make an index for it"
    [ $push = 1 ] || die "--multi publishes an index in the registry; add --push"
    for a in amd64 arm64; do compile "$a"; build_one "$a" "$tag-$a"; done
    log "index $REG/$name:$tag ← $tag-amd64 + $tag-arm64"
    run docker buildx imagetools create -t "$REG/$name:$tag" "$REG/$name:$tag-amd64" "$REG/$name:$tag-arm64"
    if [ $dry = 0 ]; then
      got=$(docker buildx imagetools inspect "$REG/$name:$tag" | awk '/^ *Platform: */{print $2}' | grep -c '^linux/' || true)
      [ "$got" = 2 ] || die "$REG/$name:$tag is not a two-arch index (found $got linux platforms)"
      log "verified $REG/$name:$tag carries linux/amd64 + linux/arm64"
    fi
  else
    compile "$ARCH"
    build_one "$ARCH" "$tag$( [ "$ARCH" = amd64 ] || echo "-$ARCH" )"
  fi
done

[ $push = 1 ] && log "done. A cluster that pins images by digest picks the new one up when its operator re-pins (a rollout)."
exit 0
