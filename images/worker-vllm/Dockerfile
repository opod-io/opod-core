# opod worker — vLLM on the OFFICIAL vllm image, one per silicon at one release:
#   nvidia: BASE=vllm/vllm-openai   amd: BASE=vllm/vllm-openai-rocm   intel: BASE=vllm/vllm-openai-xpu
# Each already carries its KV connector runtime (nixl on CUDA and XPU,
# nixl_rocm on ROCm), so nothing is compiled here.
ARG BASE=vllm/vllm-openai:v0.33.0@sha256:d825baf9ce4b1b6bfc5ecc7b79880c7e6748c65a72d697ce3d47607aafa84c6e
# Stage `opod` = the binary. CI compiles it here; the LOCAL lane (images/build.sh)
# overrides this stage with a prebuilt cross-compiled binary via
# `--build-context opod=dist/linux-amd64` so nothing compiles under emulation.
FROM --platform=$BUILDPLATFORM golang:1.27.5@sha256:3e9fdd830830e9c6005d172aefd8a14aa1fd193c9975c6cb244b7810173f6d1a AS opod
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
# Cross-compile from the BUILD platform: a two-arch index must never compile Go
# under emulation (the arm64 half of the leader image is what a kind cluster on
# Apple silicon pulls).
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /opod ./cmd/opod

FROM ${BASE}
RUN (apt-get update && apt-get install -y --no-install-recommends ca-certificates curl bash && rm -rf /var/lib/apt/lists/*) || true
# Ray is what vLLM runs a MULTI-NODE gang over (--distributed-executor-backend
# ray: pipeline stages on different machines, ADR-040 R4). The upstream image
# stopped carrying it (v0.27.1: "No module named 'ray'", design-partner cell
# 2026-09-14), so the worker adds the pinned wheel where the base has none; a
# single-node worker never imports it.
ARG RAY_VERSION=2.58.0
RUN python3 -c "import ray" 2>/dev/null || pip install --no-cache-dir "ray[default]==${RAY_VERSION}"
COPY --from=opod /opod /usr/local/bin/opod
COPY images/entrypoint.sh /usr/local/bin/entrypoint.sh
ENV OPOD_ROLE=worker OPOD_ENGINE=vllm OPOD_DATA_DIR=/var/lib/opod OPOD_MODELS_DIR=/data/models VLLM_WORKER_MULTIPROC_METHOD=spawn
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
