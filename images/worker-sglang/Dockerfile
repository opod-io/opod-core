# opod worker — SGLang on the OFFICIAL lmsysorg image.
#   nvidia: BASE=lmsysorg/sglang:v0.5.21-cu130    amd: BASE=lmsysorg/sglang:v0.5.19-rocm700-mi30x
#   intel:  BASE=lmsysorg/sglang:v0.5.22-xpu
#
# The same shape as images/worker-vllm: the base brings the engine and its CUDA
# stack, we add the opod binary, the catalog and the shared entrypoint. Nothing
# SGLang-specific lives in the image — the engine's flags and its metric names
# are the driver's business (internal/engines/sglang).
ARG BASE=lmsysorg/sglang:v0.5.21-cu130@sha256:b1259f3ea3275f66237c498ea388919729018bc9f01c3d638391e06e2cf3f469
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
COPY --from=opod /opod /usr/local/bin/opod
COPY images/entrypoint.sh /usr/local/bin/entrypoint.sh
ENV OPOD_ROLE=worker OPOD_ENGINE=sglang OPOD_DATA_DIR=/var/lib/opod OPOD_MODELS_DIR=/data/models
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
