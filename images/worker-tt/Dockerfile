# opod worker — vLLM on Tenstorrent, built on Tenstorrent's own tt-metal image.
#
# Why this one is shaped differently from the other workers: tt-metal's vLLM is
# not `vllm serve`. It is a wrapper (run_vllm_api_server.py) configured by env
# and a model spec, which loads the model at startup. So opod does not launch it —
# OPOD_ENGINE_START does, through start-engine.sh — and
# opod connects to the OpenAI API it exposes. That is precisely the contract
# core's vLLM driver already documents, and why the driver registers the
# aliases tt-openai/tenstorrent/tt: the wire protocol is the same, so there is
# no Tenstorrent-specific code anywhere in core.
#
# Verified on a Blackhole p150b Quietbox 2026-09-11: tt-metal opened all four
# chips through tt-kmd 2.11.0. Serving additionally needs the host's 1 GB
# hugepages mounted at /dev/hugepages-1G inside the container: without them the
# chips open but firmware init asserts (channel < get_num_host_channels()), so
# the pod spec must mount them — see README.md.
# The base is not "the latest tt image": each tt-inference-server model spec
# names the tt-metal and vLLM commits it was validated on for one (model,
# device) pair, and the image must carry exactly those. Release 0.28.0 names
# c49bb76 + 6b4a3a7 for Llama-3.1-8B-Instruct on one Blackhole P150, so that is
# the default; other pairs name other builds (README.md has the table). Choose by
# the spec, per endpoint:
#   images/build.sh --tag <t> vllm-tt  with  VLLM_TT_BASE=<image for that spec>
ARG BASE=ghcr.io/tenstorrent/tt-inference-server/vllm-tt-metal-src-release-ubuntu-22.04-amd64:0.18.0-c49bb76-6b4a3a7@sha256:b1d9d8421069c0bc83541defa11769c5d92b4e87c49326bbbb04e29f0b158c91

FROM --platform=$BUILDPLATFORM golang:1.27.5@sha256:3e9fdd830830e9c6005d172aefd8a14aa1fd193c9975c6cb244b7810173f6d1a AS opod
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /opod ./cmd/opod

FROM ${BASE}
# opod runs as root; start-engine.sh starts the engine as the base's own user and
# stops it as that user (see the script for why that matters on this hardware).
USER root
RUN (apt-get update && apt-get install -y --no-install-recommends ca-certificates curl bash && rm -rf /var/lib/apt/lists/*) || true
COPY --from=opod /opod /usr/local/bin/opod
COPY images/entrypoint.sh /usr/local/bin/opod-entrypoint.sh
COPY images/worker-tt/start-engine.sh /usr/local/bin/opod-tt-start-engine.sh
ENV OPOD_ROLE=worker \
    OPOD_ENGINE=vllm \
    OPOD_VLLM_ENDPOINT=http://127.0.0.1:8000 \
    OPOD_DATA_DIR=/var/lib/opod \
    OPOD_MODELS_DIR=/data/models \
    OPOD_ENGINE_START="exec /usr/local/bin/opod-tt-start-engine.sh"
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/opod-entrypoint.sh"]
