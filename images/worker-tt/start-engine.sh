#!/usr/bin/env bash
# Starts Tenstorrent's vLLM server for the model spec the pod mounts, and stops it cleanly.
# opod-entrypoint.sh runs this through OPOD_ENGINE_START. Env, set by whoever makes the pod:
#   TT_MODEL_SPEC_JSON_PATH  the model spec (images/worker-tt/README.md says how to get one)
#   MODEL_WEIGHTS_PATH       a directory of Hugging Face safetensors + tokenizer
#   CACHE_ROOT               a writable volume
#   TT_CACHE_PATH            where the converted weights go, under CACHE_ROOT
set -euo pipefail
: "${TT_MODEL_SPEC_JSON_PATH:?TT_MODEL_SPEC_JSON_PATH is required: the Tenstorrent model spec to serve}"
: "${MODEL_WEIGHTS_PATH:?MODEL_WEIGHTS_PATH is required: the directory with the safetensors weights}"
: "${CACHE_ROOT:?CACHE_ROOT is required: a writable volume for the weights cache}"
: "${TT_CACHE_PATH:?TT_CACHE_PATH is required: a directory under CACHE_ROOT}"
APP_USER="${CONTAINER_APP_USERNAME:-container_app_user}"
APP_HOME="${TT_ENGINE_HOME:-/home/$APP_USER}"

# The vendor renamed these two after 0.10. Both names are set, so one image recipe serves either base.
export RUNTIME_MODEL_SPEC_JSON_PATH="$TT_MODEL_SPEC_JSON_PATH" MODEL_WEIGHTS_DIR="$MODEL_WEIGHTS_PATH"
# tt-metal's converted weights are its own format, so the cache is keyed by the build that wrote it:
# a node that rolls to a new image must not read the old one's files.
export TT_CACHE_PATH="$TT_CACHE_PATH/${TT_METAL_COMMIT_SHA_OR_TAG:-unknown}"

as_app() { setpriv --reuid "$APP_USER" --regid "$APP_USER" --init-groups env HOME="$APP_HOME" "$@"; }

for d in "$CACHE_ROOT" "$CACHE_ROOT/logs" "$TT_CACHE_PATH"; do
  mkdir -p "$d"
  chown "$APP_USER" "$d"
  chmod 2775 "$d"
done

. "$PYTHON_ENV_DIR/bin/activate"
cd "$APP_HOME/app/src"
# Newer servers insist on --tt-device even when the spec already names the device.
args=()
if grep -q -- '--tt-device' run_vllm_api_server.py; then
  args=(--tt-device "$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["device_type"].lower())' "$TT_MODEL_SPEC_JSON_PATH")")
fi

# exec inside a subshell, so $! is the server itself and not a shell that would swallow the signal.
( exec setpriv --reuid "$APP_USER" --regid "$APP_USER" --init-groups env HOME="$APP_HOME" \
    python run_vllm_api_server.py ${args[@]+"${args[@]}"} ) &
ENGINE=$!

# The engine runs as another user, and root without CAP_KILL (a pod that drops capabilities) may not
# signal it. The kill therefore runs as that user. It matters more here than elsewhere: an engine that
# is SIGKILLed can leave the chip hung ("failed to initialize FW! Try resetting the board").
signalled=0
trap 'signalled=1; as_app kill -TERM "$ENGINE" || true' TERM INT
rc=0
wait "$ENGINE" || rc=$?
# A trapped signal ends wait before the engine does, so wait again. Bash keeps a finished
# child's status, so this is right even when the engine is already gone.
while [ "$signalled" = 1 ]; do signalled=0; rc=0; wait "$ENGINE" || rc=$?; done
exit "$rc"
