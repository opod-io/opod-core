# Two-node verification — 10-minute manual checklist

Opod's cross-node routing has automated coverage via `internal/leader/two_node_e2e_test.go` (an in-process register / heartbeat / placement-reconciliation simulation). This document is for the **real-hardware** verification: two physical machines, one network, end-to-end inference.

Walking the checklist on your own hardware confirms the path holds for your setup; nothing in this repo claims it for your machines.

## tl;dr — run the smoke script

If you've already got a leader + worker running and just want to confirm the wire path works, skip to:

```bash
LEADER=http://leader.lan:8080 \
WORKER=http://worker.lan:8081 \
ADMIN_KEY=sk-orc-... \
MODEL=llama-3.2-3b \
  ./scripts/two-node-smoke.sh
```

Six checks in under 30 seconds: leader healthz, admin auth, node count ≥ 2, worker healthz (direct), model registered, real chat round-trip. Exit codes 1–5 each map to a specific failure mode (asymmetric firewall, missing model, etc.) so CI / on-call playbooks can branch on them.

The full walkthrough below is for first-time setup or when the smoke script fails and you need to bisect.

## Pre-flight

- Two machines on the same LAN. macOS / Linux either way. Apple Silicon + Linux+NVIDIA is the most interesting mix.
- Ollama installed and running on **both** machines (`ollama serve` reachable at `http://127.0.0.1:11434` on each).
- Opod built from main (`go build ./cmd/opod`) or the latest signed release on both machines.
- Decide which is the **leader**. Pick the box you find it convenient to run the CLI on — it doesn't need to be the strongest, and it doesn't need a GPU: a leader with no local engine is router-only and `/readyz` says so.

## The walkthrough

### Step 1 — boot the leader

On the leader:

```bash
./opod up
```

You should see:

- a hardware line: `▶ detected darwin/arm64 · 24 GB RAM · 8 cores` — whatever this box has
- the default model and engine lines (`✔ engine: ollama at http://127.0.0.1:11434`)
- **Admin key printed once** — copy it. You'll need it.
- a `listening` log line for `:8080`, then the "Opod is ready." banner with `API: http://localhost:8080/v1`

In a second terminal on the leader:

```bash
./opod model add llama-3.2-3b      # small smoke-test model
./opod status                       # should show "nodes: 1 (1 ready)" and the model under "Installed models"
```

### Step 2 — mint a worker token

On the leader:

```bash
./opod token create --node
```

The output should look like:

```
✔ created node-join (id=k_…, scope=node)
  the key below is shown once — store it now
  on the worker: opod join "http://localhost:8080?token=<this key>"
sk-orc-XXXXXXXX
```

The key is the only line on stdout (`key=$(./opod token create --node)` holds just it); the other
lines are on stderr. The join line names this host's own address: replace it with one the worker
can reach, not `localhost`.

### Step 3 — join the worker

On the **second** machine, join with the leader's address and the key from step 2. Keep the quotes — an
unquoted `?` is a glob in zsh:

```bash
./opod join "http://192.0.2.42:8080?token=sk-orc-XXXXXXXX"
```

You should see:

- "▶ joining http://192.0.2.42:8080 as n_…", then "▶ address: <this machine's LAN IP>:8081 …"
- "✔ registered with leader http://192.0.2.42:8080 as n_… — it is placeable after its first heartbeat (≤5 s)"
- nothing per heartbeat — only a failed one logs (`heartbeat failed`)

### Step 4 — verify from the leader

Back on the leader:

```bash
./opod node ls
# Expect (the columns the CLI actually prints):
# ID             HOSTNAME             OS/ARCH      ADDRESS                STATE      LAST HB
# local          leader.local         darwin/arm64 127.0.0.1:8080         ready      2026-06-05T10:00:02Z
# n_def456       worker.local         linux/amd64  192.0.2.50:8081        ready      2026-06-05T10:00:01Z
```

```bash
./opod model add llama-3.2-3b --node n_def456   # without --node, add installs to the leader's own engine
# The worker pulls + loads it through its Ollama. Wait until it appears in `opod node show n_def456`.
```

The worker's next heartbeat (every 5 s) carries the new model. Then:

```bash
./opod node show n_def456
# The "loaded" line should list the model
```

### Step 5 — exercise cross-node routing

Send a chat request to the leader, asking for a model only the worker has loaded. The router should proxy to the worker transparently.

Easiest path:

1. On the worker only, install a second model that the leader doesn't have:
   ```bash
   ollama pull qwen2.5:0.5b
   ```
2. Wait ~10s for the heartbeat.
3. From any machine (use the admin key from step 1):
   ```bash
   curl http://<leader-ip>:8080/v1/chat/completions \
     -H "Authorization: Bearer <admin-key>" \
     -H "Content-Type: application/json" \
     -d '{"model":"qwen2.5:0.5b","messages":[{"role":"user","content":"say hi in 5 words"}]}'
   ```

You should get a normal OpenAI-shape response. To see that a worker served it, read the router's counter on the leader before and after: `curl -s http://<leader-ip>:8080/metrics | grep 'opod_router_picks_total{outcome="ok",path="worker"}'` goes up by one. The leader's request to the worker is **signed** (`X-Opod-Auth`, not a bearer token).

### Step 6 — kill the worker, watch graceful degradation

On the worker, `Ctrl-C` the `opod join` process. Then on the leader:

- The worker sends a **goodbye** on its way out (a final heartbeat declaring its engine `stopped`), so it should leave rotation within a second or two rather than at the heartbeat bound. If the goodbye is lost — the leader was restarting, the process was `kill -9`'d — wait for `router.heartbeat_max_age_seconds` instead (**30 s** by default; 60 s if you set it to 0).
- `./opod node ls` should show the worker's state as **`lost`** once its last heartbeat is older than that bound — not `down`, which is not a state this binary has. A worker that keeps heartbeating while its engine stays silent reads `engine-silent` instead.
- A request for `qwen2.5:0.5b` should now answer `503` with `Retry-After` and a message that says which it is (the worker's engine has stopped, or it stopped heartbeating), rather than hanging or blaming the leader's own engine. Other models on the same leader keep serving.

If the catalog entry has a `fallback:` chain declared, the router will retry the chain transparently. Verify by tailing the leader's stderr — you should see a `router fallback` log line.

### Step 7 — bring the worker back

On the worker, re-run the `opod join` command. After one heartbeat:

- `./opod node ls` shows state `ready` again
- The model becomes available again
- The pending request from step 6 (if you retry it) succeeds

## What to do if something breaks

| Symptom | Likely cause | Fix |
|---|---|---|
| Join command says "cannot reach the leader at …" | Leader not reachable on that address (bound elsewhere, or a firewall) | Check `OPOD_LISTEN` (`:8080` binds every interface) and that the worker can reach `http://<lan-ip>:8080/healthz`. `OPOD_EXTERNAL_URL` only changes the URL the leader *prints* and embeds in snippets |
| The node reads `ready`, but requests for its model fail | The worker can reach the leader, the leader can't reach the worker (asymmetric firewall): heartbeats go one way, requests the other | The worker's address in `opod node ls` must be reachable from the leader. Check macOS Firewall / Linux iptables; set `OPOD_ADVERTISE_ADDR` on the worker if the address is wrong |
| Worker registers but `opod node show` says `loaded (nothing)` | Ollama isn't running on the worker | `pgrep -f "ollama serve"` then `curl http://127.0.0.1:11434/api/tags` |
| Cross-node request hangs, or answers 503 `worker_unreachable` | The worker's HTTP server isn't reachable from the leader | `curl http://<worker-ip>:8081/healthz` from the leader. A connection is given 3 s, then the leader re-picks another worker for the same model; with none left the answer is `503` + `Retry-After` |
| Heartbeat returns 401 | Token revoked or wrong | Re-run `opod token create --node` on the leader, restart `opod join` on the worker |
| A worker answers 401 with `outside the ±5m0s window of now` | The two clocks differ by more than 5 minutes | `sudo sntp -sS time.apple.com` (macOS) / `sudo systemctl restart systemd-timesyncd` (Linux) |

## Reporting back

Once you've completed steps 1–7 successfully on real hardware:

1. Open an issue (or PR against this doc) noting the run, listing the two machines you used (OS + arch + RAM) so we capture the actual verified matrix.

If something *did* break, open an issue with the relevant transcript and the `opod doctor` output from both machines.
