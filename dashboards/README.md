# Reference Grafana dashboards

Importable JSON for the Prometheus metrics that `opod` exposes at `/metrics`.

| File | What it shows |
|---|---|
| `cluster-overview.json` | Total RPS, p50/p95/p99 latency across all models, error rate, tokens/s (prompt vs completion). Its "Nodes up" and "Loaded models per node" panels stay empty (see below) |
| `per-model.json` | Same questions filtered to one model (selectable from a Grafana template variable) — useful for capacity planning or debugging a hot model. Its "Nodes this model is loaded on" panel stays empty (see below) |
| `per-node.json` | Meant as a per-node fleet view. **All four panels stay empty today**: they read only the two series that nothing sets (see below) |

The dashboards read these three series, which carry data:

- `opod_requests_total{model,protocol,outcome}` — counter
- `opod_request_duration_seconds{model,protocol,outcome}` — histogram
- `opod_request_tokens_total{model,direction}` — counter (`direction` is `prompt`|`completion`)

**Two more are declared but never set**, so they do not appear on `/metrics` and their panels show "No data":

- `opod_model_loaded{model,node}` — gauge (0/1)
- `opod_node_up{node,hostname}` — gauge (0/1)

`opod_router_attempt_duration_seconds{model,outcome}` is in the same state; no bundled panel reads it. For
the same questions, use what the leader does publish:

| Question | Where to read it |
|---|---|
| Which nodes are up, and what does each hold? | `opod node ls`, or `GET /admin/v1/nodes` with an admin key |
| How many workers can take a request now? | `workers` on `GET /loadz` |
| Which nodes are serving, in Prometheus? | `opod_router_inflight{node}` (requests in flight per node) and `opod_worker_slots{node}` (requests its engine serves at once; absent for a worker that states none) |

The three series that carry data are a **deliberate subset**. `/metrics` exposes more, and they are worth a panel if you
build your own: `opod_time_to_first_token_seconds{model}` (streamed answers only — the number a user
feels), the router series (`opod_router_picks_total{path,outcome}`, `opod_router_inflight{node}`,
`opod_router_fallback_total{op,reason}`,
`opod_router_cooldowns_active`, `opod_router_sticky_hits_total{outcome}`), the response cache
(`opod_cache_hits_total{path}` / `opod_cache_misses_total{path}`), the admission gate
(`opod_admission_slots{model}`, `opod_admission_in_flight{model,class}`, `opod_admission_held{class}`,
`opod_admission_wait_seconds{class}`, `opod_admission_slot_waits_total{class}`, `opod_admission_held_total{outcome}`,
`opod_admission_shed_total{class,reason}`, `opod_admission_ungoverned_workers{model}`), the usage queue
(`opod_usage_queue_bytes`, `opod_usage_queue_records`, `opod_usage_dropped_total{reason}`, `opod_usage_sent_total`,
`opod_usage_export_errors_total`) and the prefill/decode handoff (`opod_pd_handoff_total{outcome}`,
`opod_pd_handoff_seconds{prefill,decode}`, and per worker `opod_pd_transfer_bytes_total{node}`,
`opod_pd_transfer_seconds_total{node}`, `opod_pd_transfers_total{node}`, `opod_pd_kv_fetch_requests{node,stage}`).
There are also three gauges under vLLM's names (`vllm:num_requests_waiting`, `vllm:num_requests_running`,
`vllm:kv_cache_usage_perc`), described in [docs/SCALING-SIGNALS.md](../docs/SCALING-SIGNALS.md). The code that
decides is `internal/metrics/metrics.go`, plus `pdtransfer.go` and `vllmalias.go` in `internal/leader/`.

Example: the p95 time to first token per model, over five minutes:

```promql
histogram_quantile(0.95, sum by (le, model) (rate(opod_time_to_first_token_seconds_bucket[5m])))
```

For anything the metrics cannot answer about *capacity* — queue depth, KV-cache use, TTFT
percentiles, how many workers hold a card with a dead engine — read `GET /loadz` instead; it is the
autoscaling contract and it is documented in [docs/SCALING-SIGNALS.md](../docs/SCALING-SIGNALS.md).

## Importing

1. In Grafana, **Dashboards → New → Import**.
2. Upload the JSON file or paste its contents.
3. When prompted for a Prometheus data source, pick the one that scrapes your Opod leader's `/metrics`.

That's it — no edits needed. The dashboards use a `${DS_PROMETHEUS}` variable so they bind to whichever data source you pick.

## Scraping Opod

Minimal Prometheus scrape config (`prometheus.yml`):

```yaml
scrape_configs:
  - job_name: opod
    metrics_path: /metrics
    scrape_interval: 15s
    static_configs:
      - targets: ['localhost:8080']
```

**Scrape the probe port instead, when there is one.** Setting `probe_listen` (`OPOD_PROBE_LISTEN=:8082`; not `:8081`, where a worker on the same machine listens)
puts `/healthz`, `/readyz`, `/loadz` and `/metrics` on a second listener that is **always plain HTTP**,
whatever TLS the main one speaks. That is the target you want: if the leader serves a certificate
(`tls_cert` / `tls_key`), scraping the main port means handing Prometheus that CA — or, in practice,
turning verification off. Nothing authenticated is routed to the probe port and its router is built
from scratch, so a new `/admin/v1` route cannot appear there by accident. Point the scrape config at
`localhost:8082` and leave `:8080` for clients.

**Note:** `/metrics` is registered before the auth middleware and is always unauthenticated by design — `auth.require_keys` only protects the `/v1/*` API surface, not metrics. There is no way to authenticate it or to serve metrics *only*. So if the port is reachable beyond localhost, protect it at the network level: bind to a private interface, firewall it to your Prometheus host, or front it with a reverse proxy that enforces auth. (An `authorization:` bearer block in the scrape config is only meaningful if such a proxy requires it — Opod itself ignores it on `/metrics`.)

## Compatibility

Tested against Grafana 10.x and 11.x with `schemaVersion: 39`. Older Grafana (≤ 9.x) may need a one-time export-and-reimport to upgrade the schema.

## Modifying

These are intentionally minimal — three dashboards over a handful of series. Fork them if you want richer cuts (the router and TTFT series above, per-protocol breakdowns, alert rules, multi-cluster mixins). Upstream PRs welcome if you find a panel that's broadly useful.
