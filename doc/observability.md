# Observability

HaystackAtHome is a write-once photo store: clients upload, download, delete and
list photos through the API gateway (GW), storage nodes (SS) keep them packed in
volume files. This document describes how the product is observed: telemetry
pipeline, dashboards, SLI/SLO and alerting. Telemetry naming is defined in
[`SEMCONV.md`](../SEMCONV.md), the photo API in [`api/openapi.yaml`](../api/openapi.yaml).

## Architecture

```
 loadgen ──HTTP──► GW ──gRPC──► SS ×2          (W3C trace context propagated end to end)
    │              │             │
    └──── OTLP/gRPC (traces, metrics, logs) ───► OpenTelemetry Collector
                                                   │ traces  ──► Tempo ──(service graph, span metrics)──┐
                                                   │ metrics ──► Prometheus (native OTLP receiver) ◄────┘
                                                   │ logs    ──► Loki (native OTLP endpoint)
                                                   ▼
                                     Grafana: datasources, dashboards, alert rules,
                                     Alertmanager ──webhook──► alert-sink
```

- **Instrumentation** — OpenTelemetry Go SDK only (`internal/telemetry`):
  `otelhttp` (GW server, loadgen client), `otelgrpc` (GW client, SS server), Go
  runtime metrics, own business instruments, `otelslog` log bridge. Export is
  configured with standard `OTEL_*` variables (`OTEL_EXPORTER_OTLP_ENDPOINT`,
  `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_METRIC_EXPORT_INTERVAL`, `OTEL_SDK_DISABLED`);
  without an endpoint the SDK stays no-op and only JSON logs are written.
- **Collector** (`deploy/otel-collector/config.yaml`) — the only telemetry
  endpoint of services; adds `deployment.environment.name`, batches and routes.
- **Backends** — Tempo (`deploy/tempo`), Prometheus (`deploy/prometheus`),
  Loki (`deploy/loki`), all provisioned for Grafana (`deploy/grafana`).
- **Correlation** — logs carry `trace_id`/`span_id` (Loki structured metadata and
  stdout JSON); Grafana links log → trace (Loki derived field), trace → logs and
  trace → metrics (Tempo datasource), metric exemplars → traces.

## Running

```bash
docker compose up --build -d          # or: podman compose up --build -d
```

| What | URL |
|---|---|
| Photo API | http://localhost:8080 (`/healthz`, `/readyz`) |
| Grafana | http://localhost:3000 (admin / admin, anonymous viewer enabled) |
| Prometheus | http://localhost:9090 |
| Tempo / Loki API | http://localhost:3200 / http://localhost:3100 |
| SS probes | inside the network: `ss1:8081`, `ss2:8081` (`/healthz`, `/readyz`) |

`docker compose down -v` stops everything and removes the data volumes.

### Probes

| Service | `/healthz` (liveness) | `/readyz` (readiness) |
|---|---|---|
| GW | process serves HTTP | every storage node of the hash ring answers `GetServiceInfo` (cached 2 s); body lists node states |
| SS | process serves HTTP | storage opened, object index built, gRPC accepting; 503 as soon as shutdown starts |

Compose health checks use them (`ss*` → `/readyz`, `gw1` → `/healthz`).

### Load generator and the readiness gate

`loadgen` (`cmd/loadgen`) polls `GET http://gw1:8080/readyz` every second and
starts traffic **only after HTTP 200**; if the gateway is not ready within
`-ready-timeout` it exits with code 1. This is the CI/CD pattern that keeps a
deployment that is still starting from failing load tests. Then it sends
~25 signed requests/s: uploads 30%, downloads 45%, deletes 10%, lists 5%, and
10% of deliberately bad requests (missing photo → 404, forged signature → 401,
oversized upload → 413) so every business outcome is present in telemetry.

## Dashboards

Folder **HaystackAtHome** in Grafana (home dashboard: Overview).

| Dashboard | Pattern | Content |
|---|---|---|
| **Overview** | SLO summary | SLI gauges of both services, business KPIs (uploads/min, downloads/min, stored photos, storage utilization), firing alerts, Tempo service map |
| **Photo API gateway** | RED + business | SLI vs SLO, error budget burn rate and remaining budget; request rate by route, responses by status, 5xx ratio, latency p50/p95/p99 and p95 by route; photo operations by outcome, traffic, photo size, auth failures; Go runtime; warning/error logs |
| **Storage nodes** | RED + USE | per node SLI vs SLO; gRPC call rate, status codes, server error ratio, p95 by method; volume utilization, reclaimable space, volume I/O latency/throughput/errors, aborted writes; stored objects, compaction runs and reclaimed space; Go runtime; warning/error logs |

Dashboards are generated JSON in `deploy/grafana/dashboards`, provisioned read-only.

## SLI and SLO

All SLOs are evaluated over a 5 minute window.

| Service | SLI | Good event | SLO |
|---|---|---|---|
| GW | availability | photo API request answered without 5xx | **99%** |
| GW | latency | request completed in < 250 ms | **95%** |
| SS | availability | gRPC call without a server-side status (`UNKNOWN`, `INTERNAL`, `UNAVAILABLE`, `DATA_LOSS`, `DEADLINE_EXCEEDED`, `UNIMPLEMENTED`); client outcomes such as `NOT_FOUND` are good | **99.5%** per node |
| SS | latency | gRPC call completed in < 250 ms | **95%** |

PromQL of the GW availability SLI:

```promql
1 - (sum(rate(http_server_request_duration_seconds_count{service_name="haystack-gw", http_response_status_code=~"5.."}[5m])) or vector(0))
  / sum(rate(http_server_request_duration_seconds_count{service_name="haystack-gw"}[5m]))
```

Error budget burn rate = error ratio / (1 − SLO); 1 means the budget is spent
exactly at the allowed pace, 14.4 means a 30-day budget would be gone in 2 days.

## Alerting

Grafana-managed rules (`deploy/grafana/provisioning/alerting/rules.yaml`),
evaluated every 30 s, delivered by Grafana Alertmanager to the webhook contact
point `haystack-oncall` (`alert-sink` container, see `docker logs haystack-alert-sink`).

| Rule | Condition | For | Severity |
|---|---|---|---|
| Gateway availability SLO violated | 5xx ratio (5m) > 1% | 1m | critical |
| Gateway latency SLO violated | requests ≥ 250 ms (5m) > 5% | 2m | warning |
| Gateway error budget fast burn | burn rate > 14.4 over both 5m and 1h | 0s | critical |
| Storage node availability SLO violated | server error ratio (5m) of a node > 0.5% | 1m | critical |
| Storage node volumes nearly full | used / limit of a node > 90% | 5m | warning |

Notifications are grouped by `alertname` and `service_name`, resolved
notifications are sent.

### Runbook

- **Gateway availability / fast burn** — open *Photo API gateway*, check
  *Responses by status code* and the error logs (each line links to its trace).
  `5xx` with `Unavailable` / `connection refused` in GW logs means a storage
  node is down: check `/readyz` of the gateway (lists node states) and the node
  container. `ResourceExhausted: no free space left` means the owning node is full.
- **Gateway latency** — *Latency p95 by route*; compare with *Call duration p95*
  and *Volume I/O duration p95* of storage nodes (slow `sync` = slow disk).
- **Storage node availability** — *Calls by status code* and node error logs.
- **Volumes nearly full** — *Volume utilization* and *Reclaimable space*:
  compaction can only free deleted photos; otherwise add volumes or nodes.

### Failure drill

Verified on the compose stack:

```bash
docker stop haystack-ss-2      # GW /readyz -> 503, photo API starts answering 5xx
# ~1-2 min: "Gateway availability SLO violated" and "Gateway error budget fast burn"
#           fire, alert-sink receives [FIRING] notifications
docker start haystack-ss-2     # GW /readyz -> 200
# ~5 min (5m SLI window): both rules resolve, alert-sink receives [RESOLVED]
```

## Findings made with this telemetry

Problems of the product that the dashboards exposed while this pipeline was
built (not fixed here, they change product behaviour):

1. **Hash ring routing does not distribute keys.** `HashRing.ChooseServer` looks
   up the raw photo key among 32-bit MD5 points of node names without hashing
   the key, and keys above the last point are clamped to the last node instead
   of wrapping to the first. With 63-bit keys every photo lands on one node:
   *Storage nodes → Call rate by method* shows `ss1` receiving no
   `PutObj`/`GetObj`/`DelObj`. Fixing it changes key placement, so stored
   photos need migration.
2. **Space accounting mismatch.** The service checks free space in data bytes
   while storage reserves full needle sizes, so a nearly full volume passes the
   service check and fails in storage with `failed to get object writer: EOF`
   (`Internal` instead of `ResourceExhausted`, GW 500).
