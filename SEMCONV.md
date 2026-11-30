# HaystackAtHome semantic conventions

This document defines the telemetry contract of HaystackAtHome services: which
official OpenTelemetry semantic conventions each signal follows, and the
**HaystackAtHome conventions** for metrics of business logic that the official
specification does not cover.

Code side of this contract: `internal/telemetry/semconv.go` (attribute keys),
`internal/gw/server/metrics.go`, `internal/ss/storage/metrics.go`,
`internal/ss/service/metrics.go` (instruments).

## 1. Official OpenTelemetry conventions in use

All telemetry is produced with the OpenTelemetry Go SDK and follows semantic
conventions **v1.43.0** (`go.opentelemetry.io/otel/semconv/v1.43.0`, also used by
the `otelhttp` and `otelgrpc` instrumentations).

### Resource

| Attribute | Value | Set by |
|---|---|---|
| `service.name` | `haystack-gw`, `haystack-ss`, `haystack-loadgen` | code, `OTEL_SERVICE_NAME` |
| `service.namespace` | `haystack` | code |
| `service.version` | build version (`Vers.ion`) | code (ldflags) |
| `service.instance.id` | GW: config name (`alpha`); SS: `OTEL_RESOURCE_ATTRIBUTES` (`ss1`, `ss2`), host name by default | code / env |
| `deployment.environment.name` | `local-compose` | OpenTelemetry Collector `resource` processor |
| `host.name`, `process.pid`, `process.runtime.name`, `process.runtime.version`, `telemetry.sdk.*` | detected | SDK resource detectors |

### Traces

| Span | Conventions | Notes |
|---|---|---|
| GW HTTP server spans | [HTTP server spans](https://opentelemetry.io/docs/specs/semconv/http/http-spans/) | name `{method} {http.route}` (e.g. `PUT /{key}`); `http.route` is the Go `ServeMux` path template (`/{key}`, `/{$}` for the photo list); probes are not traced |
| GW → SS gRPC client spans, SS gRPC server spans | [RPC spans](https://opentelemetry.io/docs/specs/semconv/rpc/rpc-spans/), [gRPC](https://opentelemetry.io/docs/specs/semconv/rpc/grpc/) | `rpc.system.name=grpc`, `rpc.method=haystack.SS/PutObj`, `rpc.response.status_code` |
| loadgen HTTP client spans | [HTTP client spans](https://opentelemetry.io/docs/specs/semconv/http/http-spans/#http-client) | name `{method}` |

Context propagation: W3C Trace Context + Baggage on HTTP and gRPC, so one trace
covers loadgen → GW → SS.

### Metrics

| Metric | Conventions | Prometheus name |
|---|---|---|
| `http.server.request.duration`, `http.server.request.body.size`, `http.server.response.body.size` | [HTTP metrics](https://opentelemetry.io/docs/specs/semconv/http/http-metrics/) | `http_server_request_duration_seconds_*` |
| `http.client.request.duration` (loadgen) | HTTP metrics | `http_client_request_duration_seconds_*` |
| `rpc.server.call.duration`, `rpc.client.call.duration` | [RPC metrics](https://opentelemetry.io/docs/specs/semconv/rpc/rpc-metrics/) | `rpc_server_call_duration_seconds_*` |
| `go.memory.*`, `go.goroutine.count`, `go.processor.limit`, ... | [Go runtime metrics](https://opentelemetry.io/docs/specs/semconv/runtime/go-metrics/) | `go_memory_used_bytes`, `go_goroutine_count` |

Prometheus receives metrics through its native OTLP receiver with the default
translation: dots become underscores, units are added as suffixes (`_seconds`,
`_bytes`), counters get `_total`, and annotation units in braces (`{operation}`)
are dropped. Promoted resource attributes become the labels `service_name`,
`service_namespace`, `service_instance_id` and `deployment_environment_name`.

### Logs

Logs are structured (`log/slog`) and emitted twice:

- as OTLP log records through the `otelslog` bridge, sent to Loki: severity,
  body (message), attributes, and `trace_id` / `span_id` of the active span
  (stored by Loki as structured metadata);
- as JSON lines on stdout with the same fields plus `trace_id` and `span_id`.

Every log written inside a request (`InfoContext`, `ErrorContext`, ...) carries
the trace context, so Grafana links a log line to its trace and a trace to its
logs.

## 2. HaystackAtHome conventions

General rules:

- names use the `haystack.` namespace and follow OpenTelemetry
  [naming rules](https://opentelemetry.io/docs/specs/semconv/general/naming/):
  lower case, dot separated, singular nouns, no unit in the name;
- units are UCUM (`s`, `By`, `1`), counts use annotations (`{operation}`, `{object}`);
- counters are monotonic sums, sizes and durations are histograms, state that
  can go up and down (space, object counts) is an (observable) UpDownCounter;
- attribute values are low-cardinality enums listed below; photo keys and
  other unbounded values are never attributes;
- official attributes are reused where they exist (`error.type`, `disk.io.direction`).

### 2.1 Attributes

| Attribute | Type | Values | Description |
|---|---|---|---|
| `haystack.photo.operation` | string | `upload`, `download`, `delete`, `list` | Business operation of the photo API |
| `haystack.photo.outcome` | string | `success`, `not_found`, `unauthorized`, `invalid`, `unavailable`, `error` | Business result of an operation (see mapping below) |
| `haystack.auth.failure.reason` | string | `missing_credentials`, `signature_mismatch`, `clock_skew` | Why a request was rejected by authentication |
| `haystack.volume.id` | string | decimal volume key, e.g. `"3"` | Volume of a storage node; unique only together with `service.instance.id` |
| `haystack.volume.io.operation` | string | `read`, `write`, `delete`, `sync` | Volume I/O operation: object read, object write, delete marking, data sync |
| `haystack.volume.state` | string | `used`, `free` | Part of the volume space; `used + free = haystack.volume.limit` |
| `haystack.object.state` | string | `live`, `deleted` | State of an indexed object; deleted objects wait for compaction |
| `haystack.compaction.outcome` | string | `success`, `failure` | Result of a compaction run |
| `error.type` *(official)* | string | Go type of the error with generic `fmt`/`errors` wrappers skipped, e.g. `*fs.PathError`, `*models.ErrObjCSMismatch`; `context.Canceled`, `context.DeadlineExceeded` for cancelled operations (`internal/telemetry.ErrorType`) | Set on failures only |
| `disk.io.direction` *(official)* | string | `read`, `write` | Direction of volume data transfer |

Mapping of HTTP responses to `haystack.photo.outcome`:

| HTTP status | Outcome |
|---|---|
| 2xx | `success` |
| 404 | `not_found` |
| 401, 408 (signature mismatch, clock skew) | `unauthorized` |
| 503 | `unavailable` |
| other 4xx (bad request, too large) | `invalid` |
| other 5xx | `error` |

### 2.2 Photo API metrics (service `haystack-gw`, scope `HaystackAtHome/gw`)

| Metric | Instrument | Unit | Attributes | Description |
|---|---|---|---|---|
| `haystack.photo.operations` | Counter | `{operation}` | `haystack.photo.operation`, `haystack.photo.outcome` | Photo API operations by business outcome |
| `haystack.photo.size` | Histogram (boundaries 1 KiB … 5 MiB) | `By` | `haystack.photo.operation` (`upload`, `download`) | Size of successfully uploaded and downloaded photos |
| `haystack.photo.transferred` | Counter | `By` | `haystack.photo.operation` (`upload`, `download`) | Photo payload bytes successfully transferred |
| `haystack.auth.failures` | Counter | `{failure}` | `haystack.auth.failure.reason` | Requests rejected by authentication |

### 2.3 Storage node metrics (service `haystack-ss`, scope `HaystackAtHome/ss`)

| Metric | Instrument | Unit | Attributes | Description |
|---|---|---|---|---|
| `haystack.object.count` | Observable UpDownCounter | `{object}` | `haystack.volume.id`, `haystack.object.state` | Objects in the index of the node |
| `haystack.volume.usage` | Observable UpDownCounter | `By` | `haystack.volume.id`, `haystack.volume.state` | Volume space by state |
| `haystack.volume.limit` | Observable UpDownCounter | `By` | `haystack.volume.id` | Maximum size of a volume |
| `haystack.volume.reclaimable` | Observable UpDownCounter | `By` | `haystack.volume.id` | Data bytes of deleted objects that compaction can reclaim |
| `haystack.volume.io.duration` | Histogram (boundaries 0.1 ms … 10 s) | `s` | `haystack.volume.id`, `haystack.volume.io.operation` | Duration of successful volume I/O operations |
| `haystack.volume.io` | Counter | `By` | `haystack.volume.id`, `disk.io.direction` | Object data bytes read from and written to volumes |
| `haystack.volume.io.errors` | Counter | `{error}` | `haystack.volume.id`, `haystack.volume.io.operation`, `error.type` | Failed volume I/O operations |
| `haystack.object.write.aborted` | Counter | `{object}` | `haystack.volume.id` | Unfinished object writes discarded from the volume |
| `haystack.volume.recovery.discarded` | Counter | `By` | `haystack.volume.id` | Unfinished data truncated from volume tails on open |
| `haystack.compaction.duration` | Histogram (boundaries 10 ms … 1 h) | `s` | `haystack.volume.id`, `haystack.compaction.outcome`, `error.type` | Duration of compaction runs |
| `haystack.compaction.reclaimed` | Counter | `By` | `haystack.volume.id` | Volume bytes freed by successful compactions |
| `haystack.compaction.progress` | Gauge | `1` | `haystack.volume.id` | Progress of the running compaction copy, 0…1 |

Derived signals used by dashboards and alerts:

- volume utilization = `haystack.volume.usage{state=used} / haystack.volume.limit`;
- reclaimable share = `haystack.volume.reclaimable / haystack.volume.usage{state=used}`;
- business success ratio = `haystack.photo.operations{outcome=success} / haystack.photo.operations`.

## 3. Changing the conventions

A change of a name, unit, attribute or attribute value is a breaking change of
dashboards and alert rules (`deploy/grafana`). Update this file, the constants
in `internal/telemetry/semconv.go`, and the queries in the same change.
