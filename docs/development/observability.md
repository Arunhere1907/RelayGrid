# Local Observability Guide

RelayGrid exposes Prometheus metrics and opt-in OpenTelemetry distributed tracing without leaking event payloads, credentials, or high-cardinality identifiers.

## Prometheus Metrics

### Endpoints

| Process | Local URL | Compose URL | Toggle |
| --- | --- | --- | --- |
| API | `http://127.0.0.1:8001/metrics` | `http://api:8000/metrics` | `METRICS_ENABLED` (`true` default; `false` returns `404`) |
| Worker | `http://127.0.0.1:9000/metrics` | `http://worker:9000/metrics` | `METRICS_ENABLED`, `WORKER_METRICS_PORT=0` disables |

`/metrics` endpoints are unauthenticated and intended only for trusted/internal scrape networks.

A sample scrape config lives at [infrastructure/prometheus/prometheus.yml](../../infrastructure/prometheus/prometheus.yml).

### Key Metrics to Watch

- **Ingestion health:** `rate(relaygrid_events_ingested_total[5m])` grouped by `outcome` (`accepted`, `duplicate`, `conflict`, `rejected`, `error`).
- **API latency:** `histogram_quantile(0.95, sum(rate(relaygrid_http_request_duration_seconds_bucket[5m])) by (le, route))`.
- **Delivery outcomes:** `rate(relaygrid_delivery_attempts_total[5m])` grouped by `outcome` (`delivered`, `retry_scheduled`, `failed`, `interrupted`).
- **Delivery latency:** `histogram_quantile(0.95, sum(rate(relaygrid_delivery_duration_seconds_bucket[5m])) by (le, outcome))`.
- **Worker errors:** `rate(relaygrid_worker_delivery_errors_total[5m])` (should remain `0`).

## Distributed Tracing (OpenTelemetry + Jaeger)

Tracing is disabled by default until `OTEL_EXPORTER_OTLP_ENDPOINT` is configured.

Start the Compose stack with Jaeger enabled:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 docker compose --profile tracing up --build -d
```

Send an event, then open Jaeger at `http://127.0.0.1:16686` and inspect the trace spanning:

1. `POST /v1/events` (`relaygrid-api`)
2. `relaygrid.accept`
3. `relaygrid.claim` (`relaygrid-worker`)
4. `relaygrid.deliver`
5. Outbound HTTP `POST`

Only allowlisted attributes from `app/telemetry.py::EXPORTED_ATTRIBUTES` leave the process.
