# ADR 0003: Fail-Closed Defaults and Strict Telemetry Allowlist

- **Status:** Accepted
- **Date:** 2026-12-29

## Context

Webhook payloads often contain sensitive business data, tokens, and customer identifiers. Observability pipelines (Prometheus metrics and OpenTelemetry traces) and authentication misconfigurations are common sources of accidental data leaks in infrastructure software.

## Decision

1. **Strict OpenTelemetry Allowlist:** `app/telemetry.py::AllowListExporter` exports only attributes listed in `EXPORTED_ATTRIBUTES` (no event payloads, `event_type`, idempotency keys, URLs, SQL text, or raw error messages).
2. **Bounded-Cardinality Metrics:** Prometheus metrics in `app/metrics.py` restrict labels strictly to bounded enums (`outcome`, `method`, FastAPI route template, `status_code`, `claim_type`). Unbounded identifiers are never emitted as labels.
3. **Fail-Closed Auth & Dev Route Gating:** Single-key API authentication fails closed unless operators explicitly opt into local-only development mode (`RELAYGRID_AUTH_DISABLED=true`), and `POST /webhooks/test` is gated behind `ENABLE_TEST_WEBHOOK=true`.

## Alternatives Considered

- **Denylist-based span scrubbing:** Easy to bypass when instrumentation libraries add new attribute names in upgrades.
- **Unauthenticated default API:** Too easy to deploy accidentally to shared or public networks.

## Consequences

- **Positive:** Safe observability out of the box with predictable Prometheus time-series cardinality.
- **Positive:** Accidental omissions in deployment env vars fail loudly at startup rather than silently exposing event data.
- **Trade-off:** Local development requires setting `RELAYGRID_AUTH_DISABLED=true` (provided in `.env.example`) or configuring `RELAYGRID_API_KEY`.
