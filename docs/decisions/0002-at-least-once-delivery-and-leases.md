# ADR 0002: At-Least-Once Delivery with Processing Leases

- **Status:** Accepted
- **Date:** 2026-12-29

## Context

Webhook delivery crosses an untrusted network boundary to external HTTP servers. Network partitions, timeouts, and worker crashes between sending an HTTP request and committing the database result make true exactly-once HTTP delivery impossible without cooperative two-phase protocols that webhook receivers do not support.

## Decision

Guarantee **at-least-once** delivery using explicit processing leases:

1. Claiming increments `attempts`, sets `status='processing'`, records `processing_started_at`, and inserts a `delivery_attempts` row inside a committed transaction **before** making any HTTP request.
2. Outbound HTTP responses are streamed and drained up to `DELIVERY_MAX_RESPONSE_BYTES` without buffering unbounded bodies; redirects are disabled.
3. Retryable failures (`408`, `425`, `429`, `5xx`, and network errors) schedule jittered exponential backoff (and respect valid `Retry-After` headers when implemented).
4. Leases older than `PROCESSING_LEASE_SECONDS` are eligible for reclaim by healthy workers; stale attempts are marked `interrupted` and events exceeding `MAX_DELIVERY_ATTEMPTS` transition to `failed`.

## Alternatives Considered

- **Fire-and-forget async tasks:** Risk silent event loss on process crashes.
- **Claiming inside a DB transaction held during HTTP calls:** Pins PostgreSQL connections and row locks during slow upstream calls, causing pool exhaustion and head-of-line blocking.

## Consequences

- **Positive:** Crashed workers never permanently strand events in `processing`.
- **Positive:** Database locks are held only for short claim/record transactions, never across network I/O.
- **Trade-off:** Duplicate delivery can occur after a crash between remote HTTP acceptance and local commit; receivers must be idempotent.
