# Changelog

All notable changes to RelayGrid will be documented here.

The project is currently under active development.

## [Unreleased]

### Added
- Initial FastAPI webhook ingestion endpoint.
- PostgreSQL-backed event persistence.
- SQLAlchemy database integration.
- Background webhook delivery worker.
- Basic exponential retry scheduling.
- Docker Compose PostgreSQL environment.
- PostgreSQL tests for the migration, concurrent claims, and idempotency keys.
- OpenTelemetry traces from the request to every delivery attempt, off by default.
- Optional `Idempotency-Key` on `POST /v1/events/{event_id}/replay`.
- `event_duplicate` and `event_idempotency_conflict` logs, and ingestion outcome metrics that exist from startup.

### Fixed
- Retries with `-0.0` or numbers from `1e16` up no longer return `409 Conflict` on PostgreSQL.
