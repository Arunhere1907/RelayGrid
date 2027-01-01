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
- Optional HMAC-SHA256 signing of outbound deliveries (`DELIVERY_SIGNING_SECRET`).
