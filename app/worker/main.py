import logging
import json
import os
import random
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from uuid import UUID

import httpx
from opentelemetry.instrumentation.utils import suppress_instrumentation
from opentelemetry.trace import SpanKind, StatusCode
from prometheus_client import start_http_server
from sqlalchemy import or_, select

from app import telemetry
from app.db.database import SessionLocal
from app.db.models import DeliveryAttempt, Event
from app.metrics import (
    DELIVERY_ATTEMPTS_TOTAL,
    DELIVERY_DURATION_SECONDS,
    WORKER_EVENTS_CLAIMED_TOTAL,
    WORKER_DELIVERY_ERRORS_TOTAL,
    metrics_enabled,
)


DELIVERY_URL = os.getenv("DELIVERY_URL", "http://127.0.0.1:8001/webhooks/test")
BATCH_SIZE = max(1, int(os.getenv("WORKER_BATCH_SIZE", "10")))
WORKER_CONCURRENCY = max(1, int(os.getenv("WORKER_CONCURRENCY", "4")))
MAX_ATTEMPTS = max(1, int(os.getenv("MAX_DELIVERY_ATTEMPTS", "5")))
POLL_INTERVAL = max(0.1, float(os.getenv("WORKER_POLL_INTERVAL", "2")))
DELIVERY_TIMEOUT = max(0.1, float(os.getenv("DELIVERY_TIMEOUT_SECONDS", "10")))
DELIVERY_MAX_RESPONSE_BYTES = max(0, int(os.getenv("DELIVERY_MAX_RESPONSE_BYTES", "65536")))
PROCESSING_LEASE = max(DELIVERY_TIMEOUT + 1, float(os.getenv("PROCESSING_LEASE_SECONDS", "60")))
BACKOFF_BASE = max(0.1, float(os.getenv("RETRY_BACKOFF_BASE_SECONDS", "2")))
BACKOFF_MAX = max(BACKOFF_BASE, float(os.getenv("RETRY_BACKOFF_MAX_SECONDS", "300")))
RETRY_AFTER_MAX_SECONDS = max(0.0, float(os.getenv("RETRY_AFTER_MAX_SECONDS", "86400")))
WORKER_METRICS_HOST = os.getenv("WORKER_METRICS_HOST", "127.0.0.1")
WORKER_METRICS_PORT = max(0, int(os.getenv("WORKER_METRICS_PORT", "9000")))

class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        data = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname.lower(),
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in (
            "event_id",
            "attempt_id",
            "response_status",
            "duration_ms",
            "error",
            "delivery_url",
            "max_attempts",
            "concurrency",
            "signal",
            "metrics_host",
            "metrics_port",
        ):
            if hasattr(record, key):
                data[key] = getattr(record, key)
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, default=str)


logging_handler = logging.StreamHandler()
logging_handler.setFormatter(JsonFormatter())
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), handlers=[logging_handler])
logger = logging.getLogger("relaygrid.worker")
stopping = threading.Event()


def aware_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def retry_delay(attempt_number: int, rng: random.Random | None = None) -> float:
    upper = min(BACKOFF_MAX, BACKOFF_BASE * (2 ** max(0, attempt_number - 1)))
    return (rng or random).uniform(upper * 0.5, upper)


def parse_retry_after(header_value: str | None, now: datetime) -> datetime | None:
    """Parse an HTTP Retry-After header into a bounded UTC datetime, or None if invalid/past."""
    if not header_value:
        return None
    raw = header_value.strip()
    if not raw:
        return None
    reference = aware_utc(now)
    max_at = reference + timedelta(seconds=RETRY_AFTER_MAX_SECONDS)
    if raw.isascii() and raw.isdigit():
        delay = int(raw)
        if delay <= 0:
            return None
        return min(reference + timedelta(seconds=min(delay, RETRY_AFTER_MAX_SECONDS)), max_at)
    try:
        parsed = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if parsed is None:
        return None
    target = aware_utc(parsed)
    if target <= reference:
        return None
    return min(target, max_at)


def claim_events(now: datetime | None = None, batch_size: int | None = None) -> list[tuple[UUID, UUID]]:
    """Claim due or lease-expired events and persist an in-flight attempt."""
    now = now or datetime.now(timezone.utc)
    lease_cutoff = now - timedelta(seconds=PROCESSING_LEASE)
    claimed: list[tuple[UUID, UUID]] = []
    traces: list[tuple[str | None, dict[str, str | int]]] = []
    started = time.time_ns()
    # The queries belong to no event yet, and most of the time they find none.
    with suppress_instrumentation(), SessionLocal() as db, db.begin():
        candidates = db.scalars(
            select(Event)
            .where(
                or_(
                    (Event.status.in_(("pending", "retry_scheduled")))
                    & or_(Event.next_attempt_at.is_(None), Event.next_attempt_at <= now),
                    (Event.status == "processing") & (Event.processing_started_at <= lease_cutoff),
                )
            )
            .order_by(Event.created_at, Event.id)
            .limit(batch_size or BATCH_SIZE)
            .with_for_update(skip_locked=True)
        ).all()

        for event in candidates:
            is_reclaimed = event.status == "processing"
            if is_reclaimed:
                previous = db.scalar(
                    select(DeliveryAttempt)
                    .where(DeliveryAttempt.event_id == event.id, DeliveryAttempt.status == "processing")
                    .order_by(DeliveryAttempt.attempt_number.desc())
                    .limit(1)
                )
                if previous:
                    previous.status = "interrupted"
                    previous.error = "Worker lease expired before attempt completed"
                    previous.completed_at = now
                    previous.duration_ms = max(0, int((now - aware_utc(previous.started_at)).total_seconds() * 1000))
                    if metrics_enabled():
                        DELIVERY_ATTEMPTS_TOTAL.labels(outcome="interrupted").inc()

            if event.attempts >= MAX_ATTEMPTS:
                event.status = "failed"
                event.last_error = event.last_error or "Maximum delivery attempts exhausted after worker interruption"
                event.processing_started_at = None
                if metrics_enabled():
                    DELIVERY_ATTEMPTS_TOTAL.labels(outcome="failed").inc()
                continue

            event.attempts += 1
            event.status = "processing"
            event.processing_started_at = now
            attempt = DeliveryAttempt(event_id=event.id, attempt_number=event.attempts, started_at=now)
            db.add(attempt)
            db.flush()
            claimed.append((event.id, attempt.id))
            if metrics_enabled():
                WORKER_EVENTS_CLAIMED_TOTAL.labels(
                    claim_type="reclaimed" if is_reclaimed else "fresh"
                ).inc()
            traces.append((event.traceparent, trace_attributes(event)))

    for traceparent, attributes in traces:
        with telemetry.span(
            "relaygrid.claim", context=telemetry.parent(traceparent), start_time=started, attributes=attributes
        ):
            pass
    return claimed


def trace_attributes(event: Event) -> dict[str, str | int]:
    return {"relaygrid.event.id": str(event.id), "relaygrid.attempt.number": event.attempts}


def deliver_event(event_id: UUID, attempt_id: UUID, client: httpx.Client | None = None) -> None:
    """Attempt one delivery, in the trace of the request that created the event."""
    with suppress_instrumentation(), SessionLocal() as db:
        event = db.get(Event, event_id)
        if event is None or event.status != "processing":
            return
        envelope = {"id": str(event.id), "event_type": event.event_type, "payload": event.payload}
        context, attributes = telemetry.parent(event.traceparent), trace_attributes(event)

    with telemetry.span("relaygrid.deliver", SpanKind.CONSUMER, context=context, attributes=attributes) as span:
        outcome = send_and_record(envelope, event_id, attempt_id, client)
        if outcome:
            span.set_attribute("relaygrid.delivery.outcome", outcome)
            if outcome != "delivered":
                span.set_status(StatusCode.ERROR)


def _drain_response(response: httpx.Response, max_bytes: int) -> None:
    """Drain at most max_bytes from a streaming response without buffering it."""
    if max_bytes <= 0:
        return
    drained = 0
    chunk_size = min(8192, max_bytes)
    try:
        for chunk in response.iter_raw(chunk_size=chunk_size):
            drained += len(chunk)
            if drained >= max_bytes:
                break
    except (httpx.RequestError, httpx.StreamError):
        # Status was already captured; exiting the stream context closes the response.
        return


def send_and_record(
    envelope: dict[str, Any], event_id: UUID, attempt_id: UUID, client: httpx.Client | None
) -> str | None:
    """Returns the status of the attempt, or None if another worker has taken over."""
    owns_client = client is None
    client = client or httpx.Client(timeout=DELIVERY_TIMEOUT, follow_redirects=False)
    started = time.monotonic()
    response_status: int | None = None
    retry_after_header: str | None = None
    error: str | None = None
    retryable = True

    try:
        with client.stream("POST", DELIVERY_URL, json=envelope) as response:
            response_status = response.status_code
            if 200 <= response.status_code < 300:
                retryable = False
            else:
                error = f"Destination returned HTTP {response.status_code}"
                retryable = response.status_code in (408, 425, 429) or response.status_code >= 500
                if retryable:
                    retry_after_header = response.headers.get("Retry-After")
            _drain_response(response, DELIVERY_MAX_RESPONSE_BYTES)
    except httpx.RequestError as exc:
        error = f"{type(exc).__name__}: {exc}"
        retryable = True
    finally:
        if owns_client:
            client.close()

    elapsed_seconds = max(0.0, time.monotonic() - started)
    duration_ms = max(0, int(elapsed_seconds * 1000))
    now = datetime.now(timezone.utc)
    outcome: str | None = None
    with SessionLocal() as db, db.begin():
        event = db.scalar(select(Event).where(Event.id == event_id).with_for_update())
        attempt = db.get(DeliveryAttempt, attempt_id)
        if event is None or attempt is None or attempt.status != "processing":
            return None
        attempt.completed_at = now
        attempt.response_status = response_status
        attempt.error = error
        attempt.duration_ms = duration_ms
        event.processing_started_at = None
        event.last_error = error

        if error is None:
            outcome = "delivered"
            attempt.status = "delivered"
            event.status = "delivered"
            event.delivered_at = now
            event.next_attempt_at = None
        elif retryable and event.attempts < MAX_ATTEMPTS:
            outcome = "retry_scheduled"
            delay = retry_delay(event.attempts)
            retry_at = now + timedelta(seconds=delay)
            upstream_retry_at = parse_retry_after(retry_after_header, now)
            if upstream_retry_at is not None and upstream_retry_at > retry_at:
                retry_at = upstream_retry_at
            attempt.status = "retry_scheduled"
            attempt.next_retry_at = retry_at
            event.status = "retry_scheduled"
            event.next_attempt_at = retry_at
        else:
            outcome = "failed"
            attempt.status = "failed"
            event.status = "failed"
            event.next_attempt_at = None
        outcome = attempt.status

    if outcome is not None and metrics_enabled():
        DELIVERY_ATTEMPTS_TOTAL.labels(outcome=outcome).inc()
        DELIVERY_DURATION_SECONDS.labels(outcome=outcome).observe(elapsed_seconds)

    logger.info(
        "delivery_finished",
        extra={"event_id": str(event_id), "attempt_id": str(attempt_id), "response_status": response_status, "duration_ms": duration_ms, "error": error},
    )
    return outcome


def start_worker_metrics_server(port: int | None = None, addr: str | None = None):
    """Start the worker Prometheus HTTP server when enabled and port > 0."""
    target_port = WORKER_METRICS_PORT if port is None else port
    target_addr = WORKER_METRICS_HOST if addr is None else addr
    if not metrics_enabled() or target_port <= 0:
        return None
    server, _thread = start_http_server(target_port, addr=target_addr)
    logger.info("worker_metrics_started", extra={"metrics_host": target_addr, "metrics_port": target_port})
    return server


def run_worker() -> None:
    logger.info(
        "worker_started",
        extra={"delivery_url": DELIVERY_URL, "max_attempts": MAX_ATTEMPTS, "concurrency": WORKER_CONCURRENCY},
    )
    metrics_server = start_worker_metrics_server()
    try:
        with httpx.Client(timeout=DELIVERY_TIMEOUT, follow_redirects=False) as client:
            telemetry.instrument_client(client)
            with ThreadPoolExecutor(max_workers=WORKER_CONCURRENCY, thread_name_prefix="relaygrid-delivery") as pool:
                while not stopping.is_set():
                    claimed = claim_events(batch_size=min(BATCH_SIZE, WORKER_CONCURRENCY))
                    futures = [pool.submit(deliver_event, event_id, attempt_id, client) for event_id, attempt_id in claimed]
                    for future in as_completed(futures):
                        try:
                            future.result()
                        except Exception:
                            if metrics_enabled():
                                WORKER_DELIVERY_ERRORS_TOTAL.inc()
                            logger.exception("delivery_worker_error")
                    if not claimed:
                        stopping.wait(POLL_INTERVAL)
    finally:
        if metrics_server is not None:
            metrics_server.shutdown()
            metrics_server.server_close()
    logger.info("worker_stopped")


def _request_stop(signum: int, _frame: object) -> None:
    logger.info("worker_shutdown_requested", extra={"signal": signum})
    stopping.set()


if __name__ == "__main__":
    telemetry.start("relaygrid-worker")
    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)
    run_worker()
