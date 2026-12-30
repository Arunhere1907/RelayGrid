from datetime import datetime, timedelta, timezone
import logging
from random import Random
from threading import Event as SignalEvent, Thread
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from sqlalchemy import select

from app.db.models import DeliveryAttempt, Event
from app.worker import main as worker


def make_event(factory, **values):
    with factory() as db:
        event = Event(event_type="test.event", payload={"value": 1}, **values)
        db.add(event)
        db.commit()
        db.refresh(event)
        return event.id


def test_worker_shutdown_drains_inflight_delivery_and_closes_metrics(monkeypatch):
    monkeypatch.delenv("METRICS_ENABLED", raising=False)
    started = SignalEvent()
    release = SignalEvent()
    completed = SignalEvent()

    class FakeClient:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    class FakeMetricsServer:
        def __init__(self):
            self.shutdown_called = False
            self.close_called = False

        def shutdown(self):
            self.shutdown_called = True

        def server_close(self):
            self.close_called = True

    server = FakeMetricsServer()

    def deliver(*_args):
        started.set()
        assert release.wait(2)
        completed.set()

    monkeypatch.setattr(worker, "start_worker_metrics_server", lambda: server)
    monkeypatch.setattr(worker, "build_delivery_client", FakeClient)
    monkeypatch.setattr(worker.telemetry, "instrument_client", lambda _client: None)
    monkeypatch.setattr(worker, "claim_events", lambda **_kwargs: [("event", "attempt")])
    monkeypatch.setattr(worker, "deliver_event", deliver)
    worker.stopping.clear()
    worker_thread = Thread(target=worker.run_worker)
    worker_thread.start()

    try:
        assert started.wait(1)
        worker.stopping.set()
        release.set()
        worker_thread.join(1)
        assert not worker_thread.is_alive()
        assert completed.is_set()
        assert server.shutdown_called
        assert server.close_called
    finally:
        release.set()
        worker.stopping.clear()


def test_worker_shutdown_timeout_logs_counts_and_closes_metrics(monkeypatch, caplog):
    monkeypatch.delenv("METRICS_ENABLED", raising=False)
    monkeypatch.setattr(worker, "WORKER_SHUTDOWN_GRACE_SECONDS", 0.01)
    started = SignalEvent()
    release = SignalEvent()
    completed = SignalEvent()

    class FakeClient:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    class FakeMetricsServer:
        def __init__(self):
            self.shutdown_called = False
            self.close_called = False

        def shutdown(self):
            self.shutdown_called = True

        def server_close(self):
            self.close_called = True

    server = FakeMetricsServer()

    def deliver(*_args):
        started.set()
        release.wait(2)
        completed.set()

    monkeypatch.setattr(worker, "start_worker_metrics_server", lambda: server)
    monkeypatch.setattr(worker, "build_delivery_client", FakeClient)
    monkeypatch.setattr(worker.telemetry, "instrument_client", lambda _client: None)
    monkeypatch.setattr(worker, "claim_events", lambda **_kwargs: [("event", "attempt")])
    monkeypatch.setattr(worker, "deliver_event", deliver)
    worker.stopping.clear()
    worker_thread = Thread(target=worker.run_worker)
    worker_thread.start()

    try:
        assert started.wait(1)
        with caplog.at_level(logging.WARNING, logger="relaygrid.worker"):
            worker.stopping.set()
            worker_thread.join(1)
        assert not worker_thread.is_alive()
        assert server.shutdown_called
        assert server.close_called
        drain_record = next(
            record for record in caplog.records if record.getMessage() == "worker_shutdown_drain_timeout"
        )
        assert drain_record.completed == 0
        assert drain_record.pending == 1
        assert not hasattr(drain_record, "delivery_url")
        assert "secret" not in drain_record.getMessage()
    finally:
        release.set()
        worker.stopping.clear()
    assert completed.wait(1)


def test_shutdown_drain_cancels_queued_delivery_futures(monkeypatch):
    monkeypatch.setattr(worker, "WORKER_SHUTDOWN_GRACE_SECONDS", 0.01)
    running_started = SignalEvent()
    release_running = SignalEvent()
    queued_started = SignalEvent()
    worker.stopping.clear()

    def running_task():
        running_started.set()
        release_running.wait(2)

    pool = ThreadPoolExecutor(max_workers=1)
    running = pool.submit(running_task)
    assert running_started.wait(1)
    queued = pool.submit(queued_started.set)
    worker.stopping.set()
    try:
        assert worker._drain_futures(pool, [running, queued]) is False
        assert queued.cancelled()
        assert not queued_started.is_set()
    finally:
        release_running.set()
        pool.shutdown(wait=True, cancel_futures=True)
        worker.stopping.clear()


def test_claim_and_successful_delivery_are_recorded(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    event_id = make_event(database)
    claimed = worker.claim_events()
    assert len(claimed) == 1
    assert claimed[0][0] == event_id

    transport = httpx.MockTransport(lambda request: httpx.Response(204))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    with database() as db:
        event = db.get(Event, event_id)
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert event.status == "delivered"
        assert event.attempts == 1
        assert event.delivered_at is not None
        assert attempt.status == "delivered"
        assert attempt.response_status == 204
        assert attempt.duration_ms is not None


def test_transient_failure_schedules_jittered_retry(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 3)
    event_id = make_event(database)
    claimed = worker.claim_events()
    transport = httpx.MockTransport(lambda request: httpx.Response(503))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    with database() as db:
        event = db.get(Event, event_id)
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert event.status == "retry_scheduled"
        assert event.next_attempt_at is not None
        assert attempt.status == "retry_scheduled"
        assert attempt.response_status == 503
        assert attempt.next_retry_at == event.next_attempt_at
    assert worker.retry_delay(1, Random(4)) >= worker.BACKOFF_BASE * 0.5


def test_permanent_failure_dead_letters_event(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    event_id = make_event(database)
    claimed = worker.claim_events()
    transport = httpx.MockTransport(lambda request: httpx.Response(400))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)
    with database() as db:
        assert db.get(Event, event_id).status == "failed"
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert attempt.status == "failed"
        assert attempt.response_status == 400


def test_retryable_failure_at_attempt_limit_dead_letters_event(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 1)
    event_id = make_event(database)
    claimed = worker.claim_events()
    transport = httpx.MockTransport(lambda request: httpx.Response(503))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)
    with database() as db:
        assert db.get(Event, event_id).status == "failed"
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert attempt.status == "failed"
        assert attempt.response_status == 503


def test_expired_worker_lease_is_reclaimed_with_attempt_history(database, monkeypatch):
    monkeypatch.setattr(worker, "PROCESSING_LEASE", 5)
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 3)
    event_id = make_event(
        database,
        status="processing",
        attempts=1,
        processing_started_at=datetime.now(timezone.utc) - timedelta(seconds=10),
    )
    with database() as db:
        db.add(DeliveryAttempt(event_id=event_id, attempt_number=1, status="processing"))
        db.commit()

    claimed = worker.claim_events()
    assert len(claimed) == 1
    with database() as db:
        attempts = db.scalars(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id).order_by(DeliveryAttempt.attempt_number)).all()
        event = db.get(Event, event_id)
        assert [attempt.status for attempt in attempts] == ["interrupted", "processing"]
        assert event.attempts == 2
        assert event.status == "processing"


def test_exhausted_event_after_worker_crash_becomes_failed(database, monkeypatch):
    monkeypatch.setattr(worker, "PROCESSING_LEASE", 5)
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 1)
    event_id = make_event(
        database,
        status="processing",
        attempts=1,
        next_attempt_at=datetime.now(timezone.utc) + timedelta(minutes=5),
        processing_started_at=datetime.now(timezone.utc) - timedelta(seconds=10),
    )
    claimed = worker.claim_events()
    assert claimed == []
    with database() as db:
        event = db.get(Event, event_id)
        assert event.status == "failed"
        assert event.processing_started_at is None
        assert event.next_attempt_at is None


def test_reclaim_interrupts_all_stale_processing_attempts(database, monkeypatch):
    monkeypatch.setattr(worker, "PROCESSING_LEASE", 5)
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 4)
    old = datetime.now(timezone.utc) - timedelta(seconds=30)
    event_id = make_event(database, status="processing", attempts=2, processing_started_at=old)
    with database() as db:
        db.add_all(
            [
                DeliveryAttempt(event_id=event_id, attempt_number=1, status="processing", started_at=old),
                DeliveryAttempt(event_id=event_id, attempt_number=2, status="processing", started_at=old),
            ]
        )
        db.commit()

    claimed = worker.claim_events()
    assert len(claimed) == 1
    with database() as db:
        attempts = db.scalars(
            select(DeliveryAttempt)
            .where(DeliveryAttempt.event_id == event_id)
            .order_by(DeliveryAttempt.attempt_number)
        ).all()
        assert [attempt.status for attempt in attempts] == ["interrupted", "interrupted", "processing"]


def test_retry_scheduled_event_is_claimed_when_due(database, monkeypatch):
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 3)
    event_id = make_event(
        database,
        status="retry_scheduled",
        attempts=1,
        next_attempt_at=datetime.now(timezone.utc) - timedelta(seconds=1),
    )
    claimed = worker.claim_events()
    assert len(claimed) == 1
    assert claimed[0][0] == event_id


def test_connection_error_is_recorded_as_retryable(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    event_id = make_event(database)
    claimed = worker.claim_events()
    transport = httpx.MockTransport(lambda request: (_ for _ in ()).throw(httpx.ConnectError("offline")))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)
    with database() as db:
        event = db.get(Event, event_id)
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert event.status == "retry_scheduled"
        assert "ConnectError" in attempt.error


class TrackingStream(httpx.SyncByteStream):
    def __init__(self, chunks, error_after=None):
        self._chunks = list(chunks)
        self._error_after = error_after
        self.bytes_yielded = 0
        self.exhausted = False
        self.closed = False

    def __iter__(self):
        for index, chunk in enumerate(self._chunks):
            if self._error_after is not None and index >= self._error_after[0]:
                raise self._error_after[1]
            self.bytes_yielded += len(chunk)
            yield chunk
        self.exhausted = True

    def close(self):
        self.closed = True


def test_streaming_oversized_response_is_delivered_without_full_read(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "DELIVERY_MAX_RESPONSE_BYTES", 1024)
    event_id = make_event(database)
    claimed = worker.claim_events()

    stream = TrackingStream([b"x" * 1024 for _ in range(100)])
    transport = httpx.MockTransport(lambda request: httpx.Response(200, stream=stream))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    assert stream.closed is True
    assert stream.exhausted is False
    assert stream.bytes_yielded == 1024

    with database() as db:
        event = db.get(Event, event_id)
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert event.status == "delivered"
        assert event.delivered_at is not None
        assert attempt.status == "delivered"
        assert attempt.response_status == 200
        assert attempt.duration_ms is not None
        assert attempt.error is None


@pytest.mark.parametrize(
    ("status_code", "expected_status"),
    [
        (200, "delivered"),
        (204, "delivered"),
        (302, "failed"),
        (400, "failed"),
        (408, "retry_scheduled"),
        (425, "retry_scheduled"),
        (429, "retry_scheduled"),
        (503, "retry_scheduled"),
    ],
)
def test_streaming_status_classification_and_stream_closure(database, monkeypatch, status_code, expected_status):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "DELIVERY_MAX_RESPONSE_BYTES", 512)
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 3)
    event_id = make_event(database)
    claimed = worker.claim_events()

    stream = TrackingStream([b"z" * 512 for _ in range(10)])
    transport = httpx.MockTransport(lambda request: httpx.Response(status_code, stream=stream))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    assert stream.closed is True
    assert stream.bytes_yielded <= 512
    with database() as db:
        event = db.get(Event, event_id)
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert event.status == expected_status
        assert attempt.status == expected_status
        assert attempt.response_status == status_code


def test_streaming_response_closed_when_drain_raises(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "DELIVERY_MAX_RESPONSE_BYTES", 4096)
    event_id = make_event(database)
    claimed = worker.claim_events()

    stream = TrackingStream(
        [b"ok-", b"slow"],
        error_after=(1, httpx.ReadTimeout("slow body")),
    )
    transport = httpx.MockTransport(lambda request: httpx.Response(200, stream=stream))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    assert stream.closed is True
    assert stream.exhausted is False
    with database() as db:
        event = db.get(Event, event_id)
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert event.status == "delivered"
        assert attempt.status == "delivered"
        assert attempt.response_status == 200
        assert attempt.error is None


def test_slow_response_headers_timeout_is_retryable(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 3)
    event_id = make_event(database)
    claimed = worker.claim_events()

    def timeout_handler(request):
        raise httpx.ReadTimeout("timed out waiting for headers", request=request)

    transport = httpx.MockTransport(timeout_handler)
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    with database() as db:
        event = db.get(Event, event_id)
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert event.status == "retry_scheduled"
        assert attempt.status == "retry_scheduled"
        assert attempt.response_status is None
        assert "ReadTimeout" in attempt.error


def test_small_response_is_drained_for_reuse_and_oversized_closes_without_leak(database, monkeypatch):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "DELIVERY_MAX_RESPONSE_BYTES", 256)

    small_stream = TrackingStream([b'{"ok":true}'])
    oversized_stream = TrackingStream([b"a" * 256 for _ in range(5)])
    followup_stream = TrackingStream([b'{"ok":true}'])
    streams = iter([small_stream, oversized_stream, followup_stream])

    transport = httpx.MockTransport(lambda request: httpx.Response(200, stream=next(streams)))
    limits = httpx.Limits(max_connections=1, max_keepalive_connections=1)
    with httpx.Client(transport=transport, limits=limits) as client:
        for _ in range(3):
            make_event(database)
            claimed = worker.claim_events()
            worker.deliver_event(*claimed[0], client=client)

    assert small_stream.closed is True
    assert small_stream.exhausted is True
    assert oversized_stream.closed is True
    assert oversized_stream.exhausted is False
    assert oversized_stream.bytes_yielded == 256
    assert followup_stream.closed is True
    assert followup_stream.exhausted is True


def test_response_body_is_never_logged_or_persisted(database, monkeypatch, caplog):
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "DELIVERY_MAX_RESPONSE_BYTES", 4096)
    secret = "SECRET_RESPONSE_BODY_MARKER_12345"

    with caplog.at_level(logging.DEBUG):
        for status_code in (200, 500, 400):
            event_id = make_event(database)
            claimed = worker.claim_events()
            transport = httpx.MockTransport(
                lambda request, code=status_code: httpx.Response(code, content=secret.encode())
            )
            with httpx.Client(transport=transport) as client:
                worker.deliver_event(*claimed[0], client=client)

            with database() as db:
                event = db.get(Event, event_id)
                attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
                assert secret not in (event.last_error or "")
                assert secret not in (attempt.error or "")

    assert secret not in caplog.text


@pytest.mark.parametrize("status_code", [429, 503])
def test_retry_after_delay_seconds_schedules_at_least_upstream_delay(database, monkeypatch, status_code):
    from email.utils import format_datetime

    fixed_now = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now

    monkeypatch.setattr(worker, "datetime", FixedDateTime)
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 3)
    monkeypatch.setattr(worker, "retry_delay", lambda _attempt: 5.0)
    monkeypatch.setattr(worker, "RETRY_AFTER_MAX_SECONDS", 3600.0)
    monkeypatch.setattr(worker, "_db_now", lambda _db: fixed_now)

    event_id = make_event(database)
    claimed = worker.claim_events(now=fixed_now)
    transport = httpx.MockTransport(
        lambda _request: httpx.Response(status_code, headers={"Retry-After": "120"})
    )
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    expected = fixed_now + timedelta(seconds=120)
    with database() as db:
        event = db.get(Event, event_id)
        attempt = db.scalar(select(DeliveryAttempt).where(DeliveryAttempt.event_id == event_id))
        assert event.status == "retry_scheduled"
        assert worker.aware_utc(event.next_attempt_at) == expected
        assert worker.aware_utc(attempt.next_retry_at) == expected

    # Not due before upstream Retry-After, due at exact timestamp.
    assert worker.claim_events(now=expected - timedelta(seconds=1)) == []
    assert len(worker.claim_events(now=expected)) == 1

    # Verify HTTP-date format parses identically and ignores past/malformed values.
    http_date = format_datetime(fixed_now + timedelta(seconds=90), usegmt=True)
    assert worker.parse_retry_after(http_date, fixed_now) == fixed_now + timedelta(seconds=90)
    assert worker.parse_retry_after("999999999", fixed_now) == fixed_now + timedelta(seconds=3600)
    assert worker.parse_retry_after("-10", fixed_now) is None
    assert worker.parse_retry_after("0", fixed_now) is None
    assert worker.parse_retry_after("not-a-date", fixed_now) is None
    assert worker.parse_retry_after(format_datetime(fixed_now - timedelta(seconds=5), usegmt=True), fixed_now) is None


def test_retry_after_shorter_than_backoff_keeps_backoff_and_ignores_terminal(database, monkeypatch):
    fixed_now = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now

    monkeypatch.setattr(worker, "datetime", FixedDateTime)
    monkeypatch.setattr(worker, "DELIVERY_URL", "https://receiver.example/webhook")
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 2)
    monkeypatch.setattr(worker, "retry_delay", lambda _attempt: 30.0)
    monkeypatch.setattr(worker, "_db_now", lambda _db: fixed_now)

    event_id = make_event(database)
    claimed = worker.claim_events(now=fixed_now)
    transport = httpx.MockTransport(lambda _request: httpx.Response(503, headers={"Retry-After": "5"}))
    with httpx.Client(transport=transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    with database() as db:
        event = db.get(Event, event_id)
        assert worker.aware_utc(event.next_attempt_at) == fixed_now + timedelta(seconds=30)

    # Non-retryable 400 with Retry-After must remain terminal.
    bad_event_id = make_event(database)
    claimed = worker.claim_events(now=fixed_now)
    bad_transport = httpx.MockTransport(lambda _request: httpx.Response(400, headers={"Retry-After": "60"}))
    with httpx.Client(transport=bad_transport) as client:
        worker.deliver_event(*claimed[0], client=client)

    with database() as db:
        bad_event = db.get(Event, bad_event_id)
        assert bad_event.status == "failed"
        assert bad_event.next_attempt_at is None
