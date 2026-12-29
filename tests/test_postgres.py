"""What SQLite cannot show: the migration, and two workers or requests at the same time."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier, Event as Signal
from uuid import uuid4

import pytest
from fastapi import Response
from sqlalchemy import create_engine, event, func, inspect, select, text
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

from app.db.database import Base
from app.db.models import DeliveryAttempt, Event
from app.receiver import main as receiver
from app.worker import main as worker

pytestmark = pytest.mark.postgres

# The table from before attempts, leases and idempotency keys existed.
ORIGINAL_EVENTS = """
CREATE TABLE events (
    id uuid PRIMARY KEY,
    event_type varchar(255) NOT NULL,
    payload jsonb NOT NULL,
    status varchar(30) NOT NULL DEFAULT 'pending',
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz
)
"""


def add_events(factory, count, **values):
    with factory() as db:
        events = [Event(event_type="test.event", payload={"n": n}, **values) for n in range(count)]
        db.add_all(events)
        db.commit()
        return {event.id for event in events}


def columns(engine, table):
    """Name, type and nullability of every column, as PostgreSQL has them."""
    return {
        column["name"]: (column["type"].compile(engine.dialect), column["nullable"])
        for column in inspect(engine).get_columns(table)
    }


def test_migrated_tables_match_the_models(postgres):
    engine = postgres.kw["bind"]
    for table in Base.metadata.sorted_tables:
        expected = {
            column.name: (column.type.compile(engine.dialect), column.nullable)
            for column in table.columns
        }
        assert columns(engine, table.name) == expected


def test_migration_can_run_again(postgres, migrate):
    engine = postgres.kw["bind"]
    before = {table: columns(engine, table) for table in inspect(engine).get_table_names()}
    indexes = {table: inspect(engine).get_indexes(table) for table in before}
    ids = add_events(postgres, 2)

    migrate()

    assert {table: columns(engine, table) for table in inspect(engine).get_table_names()} == before
    assert {table: inspect(engine).get_indexes(table) for table in before} == indexes
    with postgres() as db:
        assert set(db.scalars(select(Event.id))) == ids


def test_migration_keeps_events_of_the_original_table(postgres_url, migrate, monkeypatch):
    waiting, stuck = uuid4(), uuid4()
    engine = create_engine(postgres_url)
    with engine.begin() as connection:
        connection.execute(text(ORIGINAL_EVENTS))
        for event_id, status in ((waiting, "pending"), (stuck, "processing")):
            connection.execute(
                text("INSERT INTO events (id, event_type, payload, status) VALUES (:id, 'old', '{\"n\": 1}', :status)"),
                {"id": event_id, "status": status},
            )

    migrate()

    monkeypatch.setattr(worker, "SessionLocal", sessionmaker(bind=engine))
    assert {event_id for event_id, _ in worker.claim_events()} == {waiting, stuck}
    engine.dispose()


def test_a_worker_skips_events_that_another_one_is_claiming(postgres):
    """The first worker stops right before its commit, while the second one claims."""
    ids = add_events(postgres, 3)
    claimed, finished = Signal(), Signal()

    def stop_before_commit(_session):
        if not claimed.is_set():
            claimed.set()
            assert finished.wait(10)

    event.listen(postgres, "before_commit", stop_before_commit)
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(worker.claim_events, batch_size=2)
        assert claimed.wait(10)
        try:
            second = worker.claim_events(batch_size=3)
        finally:
            finished.set()
        first = first.result(10)

    assert (len(first), len(second)) == (2, 1)
    assert {event_id for event_id, _ in first + second} == ids


def test_many_workers_claim_every_event_once(postgres):
    ids = add_events(postgres, 60)
    start = Barrier(6)

    def work(_):
        start.wait(10)
        claims = []
        while batch := worker.claim_events(batch_size=3):
            claims += batch
        return claims

    with ThreadPoolExecutor(6) as pool:
        claims = [claim for batch in pool.map(work, range(6)) for claim in batch]

    assert len(claims) == 60
    assert {event_id for event_id, _ in claims} == ids
    with postgres() as db:
        assert set(db.scalars(select(Event.attempts))) == {1}
        assert db.scalar(select(func.count()).select_from(DeliveryAttempt)) == 60


def test_an_expired_lease_is_taken_over_once(postgres, monkeypatch):
    monkeypatch.setattr(worker, "PROCESSING_LEASE", 5)
    long_ago = datetime.now(timezone.utc) - timedelta(seconds=10)
    (event_id,) = add_events(postgres, 1, status="processing", attempts=1, processing_started_at=long_ago)
    with postgres() as db:
        db.add(DeliveryAttempt(event_id=event_id, attempt_number=1, started_at=long_ago))
        db.commit()
    start = Barrier(4)

    def work(_):
        start.wait(10)
        return worker.claim_events()

    with ThreadPoolExecutor(4) as pool:
        claims = [claim for batch in pool.map(work, range(4)) for claim in batch]

    assert [claimed for claimed, _ in claims] == [event_id]
    with postgres() as db:
        attempts = db.scalars(select(DeliveryAttempt).order_by(DeliveryAttempt.attempt_number)).all()
        assert [(attempt.attempt_number, attempt.status) for attempt in attempts] == [(1, "interrupted"), (2, "processing")]


def test_two_requests_with_one_idempotency_key_store_one_event(postgres):
    """Neither of the two finds an event, because both look before the other one commits."""
    both_looked = Barrier(2)
    event.listen(postgres, "before_commit", lambda _session: both_looked.wait(10))
    body = receiver.EventCreate(event_type="order.created", payload={"id": "ord_1"})

    def post(_):
        response = Response(status_code=202)  # what the route sets, a duplicate changes it
        request = Request({"type": "http", "method": "POST", "path": "/v1/events", "headers": []})
        with postgres() as db:
            stored = receiver.create_event(body, request, response, idempotency_key="order-1", db=db, _=None)
        return stored.id, response.status_code

    with ThreadPoolExecutor(2) as pool:
        (first, first_code), (second, second_code) = pool.map(post, range(2))

    assert first == second
    assert sorted((first_code, second_code)) == [200, 202]
    with postgres() as db:
        assert db.scalar(select(func.count()).select_from(Event)) == 1


def test_concurrent_same_idempotency_key_with_conflicting_payloads_returns_409(postgres):
    from fastapi import HTTPException

    both_looked = Barrier(2)
    event.listen(postgres, "before_commit", lambda _session: both_looked.wait(10))
    bodies = [
        receiver.EventCreate(event_type="order.created", payload={"id": "ord_1"}),
        receiver.EventCreate(event_type="order.created", payload={"id": "ord_2"}),
    ]

    def post(body):
        response = Response(status_code=202)
        request = Request({"type": "http", "method": "POST", "path": "/v1/events", "headers": []})
        with postgres() as db:
            try:
                receiver.create_event(body, request, response, idempotency_key="conflict-race", db=db, _=None)
                return response.status_code
            except HTTPException as exc:
                return exc.status_code

    with ThreadPoolExecutor(2) as pool:
        codes = list(pool.map(post, bodies))

    assert sorted(codes) == [202, 409]
    with postgres() as db:
        assert db.scalar(select(func.count()).select_from(Event)) == 1
