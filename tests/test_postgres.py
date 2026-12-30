"""What SQLite cannot show: the migration, and two workers or requests at the same time."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from shutil import copyfile
from threading import Barrier, Event as Signal
from uuid import uuid4

import pytest
from fastapi import Response
from sqlalchemy import create_engine, event, func, inspect, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker
from starlette.requests import Request

from app.db.database import Base
from app.db.models import DeliveryAttempt, Event
from app.receiver import main as receiver
from app.worker import main as worker

pytestmark = pytest.mark.postgres

BASELINE = ["0001_durable_delivery.sql", "0002_trace_context.sql"]
QUEUE_MIGRATION = "0003_queue_integrity.sql"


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


def schema_details(connection, table, schema=None):
    inspector = inspect(connection)
    indexes = {
        row["name"]: (row["column_names"], row["unique"], row["dialect_options"].get("postgresql_where"))
        for row in inspector.get_indexes(table, schema=schema)
        if not row.get("duplicates_constraint")
    }
    uniques = {row["name"]: row["column_names"] for row in inspector.get_unique_constraints(table, schema=schema)}
    checks = {row["name"]: row["sqltext"] for row in inspector.get_check_constraints(table, schema=schema)}
    return indexes, uniques, checks


def test_migrated_tables_match_the_models(postgres):
    engine = postgres.kw["bind"]
    # Reflect a model-built PostgreSQL schema alongside the migrated one so
    # predicates and CHECK clauses get the same PostgreSQL normalization.
    reference = f"model_{uuid4().hex}"
    with engine.connect() as conn, conn.begin() as txn:
        conn.execute(text(f"CREATE SCHEMA {reference}"))
        Base.metadata.create_all(conn.execution_options(schema_translate_map={None: reference}))
        for table in Base.metadata.sorted_tables:
            expected = {
                column.name: (column.type.compile(engine.dialect), column.nullable)
                for column in table.columns
            }
            assert columns(engine, table.name) == expected
            assert schema_details(conn, table.name) == schema_details(conn, table.name, reference)
        txn.rollback()


@pytest.mark.parametrize(("model", "changes", "constraint"), [
    (Event, {"status": "unknown"}, "ck_events_status"),
    (Event, {"attempts": -1}, "ck_events_attempts"),
    (DeliveryAttempt, {"status": "unknown"}, "ck_delivery_attempts_status"),
    (DeliveryAttempt, {"attempt_number": 0}, "ck_delivery_attempts_number"),
    (DeliveryAttempt, {"duration_ms": -1}, "ck_delivery_attempts_duration"),
])
def test_migrated_queue_checks_reject_invalid_rows(postgres, model, changes, constraint):
    event_id, = add_events(postgres, 1)
    if model is Event:
        values = {"event_type": "test.event", "payload": {}}
    else:
        values = {"event_id": event_id, "attempt_number": 1}
    with postgres() as db, pytest.raises(IntegrityError) as caught:
        db.add(model(**(values | changes)))
        db.flush()
    assert caught.value.orig.diag.constraint_name == constraint


def test_queue_migration_preserves_existing_history(postgres_url, migrate, tmp_path):
    directory = Path(__file__).resolve().parents[1] / "migrations"
    for version in BASELINE:
        copyfile(directory / version, tmp_path / version)
    assert migrate(migration_dir=tmp_path) == BASELINE
    engine = create_engine(postgres_url)
    try:
        event_id, attempt_id = uuid4(), uuid4()
        with engine.begin() as conn:
            conn.execute(Event.__table__.insert().values(
                id=event_id, event_type="historical", payload={"kept": True}, status="delivered", attempts=1,
            ))
            conn.execute(DeliveryAttempt.__table__.insert().values(
                id=attempt_id, event_id=event_id, attempt_number=1, status="delivered", duration_ms=2,
            ))

        assert migrate() == [QUEUE_MIGRATION]
        with engine.connect() as conn:
            assert conn.execute(select(Event.status, Event.payload).where(Event.id == event_id)).one() == (
                "delivered", {"kept": True},
            )
            assert conn.execute(select(DeliveryAttempt.duration_ms).where(
                DeliveryAttempt.id == attempt_id,
            )).scalar_one() == 2
            indexes = {row["name"] for row in inspect(conn).get_indexes("events")}
            assert {"ix_events_due_queue", "ix_events_expired_lease"} <= indexes
            assert "ix_events_delivery_queue" not in indexes
    finally:
        engine.dispose()


def test_migration_can_run_again(postgres, migrate):
    engine = postgres.kw["bind"]
    before = {table: columns(engine, table) for table in inspect(engine).get_table_names()}
    indexes = {table: inspect(engine).get_indexes(table) for table in before}
    ids = add_events(postgres, 2)

    applied = migrate()

    assert applied == []
    assert {table: columns(engine, table) for table in inspect(engine).get_table_names()} == before
    assert {table: inspect(engine).get_indexes(table) for table in before} == indexes
    with postgres() as db:
        assert set(db.scalars(select(Event.id))) == ids
        versions = db.execute(text("SELECT version FROM schema_migrations ORDER BY version")).scalars().all()
        assert versions == [*BASELINE, QUEUE_MIGRATION]


def test_migration_runs_non_idempotent_file_only_once(postgres, migrate, tmp_path):
    first = tmp_path / "0001_durable_delivery.sql"
    second = tmp_path / "0002_trace_context.sql"
    third = tmp_path / "0003_non_idempotent.sql"
    first.write_text("-- baseline already applied", encoding="utf-8")
    second.write_text("-- baseline already applied", encoding="utf-8")
    third.write_text("CREATE TABLE migration_once_probe (id integer PRIMARY KEY);", encoding="utf-8")

    assert migrate(migration_dir=tmp_path) == ["0003_non_idempotent.sql"]
    assert migrate(migration_dir=tmp_path) == []


def test_migration_adopts_existing_schema_without_reapplying(postgres_url, migrate, tmp_path):
    # Install the baseline, then simulate a pre-tracking database.
    directory = Path(__file__).resolve().parents[1] / "migrations"
    for version in BASELINE:
        copyfile(directory / version, tmp_path / version)
    assert migrate(migration_dir=tmp_path) == BASELINE
    engine = create_engine(postgres_url)
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE schema_migrations"))
        conn.execute(
            text("INSERT INTO events (id, event_type, payload, status) VALUES (:id, 'keep.me', '{\"ok\": true}', 'pending')"),
            {"id": uuid4()},
        )

    assert migrate() == [QUEUE_MIGRATION]
    with engine.connect() as conn:
        versions = conn.execute(text("SELECT version FROM schema_migrations ORDER BY version")).scalars().all()
        assert versions == [*BASELINE, QUEUE_MIGRATION]
        assert conn.execute(text("SELECT count(*) FROM events WHERE event_type = 'keep.me'")).scalar_one() == 1
    engine.dispose()


def test_failed_migration_rolls_back_and_is_not_recorded(postgres, migrate, tmp_path):
    (tmp_path / "0001_durable_delivery.sql").write_text("-- baseline", encoding="utf-8")
    (tmp_path / "0002_trace_context.sql").write_text("-- baseline", encoding="utf-8")
    (tmp_path / "0003_broken.sql").write_text(
        "CREATE TABLE should_roll_back (id integer PRIMARY KEY); SELECT 1 / 0;",
        encoding="utf-8",
    )

    with pytest.raises(Exception):
        migrate(migration_dir=tmp_path)

    engine = postgres.kw["bind"]
    assert "should_roll_back" not in inspect(engine).get_table_names()
    with engine.connect() as conn:
        versions = conn.execute(text("SELECT version FROM schema_migrations ORDER BY version")).scalars().all()
        assert versions == [*BASELINE, QUEUE_MIGRATION]


def test_concurrent_migration_runners_serialize_cleanly(postgres_url, migrate, tmp_path):
    migrate()
    (tmp_path / "0001_durable_delivery.sql").write_text("-- baseline", encoding="utf-8")
    (tmp_path / "0002_trace_context.sql").write_text("-- baseline", encoding="utf-8")
    (tmp_path / "0003_concurrent.sql").write_text(
        "CREATE TABLE concurrent_migration_probe (id integer PRIMARY KEY);",
        encoding="utf-8",
    )
    start = Barrier(3)

    def run(_):
        start.wait(10)
        return migrate(migration_dir=tmp_path)

    with ThreadPoolExecutor(3) as pool:
        results = list(pool.map(run, range(3)))

    assert sorted(len(r) for r in results) == [0, 0, 1]
    assert [r for r in results if r] == [["0003_concurrent.sql"]]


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


def test_claim_events_uses_postgres_clock_not_skewed_python_clock(postgres, monkeypatch):
    monkeypatch.setattr(worker, "PROCESSING_LEASE", 60)
    with postgres() as db:
        db_now = db.scalar(select(func.transaction_timestamp()))
        event = Event(
            event_type="test.clock",
            payload={},
            status="processing",
            attempts=1,
            processing_started_at=db_now,
        )
        db.add(event)
        db.commit()
        event_id = event.id

    class SkewedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return db_now + timedelta(hours=2)

    monkeypatch.setattr(worker, "datetime", SkewedDateTime)
    assert worker.claim_events() == []
    with postgres() as db:
        assert db.get(Event, event_id).status == "processing"
