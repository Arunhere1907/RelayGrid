from uuid import UUID

import pytest
from fastapi import HTTPException, Response
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from starlette.requests import Request

from app.receiver import main as receiver
from app.db.models import Event


@pytest.mark.parametrize("request_id", ["a", "Z9._:-" + "a" * 58])
def test_health_preserves_valid_request_id(client, request_id):
    response = client.get("/health", headers={"X-Request-ID": request_id})

    assert response.status_code == 200
    assert response.headers.get_list("X-Request-ID") == [request_id]


@pytest.mark.parametrize("request_id", [None, "", "bad id", "a" * 65])
def test_health_generates_missing_or_invalid_request_id(client, request_id):
    headers = {} if request_id is None else {"X-Request-ID": request_id}
    response = client.get("/health", headers=headers)

    assert response.status_code == 200
    generated = response.headers["X-Request-ID"]
    assert generated != request_id
    assert UUID(generated).version == 4


def request(request_id=None):
    headers = [] if request_id is None else [(b"x-request-id", request_id.encode())]
    return Request(
        {
            "type": "http",
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/v1/events",
            "raw_path": b"/v1/events",
            "query_string": b"",
            "headers": headers,
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
        }
    )


def test_event_ingestion_lists_details_and_attempt_history(database):
    with database() as db:
        response = Response()
        event = receiver.create_event(
            receiver.EventCreate(event_type=" payment.succeeded ", payload={"id": "pay_1"}),
            request("request-123"),
            response,
            idempotency_key=None,
            db=db,
            _=None,
        )
        route = next(route for route in receiver.app.routes if route.path == "/v1/events" and "POST" in route.methods)
        assert route.status_code == 202
        assert event.event_type == "payment.succeeded"
        assert event.status == "pending"
        assert UUID(str(event.id))
        assert response.headers["x-request-id"] == "request-123"

        page = receiver.list_events(limit=10, offset=0, status="pending", event_type=None, db=db, _=None)
        assert page.total == 1
        assert page.items[0].id == event.id
        detail = receiver.get_event(event.id, db=db, _=None)
        assert detail.payload == {"id": "pay_1"}
        assert receiver.list_attempts(event.id, db=db, _=None) == []


def test_idempotency_key_returns_existing_event(database):
    body = receiver.EventCreate(event_type="order.created", payload={"id": "ord_1"})
    with database() as db:
        first_response = Response()
        first = receiver.create_event(body, request(), first_response, "order-1", db, None)
        repeated_response = Response()
        repeated = receiver.create_event(body, request(), repeated_response, "order-1", db, None)
        route = next(route for route in receiver.app.routes if route.path == "/v1/events" and "POST" in route.methods)
        assert route.status_code == 202
        assert repeated_response.status_code == 200
        assert repeated.id == first.id
        assert receiver.list_events(limit=50, offset=0, status=None, event_type=None, db=db, _=None).total == 1


def test_database_unique_key_rolls_back_duplicate_transaction(database):
    with database() as db:
        db.add_all(
            [
                Event(event_type="test", payload={}, idempotency_key="same-key"),
                Event(event_type="test", payload={}, idempotency_key="same-key"),
            ]
        )
        with pytest.raises(IntegrityError):
            db.commit()
        db.rollback()
        assert db.scalar(select(func.count()).select_from(Event)) == 0


@pytest.mark.parametrize("query", ["limit=0", "limit=201", "offset=-1", "status=not_a_status", f"event_type={'a' * 256}"])
def test_list_events_validates_query_parameters(client, query):
    response = client.get(f"/v1/events?{query}", headers={"X-Request-ID": "bad-query"})
    assert response.status_code == 422
    assert response.headers["X-Request-ID"] == "bad-query"


@pytest.mark.parametrize("raw_number", ["NaN", "Infinity", "-Infinity"])
def test_event_rejects_non_rfc8259_json_numbers(client, raw_number):
    body = f'{{"event_type":"metric.recorded","payload":{{"x":{raw_number}}}}}'
    response = client.post(
        "/v1/events",
        headers={"Content-Type": "application/json", "X-Request-ID": "bad-json"},
        content=body,
    )
    assert response.status_code == 422
    assert response.headers["X-Request-ID"] == "bad-json"
    assert client.get("/v1/events").json()["total"] == 0


def test_replay_handles_database_failure_with_500_and_request_id(client, monkeypatch, caplog):
    from sqlalchemy.exc import SQLAlchemyError

    created = client.post("/v1/events", json={"event_type": "order.created", "payload": {"secret": "s3cr3t"}})
    assert created.status_code == 202
    event_id = created.json()["id"]

    def fail_save(*_args, **_kwargs):
        raise SQLAlchemyError("db write failed")

    monkeypatch.setattr(receiver, "save_event", fail_save)
    response = client.post(f"/v1/events/{event_id}/replay", headers={"X-Request-ID": "replay-err"})
    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "replay-err"
    assert "s3cr3t" not in response.text
    assert "s3cr3t" not in caplog.text
    assert "event_persist_failed" in caplog.text


def test_event_rejects_extra_fields_and_returns_request_id(client):
    response = client.post(
        "/v1/events",
        headers={"X-Request-ID": "unexpected-field"},
        json={"event_type": "ok", "payload": {}, "other": 1},
    )

    assert response.status_code == 422
    assert response.headers["X-Request-ID"] == "unexpected-field"
    assert response.json()["detail"][0]["loc"] == ["body", "other"]


@pytest.mark.parametrize(("value", "status"), [("é", 202), ("éa", 413)])
def test_event_payload_limit_counts_compact_utf8_bytes(client, monkeypatch, value, status):
    # The compact payload {"x":"é"} occupies exactly ten UTF-8 bytes.
    monkeypatch.setattr(receiver, "MAX_EVENT_PAYLOAD_BYTES", 10)
    response = client.post(
        "/v1/events",
        headers={"X-Request-ID": "payload-limit"},
        json={"event_type": "ok", "payload": {"x": value}},
    )

    assert response.status_code == status
    assert response.headers.get_list("X-Request-ID") == ["payload-limit"]
    if status == 202:
        assert response.json()["request_id"] == "payload-limit"


def test_replay_creates_a_new_event(database):
    with database() as db:
        original = receiver.create_event(
            receiver.EventCreate(event_type="user.created", payload={"id": 4}),
            request(),
            Response(),
            idempotency_key=None,
            db=db,
            _=None,
        )
        replay = receiver.replay_event(original.id, request(), Response(), db, None)
        assert replay.id != original.id
        assert replay.event_type == original.event_type
        page = receiver.list_events(limit=50, offset=0, status=None, event_type=None, db=db, _=None)
        assert page.total == 2


def test_configured_api_key_is_required(monkeypatch):
    monkeypatch.setenv("RELAYGRID_API_KEY", "test-key")
    with pytest.raises(HTTPException) as missing:
        import asyncio

        asyncio.run(receiver.require_api_key(None))
    assert missing.value.status_code == 401
    asyncio.run(receiver.require_api_key("test-key"))
