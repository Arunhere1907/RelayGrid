import uuid
from datetime import datetime, timezone

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, JSON, String, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import mapped_column
from sqlalchemy.types import Uuid

from app.db.database import Base


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Event(Base):
    __tablename__ = "events"

    __table_args__ = (
        CheckConstraint("status IN ('pending', 'processing', 'retry_scheduled', 'delivered', 'failed')",
                        name="ck_events_status"),
        CheckConstraint("attempts >= 0", name="ck_events_attempts"),
    )

    id = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    event_type = mapped_column(String(255), nullable=False, index=True)
    payload = mapped_column(JSON().with_variant(JSONB, "postgresql"), nullable=False)
    status = mapped_column(String(30), nullable=False, default="pending", index=True)
    attempts = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at = mapped_column(DateTime(timezone=True), nullable=True)
    last_error = mapped_column(Text, nullable=True)
    created_at = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    delivered_at = mapped_column(DateTime(timezone=True), nullable=True)
    idempotency_key = mapped_column(String(255), nullable=True)
    request_id = mapped_column(String(64), nullable=True, index=True)
    processing_started_at = mapped_column(DateTime(timezone=True), nullable=True)
    traceparent = mapped_column(String(55), nullable=True)


class DeliveryAttempt(Base):
    __tablename__ = "delivery_attempts"
    __table_args__ = (
        UniqueConstraint("event_id", "attempt_number", name="uq_delivery_attempt_event_number"),
        CheckConstraint("status IN ('processing', 'delivered', 'retry_scheduled', 'failed', 'interrupted')",
                        name="ck_delivery_attempts_status"),
        CheckConstraint("attempt_number >= 1", name="ck_delivery_attempts_number"),
        CheckConstraint("duration_ms IS NULL OR duration_ms >= 0", name="ck_delivery_attempts_duration"),
    )

    id = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    event_id = mapped_column(Uuid(as_uuid=True), ForeignKey("events.id", ondelete="CASCADE"), nullable=False, index=True)
    attempt_number = mapped_column(Integer, nullable=False)
    status = mapped_column(String(30), nullable=False, default="processing")
    started_at = mapped_column(DateTime(timezone=True), nullable=False, default=utcnow)
    completed_at = mapped_column(DateTime(timezone=True), nullable=True)
    response_status = mapped_column(Integer, nullable=True)
    error = mapped_column(Text, nullable=True)
    duration_ms = mapped_column(Integer, nullable=True)
    next_retry_at = mapped_column(DateTime(timezone=True), nullable=True)

def queue_index(name, *columns, predicate, unique=False):
    where = text(predicate)
    Index(name, *columns, unique=unique, postgresql_where=where, sqlite_where=where)


queue_index("ix_events_idempotency_key", Event.idempotency_key,
            predicate="idempotency_key IS NOT NULL", unique=True)
queue_index("ix_events_due_queue", Event.next_attempt_at, Event.created_at, Event.id,
            predicate="status IN ('pending', 'retry_scheduled')")
queue_index("ix_events_expired_lease", Event.processing_started_at, Event.created_at, Event.id,
            predicate="status = 'processing'")
