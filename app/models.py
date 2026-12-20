from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import DateTime, ForeignKey, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db import Base


def utcnow() -> datetime:
    return datetime.now(UTC)


class QueuePolicy(Base):
    __tablename__ = "queue_policies"

    id: Mapped[int] = mapped_column(primary_key=True)
    queue_name: Mapped[str] = mapped_column(String(120), unique=True, index=True)
    max_replay_attempts: Mapped[int] = mapped_column(Integer, default=3)
    base_backoff_seconds: Mapped[int] = mapped_column(Integer, default=60)
    max_backoff_seconds: Mapped[int] = mapped_column(Integer, default=3600)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )


class DeadLetter(Base):
    __tablename__ = "dead_letters"
    __table_args__ = (
        UniqueConstraint(
            "queue_name", "message_id", name="uq_dead_letter_queue_message"
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    queue_name: Mapped[str] = mapped_column(String(120), index=True)
    message_id: Mapped[str] = mapped_column(String(200), index=True)
    payload: Mapped[str] = mapped_column(Text)  # canonical JSON text
    fingerprint: Mapped[str] = mapped_column(String(64))
    error_class: Mapped[str] = mapped_column(String(200), index=True)
    error_category: Mapped[str] = mapped_column(
        String(30), index=True
    )  # poison|transient|unknown
    error_message: Mapped[str] = mapped_column(Text, default="")
    delivery_attempts: Mapped[int] = mapped_column(Integer, default=1)
    replay_count: Mapped[int] = mapped_column(Integer, default=0)
    # pending | quarantined | replay_scheduled | replayed | discarded
    status: Mapped[str] = mapped_column(String(30), default="pending", index=True)
    status_reason: Mapped[str] = mapped_column(Text, default="")
    first_failed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )
    next_replay_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )

    attempts: Mapped[list[ReplayAttempt]] = relationship(
        back_populates="dead_letter", cascade="all, delete-orphan"
    )
    events: Mapped[list[AuditEvent]] = relationship(
        back_populates="dead_letter", cascade="all, delete-orphan"
    )


class ReplayAttempt(Base):
    __tablename__ = "replay_attempts"

    id: Mapped[int] = mapped_column(primary_key=True)
    dead_letter_id: Mapped[int] = mapped_column(
        ForeignKey("dead_letters.id"), index=True
    )
    attempt_no: Mapped[int] = mapped_column(Integer)
    outcome: Mapped[str] = mapped_column(String(20))  # success | failure
    detail: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )

    dead_letter: Mapped[DeadLetter] = relationship(back_populates="attempts")


class AuditEvent(Base):
    __tablename__ = "audit_events"

    id: Mapped[int] = mapped_column(primary_key=True)
    dead_letter_id: Mapped[int] = mapped_column(
        ForeignKey("dead_letters.id"), index=True
    )
    event_type: Mapped[str] = mapped_column(String(50))
    detail: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )

    dead_letter: Mapped[DeadLetter] = relationship(back_populates="events")
