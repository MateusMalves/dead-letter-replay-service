"""Core dead-letter logic: classification, backoff, state transitions.

State machine for a dead letter:
    pending --schedule--> replay_scheduled --success--> replayed
    pending --schedule--> replay_scheduled --failure--> pending (backoff)
    pending --failure at max attempts--> quarantined
    (poison errors are quarantined at ingest; they never auto-replay)
    pending|quarantined --discard--> discarded
    quarantined --release--> pending   (operator fixed the root cause)
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta

from sqlalchemy import case, func, select
from sqlalchemy.orm import Session

from app.models import AuditEvent, DeadLetter, QueuePolicy, ReplayAttempt

POISON_MARKERS = (
    "validation",
    "schema",
    "deserial",
    "decode",
    "parse",
    "typeerror",
    "valueerror",
    "keyerror",
)
TRANSIENT_MARKERS = (
    "timeout",
    "connection",
    "temporarily",
    "unavailable",
    "throttl",
    "rate limit",
    "503",
    "502",
    "deadlock",
)


class ConflictError(Exception):
    pass


class InvalidTransition(Exception):
    pass


def classify_error(error_class: str, error_message: str = "") -> str:
    haystack = f"{error_class} {error_message}".lower()
    if any(marker in haystack for marker in POISON_MARKERS):
        return "poison"
    if any(marker in haystack for marker in TRANSIENT_MARKERS):
        return "transient"
    return "unknown"


def canonical_payload(payload: dict) -> str:
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def fingerprint(
    queue_name: str, message_id: str, payload: dict, error_class: str
) -> str:
    raw = f"{queue_name}\n{message_id}\n{canonical_payload(payload)}\n{error_class}"
    return hashlib.sha256(raw.encode()).hexdigest()


def backoff_seconds(policy: QueuePolicy, replay_count: int) -> int:
    """Exponential backoff: base * 2**replay_count, capped. replay_count is
    the number of replays already attempted (0 before the first replay)."""
    return min(
        policy.base_backoff_seconds * (2**replay_count), policy.max_backoff_seconds
    )


def get_or_create_policy(db: Session, queue_name: str) -> QueuePolicy:
    policy = db.scalar(select(QueuePolicy).where(QueuePolicy.queue_name == queue_name))
    if policy is None:
        policy = QueuePolicy(queue_name=queue_name)
        db.add(policy)
        db.flush()
    return policy


def _audit(db: Session, letter: DeadLetter, event_type: str, detail: str = "") -> None:
    db.add(AuditEvent(dead_letter_id=letter.id, event_type=event_type, detail=detail))


def ingest(
    db: Session,
    *,
    queue_name: str,
    message_id: str,
    payload: dict,
    error_class: str,
    error_message: str = "",
    delivery_attempts: int = 1,
) -> tuple[DeadLetter, bool]:
    """Idempotent ingest keyed by (queue_name, message_id).

    Returns (letter, created). Re-ingesting the same message with the same
    fingerprint returns the existing row; a different payload/error for the
    same message_id is a conflict, because silently overwriting a dead
    letter would destroy the evidence an operator needs.
    """
    fp = fingerprint(queue_name, message_id, payload, error_class)
    existing = db.scalar(
        select(DeadLetter).where(
            DeadLetter.queue_name == queue_name, DeadLetter.message_id == message_id
        )
    )
    if existing is not None:
        if existing.fingerprint != fp:
            raise ConflictError(
                f"message {message_id!r} already exists in queue {queue_name!r} "
                "with a different payload/error"
            )
        return existing, False

    get_or_create_policy(db, queue_name)
    category = classify_error(error_class, error_message)
    letter = DeadLetter(
        queue_name=queue_name,
        message_id=message_id,
        payload=canonical_payload(payload),
        fingerprint=fp,
        error_class=error_class,
        error_category=category,
        error_message=error_message,
        delivery_attempts=delivery_attempts,
        status="quarantined" if category == "poison" else "pending",
        status_reason=(
            "poison error: payload will fail again until fixed"
            if category == "poison"
            else ""
        ),
    )
    db.add(letter)
    db.flush()
    _audit(db, letter, "ingested", f"category={category}")
    if category == "poison":
        _audit(db, letter, "quarantined", letter.status_reason)
    db.commit()
    db.refresh(letter)
    return letter, True


def schedule_replay(
    db: Session, letter: DeadLetter, *, now: datetime | None = None
) -> DeadLetter:
    if letter.status != "pending":
        raise InvalidTransition(
            f"cannot schedule replay from status {letter.status!r}; "
            "release it from quarantine first"
            if letter.status == "quarantined"
            else f"cannot schedule replay from status {letter.status!r}"
        )
    policy = get_or_create_policy(db, letter.queue_name)
    if letter.replay_count >= policy.max_replay_attempts:
        letter.status = "quarantined"
        letter.status_reason = (
            f"replay budget exhausted ({policy.max_replay_attempts} attempts)"
        )
        _audit(db, letter, "quarantined", letter.status_reason)
        db.commit()
        raise InvalidTransition(letter.status_reason)
    now = now or datetime.now(UTC)
    delay = backoff_seconds(policy, letter.replay_count)
    letter.status = "replay_scheduled"
    letter.next_replay_at = now + timedelta(seconds=delay)
    _audit(db, letter, "replay_scheduled", f"delay_seconds={delay}")
    db.commit()
    db.refresh(letter)
    return letter


def record_replay_outcome(
    db: Session, letter: DeadLetter, *, outcome: str, detail: str = ""
) -> DeadLetter:
    if letter.status != "replay_scheduled":
        raise InvalidTransition(
            f"replay outcome requires status 'replay_scheduled', got {letter.status!r}"
        )
    letter.replay_count += 1
    db.add(
        ReplayAttempt(
            dead_letter_id=letter.id,
            attempt_no=letter.replay_count,
            outcome=outcome,
            detail=detail,
        )
    )
    policy = get_or_create_policy(db, letter.queue_name)
    if outcome == "success":
        letter.status = "replayed"
        letter.next_replay_at = None
        letter.status_reason = ""
        _audit(db, letter, "replayed", detail)
    elif letter.replay_count >= policy.max_replay_attempts:
        letter.status = "quarantined"
        letter.next_replay_at = None
        letter.status_reason = (
            f"replay budget exhausted ({policy.max_replay_attempts} attempts)"
        )
        _audit(db, letter, "quarantined", letter.status_reason)
    else:
        letter.status = "pending"
        letter.next_replay_at = None
        _audit(db, letter, "replay_failed", detail)
    db.commit()
    db.refresh(letter)
    return letter


def release(db: Session, letter: DeadLetter, *, reason: str) -> DeadLetter:
    """Operator fixed the root cause: quarantined -> pending, budget reset."""
    if letter.status != "quarantined":
        raise InvalidTransition(
            f"only quarantined letters can be released, got {letter.status!r}"
        )
    letter.status = "pending"
    letter.replay_count = 0
    letter.status_reason = ""
    _audit(db, letter, "released", reason)
    db.commit()
    db.refresh(letter)
    return letter


def discard(db: Session, letter: DeadLetter, *, reason: str) -> DeadLetter:
    if letter.status in ("replayed", "discarded"):
        raise InvalidTransition(f"letter already {letter.status}")
    letter.status = "discarded"
    letter.next_replay_at = None
    letter.status_reason = reason
    _audit(db, letter, "discarded", reason)
    db.commit()
    db.refresh(letter)
    return letter


def due_for_replay(
    db: Session,
    *,
    queue_name: str | None = None,
    now: datetime | None = None,
    limit: int = 100,
) -> list[DeadLetter]:
    now = now or datetime.now(UTC)
    stmt = (
        select(DeadLetter)
        .where(
            DeadLetter.status == "replay_scheduled", DeadLetter.next_replay_at <= now
        )
        .order_by(DeadLetter.next_replay_at)
        .limit(limit)
    )
    if queue_name:
        stmt = stmt.where(DeadLetter.queue_name == queue_name)
    return list(db.scalars(stmt))


def stats(db: Session) -> dict:
    by_status = dict(
        db.execute(
            select(DeadLetter.status, func.count()).group_by(DeadLetter.status)
        ).all()
    )
    by_category = dict(
        db.execute(
            select(DeadLetter.error_category, func.count()).group_by(
                DeadLetter.error_category
            )
        ).all()
    )
    by_queue = [
        {"queue_name": q, "total": total, "quarantined": quarantined or 0}
        for q, total, quarantined in db.execute(
            select(
                DeadLetter.queue_name,
                func.count(),
                func.sum(case((DeadLetter.status == "quarantined", 1), else_=0)),
            ).group_by(DeadLetter.queue_name)
        ).all()
    ]
    return {
        "total": sum(by_status.values()),
        "by_status": by_status,
        "by_error_category": by_category,
        "by_queue": by_queue,
    }
