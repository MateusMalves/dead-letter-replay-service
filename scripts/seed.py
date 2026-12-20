"""Seed demo data (idempotent): one transient, one poison, one unknown letter."""

from app import service
from app.db import Base, SessionLocal, engine
from app.models import AuditEvent, DeadLetter, QueuePolicy, ReplayAttempt  # noqa: F401

SAMPLES = [
    {
        "queue_name": "events",
        "message_id": "demo-transient-1",
        "payload": {"event": "user.created", "user_id": 42},
        "error_class": "TimeoutError",
        "error_message": "upstream timeout after 5s",
        "delivery_attempts": 3,
    },
    {
        "queue_name": "events",
        "message_id": "demo-poison-1",
        "payload": {"event": "user.created", "userId": "oops"},
        "error_class": "ValidationError",
        "error_message": "schema mismatch: expected user_id",
        "delivery_attempts": 5,
    },
    {
        "queue_name": "audit-events",
        "message_id": "demo-unknown-1",
        "payload": {"event": "config.changed", "key": "feature.x"},
        "error_class": "MysteryError",
        "error_message": "unexpected branch",
        "delivery_attempts": 1,
    },
]


def main() -> None:
    Base.metadata.create_all(engine)
    db = SessionLocal()
    try:
        for sample in SAMPLES:
            letter, created = service.ingest(db, **sample)
            print(
                f"{letter.queue_name}/{letter.message_id}: "
                f"{'created' if created else 'already exists'} status={letter.status}"
            )
    finally:
        db.close()


if __name__ == "__main__":
    main()
