from __future__ import annotations

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.orm import Session

from app import service
from app.config import settings
from app.db import get_db
from app.models import AuditEvent, DeadLetter, QueuePolicy, ReplayAttempt
from app.schemas import (
    BulkIngestIn,
    DeadLetterIn,
    DeadLetterOut,
    PolicyIn,
    PolicyOut,
    ReasonIn,
    ReplayOutcomeIn,
)

router = APIRouter()


def require_api_key(x_api_key: str = Header(default="")) -> None:
    if x_api_key != settings.api_key:
        raise HTTPException(status_code=401, detail="invalid or missing x-api-key")


def _get_letter(db: Session, letter_id: int) -> DeadLetter:
    letter = db.get(DeadLetter, letter_id)
    if letter is None:
        raise HTTPException(status_code=404, detail="dead letter not found")
    return letter


@router.get("/health")
def health() -> dict:
    return {"status": "ok"}


@router.post("/policies", status_code=201, dependencies=[Depends(require_api_key)])
def upsert_policy(body: PolicyIn, db: Session = Depends(get_db)) -> PolicyOut:
    policy = db.scalar(
        select(QueuePolicy).where(QueuePolicy.queue_name == body.queue_name)
    )
    if policy is None:
        policy = QueuePolicy(queue_name=body.queue_name)
        db.add(policy)
    policy.max_replay_attempts = body.max_replay_attempts
    policy.base_backoff_seconds = body.base_backoff_seconds
    policy.max_backoff_seconds = body.max_backoff_seconds
    db.commit()
    db.refresh(policy)
    return PolicyOut.from_model(policy)


@router.get("/policies", dependencies=[Depends(require_api_key)])
def list_policies(db: Session = Depends(get_db)) -> list[PolicyOut]:
    policies = db.scalars(select(QueuePolicy).order_by(QueuePolicy.queue_name))
    return [PolicyOut.from_model(p) for p in policies]


@router.post("/dead-letters", status_code=201, dependencies=[Depends(require_api_key)])
def ingest_letter(body: DeadLetterIn, db: Session = Depends(get_db)):
    try:
        letter, created = service.ingest(db, **body.model_dump())
    except service.ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"created": created, "dead_letter": DeadLetterOut.from_model(letter)}


@router.post("/dead-letters/bulk", dependencies=[Depends(require_api_key)])
def bulk_ingest(body: BulkIngestIn, db: Session = Depends(get_db)) -> dict:
    created = duplicates = 0
    conflicts: list[dict] = []
    for item in body.items:
        try:
            _, was_created = service.ingest(db, **item.model_dump())
        except service.ConflictError as exc:
            db.rollback()
            conflicts.append({"message_id": item.message_id, "detail": str(exc)})
            continue
        if was_created:
            created += 1
        else:
            duplicates += 1
    return {"created": created, "duplicates": duplicates, "conflicts": conflicts}


@router.get("/dead-letters", dependencies=[Depends(require_api_key)])
def list_letters(
    queue_name: str | None = None,
    status: str | None = None,
    error_category: str | None = None,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
) -> list[DeadLetterOut]:
    stmt = select(DeadLetter).order_by(DeadLetter.id.desc())
    if queue_name:
        stmt = stmt.where(DeadLetter.queue_name == queue_name)
    if status:
        stmt = stmt.where(DeadLetter.status == status)
    if error_category:
        stmt = stmt.where(DeadLetter.error_category == error_category)
    letters = db.scalars(stmt.limit(limit).offset(offset))
    return [DeadLetterOut.from_model(letter) for letter in letters]


@router.get("/dead-letters/due", dependencies=[Depends(require_api_key)])
def due_letters(
    queue_name: str | None = None, db: Session = Depends(get_db)
) -> list[DeadLetterOut]:
    return [
        DeadLetterOut.from_model(letter)
        for letter in service.due_for_replay(db, queue_name=queue_name)
    ]


@router.get("/dead-letters/{letter_id}", dependencies=[Depends(require_api_key)])
def get_letter(letter_id: int, db: Session = Depends(get_db)) -> DeadLetterOut:
    return DeadLetterOut.from_model(_get_letter(db, letter_id))


@router.post(
    "/dead-letters/{letter_id}/schedule-replay",
    dependencies=[Depends(require_api_key)],
)
def schedule_replay(letter_id: int, db: Session = Depends(get_db)) -> DeadLetterOut:
    try:
        letter = service.schedule_replay(db, _get_letter(db, letter_id))
    except service.InvalidTransition as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return DeadLetterOut.from_model(letter)


@router.post(
    "/dead-letters/{letter_id}/replay-outcome",
    dependencies=[Depends(require_api_key)],
)
def replay_outcome(
    letter_id: int, body: ReplayOutcomeIn, db: Session = Depends(get_db)
) -> DeadLetterOut:
    try:
        letter = service.record_replay_outcome(
            db, _get_letter(db, letter_id), outcome=body.outcome, detail=body.detail
        )
    except service.InvalidTransition as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return DeadLetterOut.from_model(letter)


@router.post(
    "/dead-letters/{letter_id}/release", dependencies=[Depends(require_api_key)]
)
def release(
    letter_id: int, body: ReasonIn, db: Session = Depends(get_db)
) -> DeadLetterOut:
    try:
        letter = service.release(db, _get_letter(db, letter_id), reason=body.reason)
    except service.InvalidTransition as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return DeadLetterOut.from_model(letter)


@router.post(
    "/dead-letters/{letter_id}/discard", dependencies=[Depends(require_api_key)]
)
def discard(
    letter_id: int, body: ReasonIn, db: Session = Depends(get_db)
) -> DeadLetterOut:
    try:
        letter = service.discard(db, _get_letter(db, letter_id), reason=body.reason)
    except service.InvalidTransition as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return DeadLetterOut.from_model(letter)


@router.get(
    "/dead-letters/{letter_id}/history", dependencies=[Depends(require_api_key)]
)
def history(letter_id: int, db: Session = Depends(get_db)) -> dict:
    _get_letter(db, letter_id)
    attempts = db.scalars(
        select(ReplayAttempt)
        .where(ReplayAttempt.dead_letter_id == letter_id)
        .order_by(ReplayAttempt.attempt_no)
    )
    events = db.scalars(
        select(AuditEvent)
        .where(AuditEvent.dead_letter_id == letter_id)
        .order_by(AuditEvent.id)
    )
    return {
        "replay_attempts": [
            {
                "attempt_no": a.attempt_no,
                "outcome": a.outcome,
                "detail": a.detail,
                "created_at": a.created_at,
            }
            for a in attempts
        ],
        "audit_events": [
            {"event_type": e.event_type, "detail": e.detail, "created_at": e.created_at}
            for e in events
        ],
    }


@router.get("/stats", dependencies=[Depends(require_api_key)])
def get_stats(db: Session = Depends(get_db)) -> dict:
    return service.stats(db)
