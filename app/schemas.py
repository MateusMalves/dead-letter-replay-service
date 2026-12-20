from __future__ import annotations

import json
from datetime import datetime

from pydantic import BaseModel, Field, field_validator

from app.models import DeadLetter, QueuePolicy


class PolicyIn(BaseModel):
    queue_name: str = Field(min_length=1, max_length=120)
    max_replay_attempts: int = Field(default=3, ge=1, le=20)
    base_backoff_seconds: int = Field(default=60, ge=0, le=86400)
    max_backoff_seconds: int = Field(default=3600, ge=0, le=604800)

    @field_validator("max_backoff_seconds")
    @classmethod
    def max_not_below_base(cls, value: int, info) -> int:
        base = info.data.get("base_backoff_seconds")
        if base is not None and value < base:
            raise ValueError("max_backoff_seconds must be >= base_backoff_seconds")
        return value


class PolicyOut(BaseModel):
    id: int
    queue_name: str
    max_replay_attempts: int
    base_backoff_seconds: int
    max_backoff_seconds: int

    @classmethod
    def from_model(cls, policy: QueuePolicy) -> PolicyOut:
        return cls(
            id=policy.id,
            queue_name=policy.queue_name,
            max_replay_attempts=policy.max_replay_attempts,
            base_backoff_seconds=policy.base_backoff_seconds,
            max_backoff_seconds=policy.max_backoff_seconds,
        )


class DeadLetterIn(BaseModel):
    queue_name: str = Field(min_length=1, max_length=120)
    message_id: str = Field(min_length=1, max_length=200)
    payload: dict
    error_class: str = Field(min_length=1, max_length=200)
    error_message: str = Field(default="", max_length=4000)
    delivery_attempts: int = Field(default=1, ge=1, le=1000)


class BulkIngestIn(BaseModel):
    items: list[DeadLetterIn] = Field(min_length=1, max_length=500)


class ReplayOutcomeIn(BaseModel):
    outcome: str = Field(pattern="^(success|failure)$")
    detail: str = Field(default="", max_length=2000)


class ReasonIn(BaseModel):
    reason: str = Field(min_length=1, max_length=2000)


class DeadLetterOut(BaseModel):
    id: int
    queue_name: str
    message_id: str
    payload: dict
    error_class: str
    error_category: str
    error_message: str
    delivery_attempts: int
    replay_count: int
    status: str
    status_reason: str
    next_replay_at: datetime | None
    created_at: datetime

    @classmethod
    def from_model(cls, letter: DeadLetter) -> DeadLetterOut:
        return cls(
            id=letter.id,
            queue_name=letter.queue_name,
            message_id=letter.message_id,
            payload=json.loads(letter.payload),
            error_class=letter.error_class,
            error_category=letter.error_category,
            error_message=letter.error_message,
            delivery_attempts=letter.delivery_attempts,
            replay_count=letter.replay_count,
            status=letter.status,
            status_reason=letter.status_reason,
            next_replay_at=letter.next_replay_at,
            created_at=letter.created_at,
        )
