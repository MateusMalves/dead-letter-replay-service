from tests.conftest import HEADERS, ingest


def test_health_is_public(client):
    assert client.get("/health").json() == {"status": "ok"}


def test_requires_api_key(client):
    assert client.get("/dead-letters").status_code == 401
    assert client.get("/stats", headers={"x-api-key": "wrong"}).status_code == 401


def test_transient_error_lands_pending(client, letter):
    assert letter["status"] == "pending"
    assert letter["error_category"] == "transient"
    assert letter["payload"] == {"event": "user.created", "user_id": 42}


def test_poison_error_is_quarantined_at_ingest(client):
    response = ingest(
        client,
        message_id="poison-1",
        error_class="ValidationError",
        error_message="schema mismatch: missing field",
    )
    body = response.json()["dead_letter"]
    assert body["status"] == "quarantined"
    assert body["error_category"] == "poison"
    assert "poison" in body["status_reason"]


def test_unknown_error_lands_pending(client):
    response = ingest(
        client,
        message_id="u-1",
        error_class="WeirdError",
        error_message="something odd",
    )
    body = response.json()["dead_letter"]
    assert body["error_category"] == "unknown"
    assert body["status"] == "pending"


def test_ingest_is_idempotent(client, letter):
    again = ingest(client)
    assert again.status_code == 201
    assert again.json()["created"] is False
    assert again.json()["dead_letter"]["id"] == letter["id"]
    assert len(client.get("/dead-letters", headers=HEADERS).json()) == 1


def test_ingest_conflict_on_different_payload(client, letter):
    conflict = ingest(client, payload={"event": "different"})
    assert conflict.status_code == 409


def test_bulk_ingest_reports_created_duplicates_conflicts(client, letter):
    items = [
        {
            "queue_name": "events",
            "message_id": "msg-1",
            "payload": {"event": "user.created", "user_id": 42},
            "error_class": "TimeoutError",
            "error_message": "upstream timeout",
        },
        {
            "queue_name": "events",
            "message_id": "msg-1",
            "payload": {"event": "other"},
            "error_class": "TimeoutError",
        },
        {
            "queue_name": "events",
            "message_id": "msg-2",
            "payload": {"event": "user.deleted"},
            "error_class": "ConnectionError",
            "error_message": "connection refused",
        },
    ]
    response = client.post("/dead-letters/bulk", headers=HEADERS, json={"items": items})
    body = response.json()
    assert body["created"] == 1
    assert body["duplicates"] == 1
    assert len(body["conflicts"]) == 1


def test_schedule_replay_sets_backoff(client, letter):
    client.post(
        "/policies",
        headers=HEADERS,
        json={
            "queue_name": "events",
            "max_replay_attempts": 3,
            "base_backoff_seconds": 30,
            "max_backoff_seconds": 100,
        },
    )
    response = client.post(
        f"/dead-letters/{letter['id']}/schedule-replay", headers=HEADERS
    )
    body = response.json()
    assert body["status"] == "replay_scheduled"
    assert body["next_replay_at"] is not None


def test_schedule_replay_rejected_from_quarantine(client):
    poison = ingest(
        client,
        message_id="p-2",
        error_class="DecodeError",
        error_message="cannot decode",
    ).json()["dead_letter"]
    response = client.post(
        f"/dead-letters/{poison['id']}/schedule-replay", headers=HEADERS
    )
    assert response.status_code == 409


def test_replay_success(client, letter):
    client.post(f"/dead-letters/{letter['id']}/schedule-replay", headers=HEADERS)
    response = client.post(
        f"/dead-letters/{letter['id']}/replay-outcome",
        headers=HEADERS,
        json={"outcome": "success", "detail": "republished"},
    )
    body = response.json()
    assert body["status"] == "replayed"
    assert body["replay_count"] == 1
    assert body["next_replay_at"] is None


def test_replay_failure_returns_to_pending_then_quarantines(client, letter):
    client.post(
        "/policies",
        headers=HEADERS,
        json={
            "queue_name": "events",
            "max_replay_attempts": 2,
            "base_backoff_seconds": 0,
            "max_backoff_seconds": 0,
        },
    )
    for expected in ("pending", "quarantined"):
        client.post(f"/dead-letters/{letter['id']}/schedule-replay", headers=HEADERS)
        body = client.post(
            f"/dead-letters/{letter['id']}/replay-outcome",
            headers=HEADERS,
            json={"outcome": "failure", "detail": "still down"},
        ).json()
        assert body["status"] == expected
    assert "budget exhausted" in body["status_reason"]


def test_outcome_requires_scheduled_status(client, letter):
    response = client.post(
        f"/dead-letters/{letter['id']}/replay-outcome",
        headers=HEADERS,
        json={"outcome": "success"},
    )
    assert response.status_code == 409


def test_release_resets_replay_budget(client):
    poison = ingest(
        client,
        message_id="p-3",
        error_class="ValidationError",
        error_message="bad schema",
    ).json()["dead_letter"]
    response = client.post(
        f"/dead-letters/{poison['id']}/release",
        headers=HEADERS,
        json={"reason": "consumer fixed to accept v2 schema"},
    )
    body = response.json()
    assert body["status"] == "pending"
    assert body["replay_count"] == 0


def test_release_rejected_when_not_quarantined(client, letter):
    response = client.post(
        f"/dead-letters/{letter['id']}/release", headers=HEADERS, json={"reason": "x"}
    )
    assert response.status_code == 409


def test_discard_requires_reason_and_is_terminal(client, letter):
    assert (
        client.post(
            f"/dead-letters/{letter['id']}/discard",
            headers=HEADERS,
            json={"reason": ""},
        ).status_code
        == 422
    )
    body = client.post(
        f"/dead-letters/{letter['id']}/discard",
        headers=HEADERS,
        json={"reason": "obsolete event type"},
    ).json()
    assert body["status"] == "discarded"
    again = client.post(
        f"/dead-letters/{letter['id']}/discard",
        headers=HEADERS,
        json={"reason": "again"},
    )
    assert again.status_code == 409


def test_due_lists_only_elapsed_schedules(client, letter):
    client.post(
        "/policies",
        headers=HEADERS,
        json={
            "queue_name": "events",
            "max_replay_attempts": 3,
            "base_backoff_seconds": 0,
            "max_backoff_seconds": 0,
        },
    )
    client.post(f"/dead-letters/{letter['id']}/schedule-replay", headers=HEADERS)
    due = client.get("/dead-letters/due", headers=HEADERS).json()
    assert [d["id"] for d in due] == [letter["id"]]
    assert (
        client.get("/dead-letters/due?queue_name=other", headers=HEADERS).json() == []
    )


def test_list_filters(client, letter):
    ingest(
        client, message_id="p-4", error_class="ParseError", error_message="parse failed"
    )
    quarantined = client.get("/dead-letters?status=quarantined", headers=HEADERS).json()
    assert len(quarantined) == 1
    poison = client.get("/dead-letters?error_category=poison", headers=HEADERS).json()
    assert len(poison) == 1
    assert client.get("/dead-letters?queue_name=nope", headers=HEADERS).json() == []


def test_history_records_attempts_and_audit(client, letter):
    client.post(f"/dead-letters/{letter['id']}/schedule-replay", headers=HEADERS)
    client.post(
        f"/dead-letters/{letter['id']}/replay-outcome",
        headers=HEADERS,
        json={"outcome": "failure", "detail": "still down"},
    )
    history = client.get(
        f"/dead-letters/{letter['id']}/history", headers=HEADERS
    ).json()
    assert history["replay_attempts"][0]["outcome"] == "failure"
    event_types = [e["event_type"] for e in history["audit_events"]]
    assert event_types == ["ingested", "replay_scheduled", "replay_failed"]


def test_stats(client, letter):
    ingest(
        client,
        message_id="p-5",
        queue="audit-events",
        error_class="ValidationError",
        error_message="bad",
    )
    stats = client.get("/stats", headers=HEADERS).json()
    assert stats["total"] == 2
    assert stats["by_status"] == {"pending": 1, "quarantined": 1}
    assert stats["by_error_category"]["poison"] == 1
    queues = {q["queue_name"]: q for q in stats["by_queue"]}
    assert queues["audit-events"]["quarantined"] == 1


def test_policy_validation(client):
    bad = client.post(
        "/policies",
        headers=HEADERS,
        json={
            "queue_name": "events",
            "base_backoff_seconds": 100,
            "max_backoff_seconds": 10,
        },
    )
    assert bad.status_code == 422


def test_missing_letter_404(client):
    assert client.get("/dead-letters/9999", headers=HEADERS).status_code == 404


def test_backoff_is_exponential_and_capped():
    from app.models import QueuePolicy
    from app.service import backoff_seconds

    policy = QueuePolicy(
        queue_name="q", base_backoff_seconds=30, max_backoff_seconds=100
    )
    assert [backoff_seconds(policy, n) for n in range(5)] == [30, 60, 100, 100, 100]


def test_classification_markers():
    from app.service import classify_error

    assert classify_error("SchemaRegistryError") == "poison"
    assert classify_error("HTTPError", "503 unavailable") == "transient"
    assert classify_error("MysteryError") == "unknown"
