import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.config import settings
from app.db import Base, get_db
from app.main import app

HEADERS = {"x-api-key": settings.api_key}


@pytest.fixture()
def client():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    testing_session = sessionmaker(bind=engine, expire_on_commit=False)

    def override_db():
        db = testing_session()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = override_db
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


def ingest(
    client, message_id="msg-1", queue="events", error_class="TimeoutError", **extra
):
    body = {
        "queue_name": queue,
        "message_id": message_id,
        "payload": {"event": "user.created", "user_id": 42},
        "error_class": error_class,
        "error_message": extra.pop("error_message", "upstream timeout"),
        "delivery_attempts": 3,
    }
    body.update(extra)
    return client.post("/dead-letters", headers=HEADERS, json=body)


@pytest.fixture()
def letter(client):
    response = ingest(client)
    assert response.status_code == 201, response.text
    return response.json()["dead_letter"]
