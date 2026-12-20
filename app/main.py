from fastapi import FastAPI

from app.api import router

app = FastAPI(
    title="Dead Letter Replay Service",
    description=(
        "Ingest failed queue messages, classify poison vs transient errors, "
        "quarantine what will never succeed, and replay the rest with "
        "exponential backoff and a full audit trail."
    ),
    version="0.1.0",
)
app.include_router(router)
