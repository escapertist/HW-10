"""HTTP API of service A.

``202 Accepted`` is returned only after the task really reached the queue: if
publishing fails the caller gets ``503`` and no job identifier, so the status
code never promises more than the broker confirmed.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any

from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field, field_validator

from src.api.store import STATUS_ACCEPTED, JobStore
from src.common.config import results_queue, tasks_queue
from src.common.messages import JobCompleted, MessageError, TaskMessage
from src.common.transport import Transport, create_transport

logger = logging.getLogger(__name__)

JOB_NOT_FOUND = "job not found"
QUEUE_UNAVAILABLE = "task queue is unavailable"


class JobRequest(BaseModel):
    """Incoming job: the topic is free-form text."""

    topic: str = Field(min_length=1)

    @field_validator("topic")
    @classmethod
    def topic_must_not_be_blank(cls, value: str) -> str:
        """Reject whitespace-only topics without altering the accepted value."""
        if not value.strip():
            raise ValueError("topic must not be blank")
        return value


class JobAcceptedResponse(BaseModel):
    """Body of ``POST /jobs``: the job is queued, not done."""

    id: str
    status: str


class JobStatusResponse(BaseModel):
    """Body of ``GET /jobs/{id}``."""

    id: str
    topic: str
    status: str
    result: dict[str, Any] | None = None
    completedAt: str | None = None


def create_app(transport: Transport | None = None, store: JobStore | None = None) -> FastAPI:
    """Build the API application around a transport and a job store."""
    app = FastAPI(title="Job intake API", version="0.1.0")
    app.state.transport = transport if transport is not None else create_transport()
    app.state.store = store if store is not None else JobStore()

    @app.post(
        "/jobs",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=JobAcceptedResponse,
    )
    async def accept_job(request: JobRequest) -> JobAcceptedResponse:
        job_id = str(uuid.uuid4())
        message = TaskMessage(id=job_id, topic=request.topic)
        app.state.store.create(job_id, request.topic)
        try:
            await asyncio.to_thread(
                app.state.transport.publish,
                tasks_queue(),
                message.to_json(),
            )
        except Exception as exc:
            app.state.store.delete(job_id)
            logger.exception("publishing job %s failed", job_id)
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=QUEUE_UNAVAILABLE,
            ) from exc
        logger.info("accepted job %s", job_id)
        return JobAcceptedResponse(id=job_id, status=STATUS_ACCEPTED)

    @app.get("/jobs/{job_id}", response_model=JobStatusResponse)
    async def get_job(job_id: str) -> JobStatusResponse:
        record = app.state.store.get(job_id)
        if record is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=JOB_NOT_FOUND)
        return JobStatusResponse(
            id=record.id,
            topic=record.topic,
            status=record.status,
            result=record.result,
            completedAt=record.completed_at,
        )

    return app


def start_results_consumer(transport: Transport, store: JobStore) -> None:
    """Consume completion events and reflect them in the job store."""

    def handle(payload: bytes) -> None:
        try:
            event = JobCompleted.from_json(payload)
        except MessageError as exc:
            logger.error("dropping malformed result message: %s", exc)
            return
        if store.mark_done(event.job_id, event.result, event.completed_at):
            logger.info("job %s is DONE", event.job_id)
        else:
            logger.warning(
                "ignoring result for job %s: unknown or already DONE",
                event.job_id,
            )

    transport.consume(results_queue(), handle)
