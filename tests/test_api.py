"""HTTP contract of service A: 202 only after publishing, 503 when it fails."""

from __future__ import annotations

import pytest
from fastapi import FastAPI

from src.api.app import create_app, start_results_consumer
from src.api.store import JobStore
from src.common.config import results_queue, tasks_queue
from src.common.messages import JobCompleted, TaskMessage, utc_now_iso
from tests.client import call_api
from tests.fakes import RecordingTransport


@pytest.fixture
def recording() -> RecordingTransport:
    return RecordingTransport()


@pytest.fixture
def app(recording: RecordingTransport) -> FastAPI:
    return create_app(transport=recording)


def test_post_returns_202_and_publishes_task(
    app: FastAPI,
    recording: RecordingTransport,
) -> None:
    response = call_api(app, "POST", "/jobs", json={"topic": "prepare report"})

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "ACCEPTED"
    assert body["id"]

    queue, payload = recording.published[0]
    assert queue == tasks_queue()
    message = TaskMessage.from_json(payload)
    assert message.id == body["id"]
    assert message.topic == "prepare report"


def test_post_keeps_topic_verbatim(app: FastAPI, recording: RecordingTransport) -> None:
    topic = "  Отчёт за квартал  "

    response = call_api(app, "POST", "/jobs", json={"topic": topic})

    assert response.status_code == 202
    _, payload = recording.published[0]
    assert TaskMessage.from_json(payload).topic == topic


def test_post_rejects_missing_topic(app: FastAPI, recording: RecordingTransport) -> None:
    response = call_api(app, "POST", "/jobs", json={})

    assert response.status_code == 422
    assert recording.published == []


def test_post_rejects_blank_topic(app: FastAPI, recording: RecordingTransport) -> None:
    response = call_api(app, "POST", "/jobs", json={"topic": "   "})

    assert response.status_code == 422
    assert recording.published == []


def test_post_rejects_empty_topic(app: FastAPI, recording: RecordingTransport) -> None:
    response = call_api(app, "POST", "/jobs", json={"topic": ""})

    assert response.status_code == 422
    assert recording.published == []


def test_post_returns_503_when_publishing_fails() -> None:
    store = JobStore()
    app = create_app(transport=RecordingTransport(fail_publish=True), store=store)

    response = call_api(app, "POST", "/jobs", json={"topic": "hello"})

    assert response.status_code == 503
    assert store.count() == 0, "a job that never reached the queue must not be remembered"


def test_get_shows_accepted_job(app: FastAPI) -> None:
    accepted = call_api(app, "POST", "/jobs", json={"topic": "hello"}).json()

    response = call_api(app, "GET", f"/jobs/{accepted['id']}")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ACCEPTED"
    assert body["topic"] == "hello"
    assert body["result"] is None
    assert body["completedAt"] is None


def test_get_shows_done_after_result_event(
    app: FastAPI,
    recording: RecordingTransport,
) -> None:
    accepted = call_api(app, "POST", "/jobs", json={"topic": "hello"}).json()
    start_results_consumer(recording, app.state.store)
    event = JobCompleted(
        job_id=accepted["id"],
        result={"echo": "hello", "characters": 5, "duration_ms": 2400},
        completed_at=utc_now_iso(),
    )

    recording.handlers[results_queue()](event.to_json())

    body = call_api(app, "GET", f"/jobs/{accepted['id']}").json()
    assert body["status"] == "DONE"
    assert body["result"] == {"echo": "hello", "characters": 5, "duration_ms": 2400}
    assert body["completedAt"] == event.completed_at


def test_get_unknown_job_returns_404(app: FastAPI) -> None:
    response = call_api(app, "GET", "/jobs/does-not-exist")

    assert response.status_code == 404


def test_post_does_not_wait_for_processing(app: FastAPI, recording: RecordingTransport) -> None:
    response = call_api(app, "POST", "/jobs", json={"topic": "hello"})

    assert response.status_code == 202
    assert len(recording.published) == 1
    assert call_api(app, "GET", f"/jobs/{response.json()['id']}").json()["status"] == "ACCEPTED"
