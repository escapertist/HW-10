"""Delivery guarantees of service A: duplicates are harmless, unknown ids ignored."""

from __future__ import annotations

from fastapi import FastAPI

from src.api.app import create_app, start_results_consumer
from src.api.store import STATUS_DONE
from src.common.config import results_queue
from src.common.messages import JobCompleted, utc_now_iso
from src.common.transport import MessageHandler
from tests.fakes import RecordingTransport


def _app_with_consumer() -> tuple[FastAPI, RecordingTransport, MessageHandler]:
    transport = RecordingTransport()
    app = create_app(transport=transport)
    start_results_consumer(transport, app.state.store)
    return app, transport, transport.handlers[results_queue()]


def _completion(job_id: str, echo: str) -> bytes:
    return JobCompleted(
        job_id=job_id,
        result={"echo": echo},
        completed_at=utc_now_iso(),
    ).to_json()


def test_duplicate_event_keeps_the_first_result() -> None:
    app, _, handle = _app_with_consumer()
    app.state.store.create("job-1", "topic")

    handle(_completion("job-1", "first"))
    handle(_completion("job-1", "second"))

    record = app.state.store.get("job-1")
    assert record is not None
    assert record.status == STATUS_DONE
    assert record.result == {"echo": "first"}


def test_duplicate_event_does_not_change_completion_time() -> None:
    app, _, handle = _app_with_consumer()
    store = app.state.store
    store.create("job-1", "topic")

    handle(_completion("job-1", "first"))
    first = store.get("job-1")
    handle(_completion("job-1", "second"))
    second = store.get("job-1")

    assert first is not None
    assert second is not None
    assert first.completed_at == second.completed_at


def test_event_for_unknown_job_creates_nothing() -> None:
    app, _, handle = _app_with_consumer()

    handle(_completion("ghost", "nothing"))

    assert app.state.store.count() == 0
    assert app.state.store.get("ghost") is None


def test_malformed_event_is_dropped() -> None:
    app, _, handle = _app_with_consumer()
    app.state.store.create("job-1", "topic")

    handle(b'{"job_id": "job-1"}')
    handle(b"not json")

    record = app.state.store.get("job-1")
    assert record is not None
    assert record.status != STATUS_DONE
