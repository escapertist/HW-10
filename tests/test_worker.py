"""Service B: slow processing, one completion event, malformed messages dropped."""

from __future__ import annotations

import time

import pytest

from src.common import config
from src.common.config import results_queue
from src.common.messages import JobCompleted, TaskMessage
from src.worker.app import build_result, build_task_handler
from tests.fakes import RecordingTransport

_FAST_MIN = 0.05
_FAST_MAX = 0.06
# Windows timers can wake a few milliseconds early, so duration checks keep a margin.
_TIMER_MARGIN = 0.8


@pytest.fixture(autouse=True)
def fast_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PROCESSING_DELAY_MIN", str(_FAST_MIN))
    monkeypatch.setenv("PROCESSING_DELAY_MAX", str(_FAST_MAX))
    config.reset_settings()


def test_handler_publishes_completion_event() -> None:
    transport = RecordingTransport()

    build_task_handler(transport)(TaskMessage(id="job-1", topic="hello").to_json())

    queue, payload = transport.published[0]
    event = JobCompleted.from_json(payload)
    assert queue == results_queue()
    assert event.job_id == "job-1"
    assert event.result["echo"] == "hello"
    assert event.completed_at.endswith("Z")


def test_handler_reports_processing_duration() -> None:
    transport = RecordingTransport()

    build_task_handler(transport)(TaskMessage(id="job-1", topic="hello").to_json())

    event = JobCompleted.from_json(transport.published[0][1])
    assert event.result["duration_ms"] >= int(_FAST_MIN * 1000 * _TIMER_MARGIN)


def test_processing_waits_for_the_configured_delay() -> None:
    transport = RecordingTransport()

    started = time.monotonic()
    build_task_handler(transport)(TaskMessage(id="job-1", topic="hello").to_json())
    elapsed = time.monotonic() - started

    assert elapsed >= _FAST_MIN * _TIMER_MARGIN


def test_result_echoes_topic_verbatim() -> None:
    topic = "  привет мир  "

    result = build_result(topic, 2400)

    assert result == {"echo": topic, "characters": len(topic), "duration_ms": 2400}


def test_malformed_message_is_dropped_without_publication() -> None:
    transport = RecordingTransport()

    build_task_handler(transport)(b"not a json at all")

    assert transport.published == []


def test_message_without_id_is_dropped() -> None:
    transport = RecordingTransport()

    build_task_handler(transport)(b'{"topic": "no id here"}')

    assert transport.published == []


def test_publish_failure_propagates_so_message_is_not_acknowledged() -> None:
    transport = RecordingTransport(fail_publish=True)

    with pytest.raises(RuntimeError, match="broker is down"):
        build_task_handler(transport)(TaskMessage(id="job-1", topic="hello").to_json())


def test_several_tasks_produce_separate_events() -> None:
    transport = RecordingTransport()
    handler = build_task_handler(transport)

    handler(TaskMessage(id="job-1", topic="first").to_json())
    handler(TaskMessage(id="job-2", topic="second").to_json())

    events = [JobCompleted.from_json(payload) for _, payload in transport.published]
    assert [event.job_id for event in events] == ["job-1", "job-2"]
    assert [event.result["echo"] for event in events] == ["first", "second"]
