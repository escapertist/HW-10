"""End-to-end over the loopback profile: 202 immediately, DONE a few seconds later."""

from __future__ import annotations

import time
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi import FastAPI

from src.api.app import create_app, start_results_consumer
from src.common import config
from src.common.config import tasks_queue
from src.common.transport import LoopbackTransport
from src.worker.app import build_task_handler
from tests.client import call_api

_DELAY_MIN = 0.3
_DELAY_MAX = 0.4
_TIMEOUT = 10.0


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[FastAPI, LoopbackTransport]]:
    monkeypatch.setenv("PROCESSING_DELAY_MIN", str(_DELAY_MIN))
    monkeypatch.setenv("PROCESSING_DELAY_MAX", str(_DELAY_MAX))
    config.reset_settings()

    transport = LoopbackTransport()
    app = create_app(transport=transport)
    start_results_consumer(transport, app.state.store)
    transport.consume(tasks_queue(), build_task_handler(transport))
    try:
        yield app, transport
    finally:
        transport.close()


def _wait_until_done(app: FastAPI, job_id: str, timeout: float = _TIMEOUT) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    body: dict[str, Any] = {}
    while time.monotonic() < deadline:
        body = call_api(app, "GET", f"/jobs/{job_id}").json()
        if body.get("status") == "DONE":
            return body
        time.sleep(0.02)
    raise AssertionError(f"job {job_id} did not finish in time, last status: {body.get('status')}")


def test_job_walks_from_accepted_to_done(
    wired: tuple[FastAPI, LoopbackTransport],
) -> None:
    app, _ = wired
    call_api(app, "GET", "/jobs/warm-up")  # warm up transport before timing the POST

    started = time.monotonic()
    response = call_api(app, "POST", "/jobs", json={"topic": "проверка"})
    post_elapsed = time.monotonic() - started

    assert response.status_code == 202
    assert post_elapsed < _DELAY_MIN, "POST must answer before processing finishes"
    job_id = response.json()["id"]

    immediate = call_api(app, "GET", f"/jobs/{job_id}").json()
    assert immediate["status"] == "ACCEPTED"
    assert immediate["result"] is None

    done = _wait_until_done(app, job_id)
    assert done["result"]["echo"] == "проверка"
    assert done["result"]["characters"] == len("проверка")
    # The configured minimum proves the stub really slept; the margin covers
    # coarse Windows timer granularity.
    assert done["result"]["duration_ms"] >= int(_DELAY_MIN * 1000 * 0.9)
    assert done["completedAt"]


def test_job_stays_accepted_when_no_worker_is_running() -> None:
    transport = LoopbackTransport()
    app = create_app(transport=transport)
    start_results_consumer(transport, app.state.store)
    try:
        response = call_api(app, "POST", "/jobs", json={"topic": "no worker"})
        job_id = response.json()["id"]

        time.sleep(_DELAY_MIN)
        body = call_api(app, "GET", f"/jobs/{job_id}").json()

        assert body["status"] == "ACCEPTED", "the API must not depend on the worker running"
    finally:
        transport.close()
