"""The loopback transport honours the publish/consume/ack contract."""

from __future__ import annotations

import threading
import time

import pytest

from src.common.transport import LoopbackTransport

_QUEUE = "tasks"


def _wait_for(event: threading.Event, timeout: float = 2.0) -> None:
    assert event.wait(timeout), "handler was not called in time"


def _wait_for_unacknowledged(
    transport: LoopbackTransport,
    queue: str,
    expected: int,
    timeout: float = 2.0,
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if len(transport.unacknowledged(queue)) >= expected:
            return
        time.sleep(0.01)
    raise AssertionError(f"expected {expected} unacknowledged message(s)")


def test_published_message_reaches_consumer() -> None:
    transport = LoopbackTransport()
    received: list[bytes] = []
    delivered = threading.Event()

    def handler(payload: bytes) -> None:
        received.append(payload)
        delivered.set()

    transport.consume(_QUEUE, handler)
    transport.publish(_QUEUE, b'{"id": "1"}')
    _wait_for(delivered)

    assert received == [b'{"id": "1"}']
    assert transport.unacknowledged(_QUEUE) == []
    transport.close()


def test_successful_handler_acknowledges_message() -> None:
    transport = LoopbackTransport()
    delivered = threading.Event()

    def handler(payload: bytes) -> None:
        delivered.set()

    transport.consume(_QUEUE, handler)
    transport.publish(_QUEUE, b"ok")
    _wait_for(delivered)
    time.sleep(0.05)

    assert transport.unacknowledged(_QUEUE) == []
    transport.close()


def test_failed_handler_leaves_message_unacknowledged() -> None:
    transport = LoopbackTransport()
    seen = threading.Event()

    def handler(payload: bytes) -> None:
        seen.set()
        raise RuntimeError("handler exploded")

    transport.consume(_QUEUE, handler)
    transport.publish(_QUEUE, b"boom")
    _wait_for(seen)
    _wait_for_unacknowledged(transport, _QUEUE, 1)

    assert transport.unacknowledged(_QUEUE) == [b"boom"]
    transport.close()


def test_failed_message_does_not_block_the_queue() -> None:
    transport = LoopbackTransport()
    received: list[bytes] = []
    second_done = threading.Event()

    def handler(payload: bytes) -> None:
        received.append(payload)
        if payload == b"boom":
            raise RuntimeError("handler exploded")
        second_done.set()

    transport.consume(_QUEUE, handler)
    transport.publish(_QUEUE, b"boom")
    _wait_for_unacknowledged(transport, _QUEUE, 1)
    transport.publish(_QUEUE, b"ok")
    _wait_for(second_done)

    assert received == [b"boom", b"ok"]
    transport.close()


def test_closed_transport_refuses_to_publish() -> None:
    transport = LoopbackTransport()
    transport.close()

    with pytest.raises(RuntimeError, match="closed"):
        transport.publish(_QUEUE, b"late")


def test_queues_are_isolated_by_name() -> None:
    transport = LoopbackTransport()
    results: list[bytes] = []
    delivered = threading.Event()

    def handler(payload: bytes) -> None:
        results.append(payload)
        delivered.set()

    transport.consume("results", handler)
    transport.publish("tasks", b"for-the-worker")
    transport.publish("results", b"for-the-api")
    _wait_for(delivered)

    assert results == [b"for-the-api"]
    transport.close()
