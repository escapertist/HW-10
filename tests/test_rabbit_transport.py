"""The pika transport declares durable queues and publishes persistent messages."""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Callable
from typing import Any

import pika
import pytest

from src.common.transport import MESSAGE_DELIVERY_MODE
from src.common.transport.rabbit import RabbitTransport

_AMQP_URL = "amqp://guest:guest@localhost:5672/%2F"


class FakeChannel:
    """Records the AMQP calls the transport makes."""

    def __init__(self) -> None:
        self.declared: list[tuple[str, bool]] = []
        self.published: list[dict[str, Any]] = []

    def queue_declare(self, queue: str, durable: bool) -> None:
        self.declared.append((queue, durable))

    def basic_publish(
        self,
        *,
        exchange: str,
        routing_key: str,
        body: bytes,
        properties: pika.BasicProperties,
    ) -> None:
        self.published.append(
            {
                "exchange": exchange,
                "routing_key": routing_key,
                "body": body,
                "properties": properties,
            }
        )


class FakeConnection:
    instances: list[FakeConnection] = []

    def __init__(self, parameters: object) -> None:
        self.parameters = parameters
        self.channel_obj = FakeChannel()
        self.is_closed = False
        FakeConnection.instances.append(self)

    def channel(self) -> FakeChannel:
        return self.channel_obj

    def close(self) -> None:
        self.is_closed = True


@pytest.fixture
def fake_pika(monkeypatch: pytest.MonkeyPatch) -> type[FakeConnection]:
    FakeConnection.instances = []
    monkeypatch.setattr(pika, "BlockingConnection", FakeConnection)
    return FakeConnection


def test_publish_declares_durable_queue(fake_pika: type[FakeConnection]) -> None:
    transport = RabbitTransport(_AMQP_URL)
    transport.publish("tasks", b"payload")

    channel = fake_pika.instances[0].channel_obj
    assert channel.declared == [("tasks", True)]


def test_publish_marks_message_persistent_and_uses_queue_as_routing_key(
    fake_pika: type[FakeConnection],
) -> None:
    transport = RabbitTransport(_AMQP_URL)
    transport.publish("tasks", b'{"id": "1"}')

    channel = fake_pika.instances[0].channel_obj
    sent = channel.published[0]
    assert sent["exchange"] == "", "default exchange routes by routing key"
    assert sent["routing_key"] == "tasks"
    assert sent["body"] == b'{"id": "1"}'
    assert sent["properties"].delivery_mode == MESSAGE_DELIVERY_MODE == 2


def test_publisher_reuses_a_single_connection(fake_pika: type[FakeConnection]) -> None:
    transport = RabbitTransport(_AMQP_URL)
    transport.publish("tasks", b"a")
    transport.publish("results", b"b")

    assert len(fake_pika.instances) == 1
    assert fake_pika.instances[0].channel_obj.declared == [("tasks", True), ("results", True)]


def test_publish_after_close_fails(fake_pika: type[FakeConnection]) -> None:
    transport = RabbitTransport(_AMQP_URL)
    transport.close()

    with pytest.raises(RuntimeError, match="closed"):
        transport.publish("tasks", b"late")


def _wait_until(
    predicate: Callable[[], bool],
    timeout: float = 2.0,
    interval: float = 0.01,
) -> bool:
    """Poll ``predicate`` until it is true or ``timeout`` expires."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


class ScriptedChannel:
    """Channel stub for the consumer tests: declares, consumes and acks."""

    def __init__(self, connection: ScriptedConnection) -> None:
        self.connection = connection
        self.declared: list[tuple[str, bool]] = []
        self.consumed: list[str] = []
        self.callback: Any = None
        self.acked: list[int] = []
        self.nacked: list[int] = []

    def queue_declare(self, queue: str, durable: bool) -> None:
        self.declared.append((queue, durable))

    def basic_consume(self, *, queue: str, on_message_callback: Callable[..., None]) -> None:
        self.consumed.append(queue)
        self.callback = on_message_callback

    def start_consuming(self) -> None:
        if self.connection.mode == "drop":
            raise pika.exceptions.AMQPConnectionError("connection dropped")
        self.connection.closed.wait()
        raise pika.exceptions.ConnectionWrongStateError("connection closed")

    def basic_ack(self, delivery_tag: int) -> None:
        self.acked.append(delivery_tag)

    def basic_nack(self, delivery_tag: int, requeue: bool) -> None:
        self.nacked.append(delivery_tag)


class ScriptedConnection:
    """``pika.BlockingConnection`` stand-in driven by a per-attempt script.

    Each entry describes one connection attempt: ``refuse`` raises on
    construction (broker not ready), ``drop`` connects and loses the
    connection at once, ``block`` connects and consumes until ``close()``.
    """

    script: list[str] = []
    attempts = 0
    instances: list[ScriptedConnection] = []

    def __init__(self, parameters: object) -> None:
        index = ScriptedConnection.attempts
        ScriptedConnection.attempts += 1
        mode = ScriptedConnection.script[min(index, len(ScriptedConnection.script) - 1)]
        if mode == "refuse":
            raise pika.exceptions.AMQPConnectionError("broker is not ready")
        if mode == "dns":
            raise socket.gaierror(-2, "Name or service not known")
        self.mode = mode
        self.parameters = parameters
        self.channel_obj = ScriptedChannel(self)
        self.closed = threading.Event()
        ScriptedConnection.instances.append(self)

    def channel(self) -> ScriptedChannel:
        return self.channel_obj

    def add_callback_threadsafe(self, callback: Callable[[], None]) -> None:
        callback()

    def close(self) -> None:
        self.closed.set()


@pytest.fixture
def scripted_pika(monkeypatch: pytest.MonkeyPatch) -> type[ScriptedConnection]:
    ScriptedConnection.script = []
    ScriptedConnection.attempts = 0
    ScriptedConnection.instances = []
    monkeypatch.setattr(pika, "BlockingConnection", ScriptedConnection)
    monkeypatch.setattr("src.common.transport.rabbit.RECONNECT_DELAY_INITIAL", 0.01)
    monkeypatch.setattr("src.common.transport.rabbit.RECONNECT_DELAY_MAX", 0.01)
    return ScriptedConnection


def test_consumer_reconnects_after_startup_refusal(
    scripted_pika: type[ScriptedConnection],
) -> None:
    scripted_pika.script = ["refuse", "block"]
    transport = RabbitTransport(_AMQP_URL)

    transport.consume("tasks", lambda body: None)
    try:
        assert _wait_until(
            lambda: scripted_pika.attempts >= 2
            and scripted_pika.instances[-1].channel_obj.consumed == ["tasks"]
        )
    finally:
        transport.close()

    assert scripted_pika.attempts >= 2, "the consumer gave up after the first refusal"


def test_consumer_reconnects_after_connection_loss(
    scripted_pika: type[ScriptedConnection],
) -> None:
    scripted_pika.script = ["drop", "block"]
    transport = RabbitTransport(_AMQP_URL)

    transport.consume("tasks", lambda body: None)
    try:
        assert _wait_until(
            lambda: scripted_pika.attempts >= 2
            and scripted_pika.instances[-1].channel_obj.consumed == ["tasks"]
        )
    finally:
        transport.close()

    assert scripted_pika.attempts >= 2, "the consumer stopped after losing the connection"


def test_consumer_reconnects_after_dns_failure(
    scripted_pika: type[ScriptedConnection],
) -> None:
    scripted_pika.script = ["dns", "block"]
    transport = RabbitTransport(_AMQP_URL)

    transport.consume("tasks", lambda body: None)
    try:
        assert _wait_until(
            lambda: scripted_pika.attempts >= 2
            and scripted_pika.instances[-1].channel_obj.consumed == ["tasks"]
        )
    finally:
        transport.close()

    assert scripted_pika.attempts >= 2, "the consumer gave up on a name-resolution error"


def test_close_interrupts_reconnect_backoff(
    scripted_pika: type[ScriptedConnection],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("src.common.transport.rabbit.RECONNECT_DELAY_INITIAL", 60.0)
    monkeypatch.setattr("src.common.transport.rabbit.RECONNECT_DELAY_MAX", 60.0)
    scripted_pika.script = ["refuse"]
    transport = RabbitTransport(_AMQP_URL)

    transport.consume("tasks", lambda body: None)
    assert _wait_until(lambda: scripted_pika.attempts >= 1)

    started = time.monotonic()
    transport.close()
    elapsed = time.monotonic() - started

    assert elapsed < 1.0, (
        f"close() waited on the backoff instead of interrupting it: {elapsed:.2f}s"
    )
