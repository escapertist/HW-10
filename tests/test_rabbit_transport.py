"""The pika transport declares durable queues and publishes persistent messages."""

from __future__ import annotations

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
