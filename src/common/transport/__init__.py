"""Transport factory: one switch selects how messages leave and enter a process."""

from __future__ import annotations

from src.common import config
from src.common.transport.base import (
    DEFAULT_EXCHANGE,
    MESSAGE_DELIVERY_MODE,
    QUEUE_DURABLE,
    MessageHandler,
    Transport,
    routing_key,
)
from src.common.transport.loopback import LoopbackTransport
from src.common.transport.rabbit import RabbitTransport

RABBITMQ = "rabbitmq"
LOOPBACK = "loopback"
SUPPORTED = (RABBITMQ, LOOPBACK)


def create_transport(name: str | None = None) -> Transport:
    """Build the transport selected by ``name`` or by ``TRANSPORT``.

    ``rabbitmq`` is the default on purpose: a misconfigured deployment must fail
    loudly instead of quietly turning into the in-process profile.
    """
    kind = (name if name is not None else config.transport_name()).strip().lower()
    if kind == RABBITMQ:
        return RabbitTransport(config.amqp_url())
    if kind == LOOPBACK:
        return LoopbackTransport()
    raise ValueError(f"unknown TRANSPORT {kind!r}: expected one of {SUPPORTED}")


__all__ = [
    "DEFAULT_EXCHANGE",
    "LOOPBACK",
    "MESSAGE_DELIVERY_MODE",
    "QUEUE_DURABLE",
    "RABBITMQ",
    "SUPPORTED",
    "LoopbackTransport",
    "MessageHandler",
    "RabbitTransport",
    "Transport",
    "create_transport",
    "routing_key",
]
