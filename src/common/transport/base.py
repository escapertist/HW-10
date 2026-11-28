"""The transport seam: publish, consume and acknowledge.

Both services talk to queues only. Everything that differs between a real
broker and the in-process profile lives behind this protocol.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Protocol

MessageHandler = Callable[[bytes], None]
"""Handler for one message. Returning means "acknowledge"; raising means "not acknowledged"."""

QUEUE_DURABLE = True
"""Queues survive a broker restart only when declared durable."""

MESSAGE_DELIVERY_MODE = 2
"""pika ``delivery_mode``: messages are marked persistent."""

RECONNECT_DELAY_INITIAL = 1.0
"""First pause before a consumer retries its broker connection, in seconds."""

RECONNECT_DELAY_MAX = 30.0
"""Upper bound for the consumer reconnect backoff, in seconds."""

DEFAULT_EXCHANGE = ""
"""Publish through the default exchange, so the routing key selects the queue."""


def routing_key(queue: str) -> str:
    """Routing key for a queue: the queue name itself."""
    return queue


class Transport(Protocol):
    """Minimal publisher/consumer contract shared by every profile."""

    def publish(self, queue: str, payload: bytes) -> None:
        """Publish ``payload`` into ``queue``. Raises when the queue is unavailable."""
        ...

    def consume(self, queue: str, handler: MessageHandler) -> None:
        """Start consuming ``queue`` in a background thread and return immediately."""
        ...

    def close(self) -> None:
        """Stop consuming and release connections."""
        ...
