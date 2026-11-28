"""Test doubles that keep the suite offline."""

from __future__ import annotations

from src.common.transport import MessageHandler


class RecordingTransport:
    """Transport that records what was published instead of sending it."""

    def __init__(self, fail_publish: bool = False) -> None:
        self.published: list[tuple[str, bytes]] = []
        self.handlers: dict[str, MessageHandler] = {}
        self.fail_publish = fail_publish
        self.closed = False

    def publish(self, queue: str, payload: bytes) -> None:
        if self.fail_publish:
            raise RuntimeError("broker is down")
        self.published.append((queue, payload))

    def consume(self, queue: str, handler: MessageHandler) -> None:
        self.handlers[queue] = handler

    def close(self) -> None:
        self.closed = True
