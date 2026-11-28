"""In-process transport for local runs and tests.

It reproduces the publish/consume/ack contract, not the broker guarantees: a
message whose handler raised is dropped here, while RabbitMQ would redeliver it
after the connection drops. That asymmetry is deliberate - it keeps the
development profile from pretending to offer at-least-once delivery.
"""

from __future__ import annotations

import logging
import queue as queue_module
import threading
from collections import defaultdict

from src.common.transport.base import MessageHandler

logger = logging.getLogger(__name__)

_POLL_TIMEOUT = 0.05


class LoopbackTransport:
    """Queue-per-name transport living in this process."""

    def __init__(self) -> None:
        self._queues: dict[str, queue_module.Queue[bytes]] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._unacked: dict[str, list[bytes]] = defaultdict(list)

    def _queue(self, name: str) -> queue_module.Queue[bytes]:
        with self._lock:
            if name not in self._queues:
                self._queues[name] = queue_module.Queue()
            return self._queues[name]

    def publish(self, queue: str, payload: bytes) -> None:
        if self._stop.is_set():
            raise RuntimeError("loopback transport is closed")
        self._queue(queue).put(payload)

    def consume(self, queue: str, handler: MessageHandler) -> None:
        source = self._queue(queue)
        thread = threading.Thread(
            target=self._run,
            args=(queue, source, handler),
            name=f"loopback-{queue}",
            daemon=True,
        )
        with self._lock:
            self._threads.append(thread)
        thread.start()

    def _run(
        self,
        queue: str,
        source: queue_module.Queue[bytes],
        handler: MessageHandler,
    ) -> None:
        while not self._stop.is_set():
            try:
                payload = source.get(timeout=_POLL_TIMEOUT)
            except queue_module.Empty:
                continue
            try:
                handler(payload)
            except Exception:
                logger.exception(
                    "handler failed; message stays unacknowledged and is dropped "
                    "(loopback profile has no redelivery) on queue %r",
                    queue,
                )
                with self._lock:
                    self._unacked[queue].append(payload)

    def unacknowledged(self, queue: str) -> list[bytes]:
        """Messages whose handler raised, i.e. what the broker would redeliver."""
        with self._lock:
            return list(self._unacked[queue])

    def close(self) -> None:
        self._stop.set()
        with self._lock:
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout=5)
