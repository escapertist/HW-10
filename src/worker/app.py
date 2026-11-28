"""Task processing for service B.

The stub sleeps for a couple of seconds and then reports the fact "job is
done" through the ``results`` queue. It never calls the API: the queue is the
whole contract.
"""

from __future__ import annotations

import logging
import random
import time
from typing import Any

from src.common.config import processing_delay_range, results_queue
from src.common.messages import JobCompleted, MessageError, TaskMessage, utc_now_iso
from src.common.transport import MessageHandler, Transport

logger = logging.getLogger(__name__)


def build_result(topic: str, duration_ms: int) -> dict[str, Any]:
    """Result of the stub: it echoes the free-form topic it was given."""
    return {"echo": topic, "characters": len(topic), "duration_ms": duration_ms}


def build_task_handler(transport: Transport) -> MessageHandler:
    """Build the handler that processes one task message.

    Returning acknowledges the message. Raising deliberately does not: the
    transport decides what an unacknowledged message means, and with RabbitMQ
    that is redelivery.
    """

    def handle(payload: bytes) -> None:
        try:
            task = TaskMessage.from_json(payload)
        except MessageError as exc:
            # A message we cannot parse would be redelivered forever, so it is
            # logged and acknowledged instead of blocking the queue.
            logger.error("dropping malformed task message: %s", exc)
            return

        low, high = processing_delay_range()
        started = time.monotonic()
        logger.info("task %s started: topic=%r", task.id, task.topic)
        time.sleep(random.uniform(low, high))
        duration_ms = int((time.monotonic() - started) * 1000)

        event = JobCompleted(
            job_id=task.id,
            result=build_result(task.topic, duration_ms),
            completed_at=utc_now_iso(),
        )
        transport.publish(results_queue(), event.to_json())
        logger.info("task %s completed in %d ms", task.id, duration_ms)

    return handle
