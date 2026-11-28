"""Entrypoint for service B: ``python -m src.worker``."""

from __future__ import annotations

import logging
import threading

from src.common.config import tasks_queue
from src.common.transport import create_transport
from src.worker.app import build_task_handler

logger = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    transport = create_transport()
    queue = tasks_queue()
    transport.consume(queue, build_task_handler(transport))
    logger.info("worker is consuming %r", queue)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        logger.info("worker stopped")
    finally:
        transport.close()


if __name__ == "__main__":
    main()
