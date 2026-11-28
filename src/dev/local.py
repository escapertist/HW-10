"""Single-process profile: API and worker in one process over the loopback transport.

The two services stay separate modules with their own entrypoints; this runner
only wires their building blocks together so the whole contract can be exercised
without Docker or a broker.
"""

from __future__ import annotations

import logging
import threading
import time

import uvicorn

from src.api.app import create_app, start_results_consumer
from src.common.config import tasks_queue
from src.common.transport import LOOPBACK, create_transport
from src.worker.app import build_task_handler

logger = logging.getLogger(__name__)

DEV_HOST = "127.0.0.1"
DEV_PORT = 8000
_STARTUP_TIMEOUT = 10.0


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    transport = create_transport(LOOPBACK)
    app = create_app(transport=transport)
    start_results_consumer(transport, app.state.store)
    transport.consume(tasks_queue(), build_task_handler(transport))

    server = uvicorn.Server(
        uvicorn.Config(app, host=DEV_HOST, port=DEV_PORT, log_level="info"),
    )
    server_thread = threading.Thread(target=server.run, name="uvicorn", daemon=True)
    server_thread.start()
    _wait_until_started(server)
    logger.info("dev profile ready: http://%s:%d (transport=loopback)", DEV_HOST, DEV_PORT)

    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        logger.info("shutting down")
    finally:
        server.should_exit = True
        server_thread.join(timeout=10)
        transport.close()


def _wait_until_started(server: uvicorn.Server) -> None:
    deadline = time.monotonic() + _STARTUP_TIMEOUT
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    if not server.started:
        raise RuntimeError("uvicorn did not start in time")


if __name__ == "__main__":
    main()
