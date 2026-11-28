"""Entrypoint for service A: ``python -m src.api``."""

from __future__ import annotations

import logging

import uvicorn

from src.api.app import create_app, start_results_consumer
from src.common.config import api_host, api_port

logger = logging.getLogger(__name__)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    app = create_app()
    start_results_consumer(app.state.transport, app.state.store)
    logger.info("API listening on %s:%s", api_host(), api_port())
    uvicorn.run(app, host=api_host(), port=api_port())


if __name__ == "__main__":
    main()
