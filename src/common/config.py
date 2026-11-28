"""Settings read from the environment.

Every getter is cached, so a value is read once per process: the environment is
a deployment input, not something to re-read on each call. Tests call
:func:`reset_settings` to force a re-read after changing the environment.
"""

from __future__ import annotations

import os
from functools import cache

DEFAULT_TRANSPORT = "rabbitmq"
DEFAULT_AMQP_URL = "amqp://guest:guest@localhost:5672/%2F"
DEFAULT_TASKS_QUEUE = "tasks"
DEFAULT_RESULTS_QUEUE = "results"
DEFAULT_DELAY_MIN = 2.0
DEFAULT_DELAY_MAX = 3.0
DEFAULT_API_HOST = "0.0.0.0"
DEFAULT_API_PORT = 8000


@cache
def transport_name() -> str:
    """Transport profile: ``rabbitmq`` (real broker) or ``loopback`` (in-process)."""
    return os.environ.get("TRANSPORT", DEFAULT_TRANSPORT).strip().lower()


@cache
def amqp_url() -> str:
    """AMQP connection URL used by the ``rabbitmq`` profile."""
    return os.environ.get("AMQP_URL", DEFAULT_AMQP_URL)


@cache
def tasks_queue() -> str:
    """Queue the API publishes tasks into and the worker consumes from."""
    return os.environ.get("TASKS_QUEUE", DEFAULT_TASKS_QUEUE)


@cache
def results_queue() -> str:
    """Queue the worker publishes completion events into and the API consumes from."""
    return os.environ.get("RESULTS_QUEUE", DEFAULT_RESULTS_QUEUE)


@cache
def processing_delay_range() -> tuple[float, float]:
    """Bounds of the artificial processing delay, in seconds."""
    low = float(os.environ.get("PROCESSING_DELAY_MIN", DEFAULT_DELAY_MIN))
    high = float(os.environ.get("PROCESSING_DELAY_MAX", DEFAULT_DELAY_MAX))
    if low < 0:
        raise ValueError(f"PROCESSING_DELAY_MIN must be >= 0, got {low}")
    if high < low:
        raise ValueError(f"PROCESSING_DELAY_MAX ({high}) must be >= PROCESSING_DELAY_MIN ({low})")
    return low, high


@cache
def api_host() -> str:
    """Interface the API binds to."""
    return os.environ.get("API_HOST", DEFAULT_API_HOST)


@cache
def api_port() -> int:
    """Port the API binds to."""
    return int(os.environ.get("API_PORT", DEFAULT_API_PORT))


def reset_settings() -> None:
    """Drop every cached value so the next call re-reads the environment."""
    for getter in (
        transport_name,
        amqp_url,
        tasks_queue,
        results_queue,
        processing_delay_range,
        api_host,
        api_port,
    ):
        getter.cache_clear()
