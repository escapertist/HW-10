"""Tests: offline only, no broker and no network."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from src.common import config

_MANAGED_ENV = (
    "TRANSPORT",
    "AMQP_URL",
    "TASKS_QUEUE",
    "RESULTS_QUEUE",
    "PROCESSING_DELAY_MIN",
    "PROCESSING_DELAY_MAX",
    "API_HOST",
    "API_PORT",
)


@pytest.fixture(autouse=True)
def clean_settings(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Start every test from defaults, independent of the developer shell."""
    for name in _MANAGED_ENV:
        monkeypatch.delenv(name, raising=False)
    config.reset_settings()
    yield
    config.reset_settings()
