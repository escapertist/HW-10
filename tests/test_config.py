"""Settings are cached per process and default to the broker profile."""

from __future__ import annotations

import pytest

from src.common import config


def test_transport_defaults_to_rabbitmq() -> None:
    assert config.transport_name() == "rabbitmq"


def test_transport_value_is_read_once_until_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    assert config.transport_name() == "rabbitmq"

    monkeypatch.setenv("TRANSPORT", "loopback")
    assert config.transport_name() == "rabbitmq", "cached getter must not observe a new value"

    config.reset_settings()
    assert config.transport_name() == "loopback"


def test_transport_name_is_normalised(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRANSPORT", "  LoopBack  ")
    config.reset_settings()
    assert config.transport_name() == "loopback"


def test_queue_names_have_defaults() -> None:
    assert config.tasks_queue() == "tasks"
    assert config.results_queue() == "results"


def test_queue_names_come_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKS_QUEUE", "jobs.tasks")
    monkeypatch.setenv("RESULTS_QUEUE", "jobs.results")
    config.reset_settings()
    assert config.tasks_queue() == "jobs.tasks"
    assert config.results_queue() == "jobs.results"


def test_amqp_url_has_default() -> None:
    assert config.amqp_url() == "amqp://guest:guest@localhost:5672/%2F"


def test_delay_defaults_to_two_three_seconds() -> None:
    assert config.processing_delay_range() == (2.0, 3.0)


def test_delay_is_configurable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PROCESSING_DELAY_MIN", "0.1")
    monkeypatch.setenv("PROCESSING_DELAY_MAX", "0.2")
    config.reset_settings()
    assert config.processing_delay_range() == (0.1, 0.2)


def test_delay_rejects_inverted_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PROCESSING_DELAY_MIN", "5")
    monkeypatch.setenv("PROCESSING_DELAY_MAX", "1")
    config.reset_settings()
    with pytest.raises(ValueError, match="must be >= PROCESSING_DELAY_MIN"):
        config.processing_delay_range()


def test_delay_rejects_negative_minimum(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PROCESSING_DELAY_MIN", "-1")
    config.reset_settings()
    with pytest.raises(ValueError, match="must be >= 0"):
        config.processing_delay_range()


def test_api_bind_defaults() -> None:
    assert config.api_host() == "0.0.0.0"
    assert config.api_port() == 8000
