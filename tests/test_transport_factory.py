"""Transport selection: the broker profile is the default, loopback is opt-in."""

from __future__ import annotations

import pytest

from src.common import config
from src.common.transport import LoopbackTransport, RabbitTransport, create_transport


def test_rabbitmq_profile_builds_rabbit_transport() -> None:
    assert isinstance(create_transport("rabbitmq"), RabbitTransport)


def test_loopback_profile_builds_loopback_transport() -> None:
    assert isinstance(create_transport("loopback"), LoopbackTransport)


def test_default_profile_is_rabbitmq() -> None:
    assert isinstance(create_transport(), RabbitTransport)


def test_default_profile_follows_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRANSPORT", "loopback")
    config.reset_settings()

    assert isinstance(create_transport(), LoopbackTransport)


def test_unknown_profile_fails_loudly() -> None:
    with pytest.raises(ValueError, match="unknown TRANSPORT"):
        create_transport("kafka")
