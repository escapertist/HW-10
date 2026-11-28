"""The compose file cannot be executed in this environment (no Docker).

Its contract is therefore pinned by tests: three services, a healthy broker
before the app starts, and the broker profile wired to the compose hostname.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

_COMPOSE_PATH = Path(__file__).resolve().parent.parent / "docker-compose.yml"


@pytest.fixture(scope="module")
def compose() -> dict[str, Any]:
    return yaml.safe_load(_COMPOSE_PATH.read_text(encoding="utf-8"))


def test_defines_exactly_three_services(compose: dict[str, Any]) -> None:
    assert set(compose["services"]) == {"rabbitmq", "api", "worker"}


def test_broker_exposes_amqp_and_management_ui(compose: dict[str, Any]) -> None:
    rabbitmq = compose["services"]["rabbitmq"]

    assert rabbitmq["image"] == "rabbitmq:3-management"
    assert "5672:5672" in rabbitmq["ports"]
    assert "15672:15672" in rabbitmq["ports"]


def test_broker_has_a_healthcheck(compose: dict[str, Any]) -> None:
    healthcheck = compose["services"]["rabbitmq"]["healthcheck"]

    assert "rabbitmq-diagnostics" in healthcheck["test"]


def test_broker_healthcheck_verifies_the_amqp_port(compose: dict[str, Any]) -> None:
    healthcheck = compose["services"]["rabbitmq"]["healthcheck"]

    assert "check_port_connectivity" in healthcheck["test"]
    assert "ping" not in healthcheck["test"], "node liveness does not prove the AMQP port is open"


def test_services_start_only_after_the_broker_is_healthy(compose: dict[str, Any]) -> None:
    for name in ("api", "worker"):
        dependency = compose["services"][name]["depends_on"]["rabbitmq"]

        assert dependency["condition"] == "service_healthy"


def test_services_use_the_broker_profile_over_the_compose_hostname(
    compose: dict[str, Any],
) -> None:
    for name in ("api", "worker"):
        environment = compose["services"][name]["environment"]

        assert environment["TRANSPORT"] == "rabbitmq"
        assert "@rabbitmq:5672" in environment["AMQP_URL"]


def test_containers_do_not_rely_on_the_localhost_only_guest_account(
    compose: dict[str, Any],
) -> None:
    environment = compose["services"]["rabbitmq"]["environment"]

    assert environment["RABBITMQ_DEFAULT_USER"] != "guest"


def test_api_publishes_its_port(compose: dict[str, Any]) -> None:
    assert "8000:8000" in compose["services"]["api"]["ports"]


def test_one_image_runs_both_services_with_different_modules(
    compose: dict[str, Any],
) -> None:
    api = compose["services"]["api"]
    worker = compose["services"]["worker"]

    assert api["build"] == worker["build"] == "."
    assert api["command"] == ["python", "-m", "src.api"]
    assert worker["command"] == ["python", "-m", "src.worker"]
