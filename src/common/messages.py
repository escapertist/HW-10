"""Message contracts for the ``tasks`` and ``results`` queues.

Only these two shapes cross the queue boundary; the services share them and
nothing else.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any


class MessageError(ValueError):
    """Raised when a payload does not match the expected message shape."""


def utc_now_iso() -> str:
    """Current UTC time as an ISO-8601 string with a ``Z`` suffix."""
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _decode(raw: bytes) -> dict[str, Any]:
    try:
        decoded = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MessageError(f"payload is not valid JSON: {exc}") from exc
    if not isinstance(decoded, dict):
        raise MessageError(f"payload must be a JSON object, got {type(decoded).__name__}")
    return decoded


def _require_str(data: dict[str, Any], key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value:
        raise MessageError(f"field {key!r} must be a non-empty string")
    return value


@dataclass(frozen=True)
class TaskMessage:
    """A unit of work handed from the API to the worker."""

    id: str
    topic: str

    def to_json(self) -> bytes:
        return json.dumps({"id": self.id, "topic": self.topic}, ensure_ascii=False).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> TaskMessage:
        data = _decode(raw)
        return cls(id=_require_str(data, "id"), topic=_require_str(data, "topic"))


@dataclass(frozen=True)
class JobCompleted:
    """The fact "this job is done", published by the worker.

    The wire field is ``completedAt`` to match the task statement; internally
    the attribute keeps Python naming.
    """

    job_id: str
    result: dict[str, Any]
    completed_at: str

    def to_json(self) -> bytes:
        body = {"job_id": self.job_id, "result": self.result, "completedAt": self.completed_at}
        return json.dumps(body, ensure_ascii=False).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> JobCompleted:
        data = _decode(raw)
        result = data.get("result")
        if not isinstance(result, dict):
            raise MessageError("field 'result' must be a JSON object")
        return cls(
            job_id=_require_str(data, "job_id"),
            result=result,
            completed_at=_require_str(data, "completedAt"),
        )
