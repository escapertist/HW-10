"""In-memory job state for service A.

No database: a process restart loses every job, which the README states as a
limitation of the task rather than a bug.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, replace
from typing import Any

STATUS_ACCEPTED = "ACCEPTED"
STATUS_DONE = "DONE"


@dataclass(frozen=True)
class JobRecord:
    """One job as the API knows it."""

    id: str
    topic: str
    status: str
    result: dict[str, Any] | None = None
    completed_at: str | None = None


class JobStore:
    """Thread-safe job map: HTTP handlers and the results consumer share it."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._jobs: dict[str, JobRecord] = {}

    def create(self, job_id: str, topic: str) -> JobRecord:
        record = JobRecord(id=job_id, topic=topic, status=STATUS_ACCEPTED)
        with self._lock:
            self._jobs[job_id] = record
        return record

    def delete(self, job_id: str) -> None:
        """Drop a record whose message never reached the queue."""
        with self._lock:
            self._jobs.pop(job_id, None)

    def get(self, job_id: str) -> JobRecord | None:
        with self._lock:
            record = self._jobs.get(job_id)
        return replace(record) if record is not None else None

    def mark_done(self, job_id: str, result: dict[str, Any], completed_at: str) -> bool:
        """Apply a completion event.

        Returns ``False`` when the job is unknown or already ``DONE``: the
        terminal status is never overwritten, which is what makes duplicate
        events harmless.
        """
        with self._lock:
            record = self._jobs.get(job_id)
            if record is None or record.status == STATUS_DONE:
                return False
            self._jobs[job_id] = replace(
                record,
                status=STATUS_DONE,
                result=result,
                completed_at=completed_at,
            )
            return True

    def count(self) -> int:
        with self._lock:
            return len(self._jobs)

    def clear(self) -> None:
        with self._lock:
            self._jobs.clear()
