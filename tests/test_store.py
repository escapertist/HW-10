"""In-memory job store: the terminal status is sticky."""

from __future__ import annotations

from src.api.store import STATUS_ACCEPTED, STATUS_DONE, JobStore


def test_created_job_is_accepted() -> None:
    store = JobStore()
    store.create("job-1", "topic")

    record = store.get("job-1")
    assert record is not None
    assert record.status == STATUS_ACCEPTED
    assert record.result is None
    assert record.completed_at is None


def test_unknown_job_is_none() -> None:
    assert JobStore().get("missing") is None


def test_mark_done_sets_result_and_status() -> None:
    store = JobStore()
    store.create("job-1", "topic")

    applied = store.mark_done("job-1", {"echo": "topic"}, "2026-01-01T00:00:00.000Z")

    record = store.get("job-1")
    assert applied is True
    assert record is not None
    assert record.status == STATUS_DONE
    assert record.result == {"echo": "topic"}
    assert record.completed_at == "2026-01-01T00:00:00.000Z"


def test_mark_done_for_unknown_job_is_rejected() -> None:
    store = JobStore()

    assert store.mark_done("missing", {"echo": "x"}, "2026-01-01T00:00:00.000Z") is False
    assert store.count() == 0


def test_terminal_status_is_not_overwritten() -> None:
    store = JobStore()
    store.create("job-1", "topic")
    store.mark_done("job-1", {"echo": "first"}, "2026-01-01T00:00:00.000Z")

    applied = store.mark_done("job-1", {"echo": "second"}, "2026-01-02T00:00:00.000Z")

    record = store.get("job-1")
    assert applied is False
    assert record is not None
    assert record.result == {"echo": "first"}
    assert record.completed_at == "2026-01-01T00:00:00.000Z"


def test_get_returns_a_snapshot() -> None:
    store = JobStore()
    store.create("job-1", "topic")

    snapshot = store.get("job-1")
    assert snapshot is not None
    store.mark_done("job-1", {"echo": "x"}, "2026-01-01T00:00:00.000Z")

    assert snapshot.status == STATUS_ACCEPTED


def test_delete_removes_record() -> None:
    store = JobStore()
    store.create("job-1", "topic")
    store.delete("job-1")

    assert store.get("job-1") is None
    assert store.count() == 0


def test_clear_empties_store() -> None:
    store = JobStore()
    store.create("job-1", "topic")
    store.create("job-2", "topic")

    store.clear()

    assert store.count() == 0
    assert store.get("job-1") is None
