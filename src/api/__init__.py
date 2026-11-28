"""Service A: accepts jobs over HTTP and reports their status."""

from src.api.app import create_app, start_results_consumer
from src.api.store import STATUS_ACCEPTED, STATUS_DONE, JobRecord, JobStore

__all__ = [
    "STATUS_ACCEPTED",
    "STATUS_DONE",
    "JobRecord",
    "JobStore",
    "create_app",
    "start_results_consumer",
]
