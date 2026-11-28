"""Service B: consumes tasks, works slowly, publishes the completion fact."""

from src.worker.app import build_result, build_task_handler

__all__ = ["build_result", "build_task_handler"]
