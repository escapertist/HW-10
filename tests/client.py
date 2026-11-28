"""Helpers for exercising the FastAPI app in-process, without a socket."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
from fastapi import FastAPI


def call_api(
    app: FastAPI,
    method: str,
    path: str,
    json: dict[str, Any] | None = None,
) -> httpx.Response:
    """Run one request against ``app`` through an ASGI transport."""

    async def call() -> httpx.Response:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            return await client.request(method, path, json=json)

    return asyncio.run(call())
