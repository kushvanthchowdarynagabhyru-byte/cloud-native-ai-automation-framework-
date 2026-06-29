"""
HTTP Agent — makes an HTTP request and returns the response body.

Inputs:
    url        (str)  Target URL
    method     (str, optional) GET | POST | PUT | DELETE | PATCH, default GET
    headers    (dict, optional) Request headers
    params     (dict, optional) Query parameters
    body       (dict | str, optional) Request body (dict is JSON-encoded automatically)
    timeout    (int, optional) Per-request timeout in seconds, default 30

Outputs:
    status_code  (int)
    body         (str | dict)  Parsed JSON if response is JSON, else raw text
    headers      (dict)
"""

from __future__ import annotations

from typing import Any

import httpx

from src.agents.base import BaseAgent, Task
from src.utils.logger import setup_logger

logger = setup_logger(__name__)

ALLOWED_METHODS = {"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"}


class HttpAgent(BaseAgent):
    agent_type = "http"
    description = "Makes HTTP requests to external APIs or webhooks."
    skills = ["http", "webhook", "rest-api", "data-fetch"]

    async def execute(self, task: Task) -> dict[str, Any]:
        url: str = task.inputs["url"]
        method: str = task.inputs.get("method", "GET").upper()
        headers: dict = task.inputs.get("headers", {})
        params: dict = task.inputs.get("params", {})
        body = task.inputs.get("body")
        timeout: int = int(task.inputs.get("timeout", 30))

        if method not in ALLOWED_METHODS:
            raise ValueError(f"Unsupported HTTP method: {method}")

        kwargs: dict[str, Any] = {
            "url": url,
            "headers": headers,
            "params": params,
            "timeout": timeout,
        }
        if body is not None:
            if isinstance(body, dict):
                kwargs["json"] = body
            else:
                kwargs["content"] = str(body)

        async with httpx.AsyncClient() as client:
            resp = await client.request(method, **kwargs)

        # Try to parse as JSON; fall back to text
        try:
            response_body = resp.json()
        except Exception:
            response_body = resp.text

        logger.info(f"HTTP {method} {url} → {resp.status_code}")

        if resp.status_code >= 400:
            raise RuntimeError(
                f"HTTP {method} {url} returned {resp.status_code}: {resp.text[:200]}"
            )

        return {
            "status_code": resp.status_code,
            "body": response_body,
            "headers": dict(resp.headers),
        }
