"""
LLM Agent — calls a language model (OpenAI-compatible API) and returns the text response.

Inputs:
    prompt       (str)  The user prompt
    system       (str, optional) System instruction
    model        (str, optional) Model name, e.g. "gpt-4o" or "claude-sonnet-4-6"
    temperature  (float, optional) Sampling temperature, default 0.7
    max_tokens   (int, optional) Max output tokens, default 1024

Outputs:
    response     (str)  Model output text
    usage        (dict) Token usage stats
"""

from __future__ import annotations

import json
import os
from typing import Any

import httpx

from src.agents.base import BaseAgent, Task
from src.utils.logger import setup_logger

logger = setup_logger(__name__)

# Env-configurable defaults
DEFAULT_BASE_URL = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1")
DEFAULT_API_KEY = os.getenv("LLM_API_KEY", "")
DEFAULT_MODEL = os.getenv("LLM_DEFAULT_MODEL", "gpt-4o-mini")


class LLMAgent(BaseAgent):
    agent_type = "llm"
    description = "Calls a language model and returns the generated text."
    skills = ["text-generation", "summarization", "classification", "qa"]

    async def execute(self, task: Task) -> dict[str, Any]:
        prompt: str = task.inputs.get("prompt", "")
        system: str = task.inputs.get("system", "You are a helpful AI assistant.")
        model: str = task.inputs.get("model", DEFAULT_MODEL)
        temperature: float = float(task.inputs.get("temperature", 0.7))
        max_tokens: int = int(task.inputs.get("max_tokens", 1024))

        if not prompt:
            raise ValueError("LLMAgent requires 'prompt' in task inputs")

        api_key = task.inputs.get("api_key", DEFAULT_API_KEY)
        base_url = task.inputs.get("base_url", DEFAULT_BASE_URL)

        messages = [
            {"role": "system", "content": system},
            {"role": "user", "content": prompt},
        ]

        payload = {
            "model": model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }

        async with httpx.AsyncClient(timeout=task.timeout_seconds) as client:
            resp = await client.post(
                f"{base_url}/chat/completions",
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                },
                content=json.dumps(payload),
            )
            resp.raise_for_status()
            data = resp.json()

        choice = data["choices"][0]["message"]["content"]
        usage = data.get("usage", {})
        logger.info(f"LLM call complete — model={model}, tokens={usage}")

        return {"response": choice, "usage": usage, "model": model}
