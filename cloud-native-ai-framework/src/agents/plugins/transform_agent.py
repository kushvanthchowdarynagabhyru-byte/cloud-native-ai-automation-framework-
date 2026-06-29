"""
Transform Agent — maps, filters, and reshapes data using JMESPath expressions or Python snippets.

Inputs:
    data       (any)   Data to transform (usually output from a previous step)
    expression (str)   JMESPath expression (e.g. "items[?status=='active'].name")
    template   (str, optional) Python f-string template applied to each item in a list

Outputs:
    result     Transformed data
"""

from __future__ import annotations

from typing import Any

from src.agents.base import BaseAgent, Task
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


class TransformAgent(BaseAgent):
    agent_type = "transform"
    description = "Reshapes and filters data using JMESPath or simple template expressions."
    skills = ["transform", "filter", "map", "reshape"]

    async def execute(self, task: Task) -> dict[str, Any]:
        data = task.inputs.get("data", task.context)
        expression: str | None = task.inputs.get("expression")
        template: str | None = task.inputs.get("template")

        result = data

        if expression:
            try:
                import jmespath  # type: ignore[import]
                result = jmespath.search(expression, data)
            except ImportError:
                # Fallback: simple key access for dot-notation paths
                for key in expression.split("."):
                    if isinstance(result, dict):
                        result = result.get(key)

        if template and isinstance(result, list):
            result = [template.format(**item) if isinstance(item, dict) else template.format(value=item) for item in result]

        logger.info(f"Transform complete — expression='{expression}', output_type={type(result).__name__}")
        return {"result": result}
