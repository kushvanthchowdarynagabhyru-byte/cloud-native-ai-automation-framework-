"""
Condition Agent — evaluates a boolean expression against the pipeline context.
Used to drive conditional branching in pipelines.

Inputs:
    expression  (str)  Python boolean expression evaluated against `ctx` (the pipeline context)
                       Example: "ctx['http']['status_code'] == 200"
    on_true     (str)  Step name to jump to if true  (optional)
    on_false    (str)  Step name to jump to if false (optional)

Outputs:
    passed     (bool)  Result of the evaluation
    next_step  (str | None)  Which step to run next
"""

from __future__ import annotations

from typing import Any

from src.agents.base import BaseAgent, Task
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


class ConditionAgent(BaseAgent):
    agent_type = "condition"
    description = "Evaluates a boolean expression and routes the pipeline to the next step."
    skills = ["condition", "branch", "gate"]

    async def execute(self, task: Task) -> dict[str, Any]:
        expression: str = task.inputs["expression"]
        on_true: str | None = task.inputs.get("on_true")
        on_false: str | None = task.inputs.get("on_false")

        ctx = task.context   # exposes previous step outputs to the expression

        try:
            passed = bool(eval(expression, {"__builtins__": {}}, {"ctx": ctx}))  # noqa: S307
        except Exception as exc:
            raise RuntimeError(f"ConditionAgent: expression failed — {exc}") from exc

        next_step = on_true if passed else on_false
        logger.info(f"Condition '{expression}' → {passed} → next_step={next_step!r}")

        return {"passed": passed, "next_step": next_step}
