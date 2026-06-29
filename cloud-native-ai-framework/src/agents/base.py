"""
Agent base — every AI agent in the framework inherits from BaseAgent.

Agents are stateless workers that receive a Task, run their logic, and return a TaskResult.
They declare their capabilities (skills) so the orchestrator can route work to the right agent.
"""

from __future__ import annotations

import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class Task:
    """A unit of work handed to an agent."""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = ""
    agent_type: str = ""          # matches BaseAgent.agent_type
    inputs: dict[str, Any] = field(default_factory=dict)
    context: dict[str, Any] = field(default_factory=dict)   # outputs from earlier steps
    created_at: float = field(default_factory=time.time)
    timeout_seconds: int = 60


@dataclass
class TaskResult:
    task_id: str
    status: TaskStatus
    outputs: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    duration_ms: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def succeeded(self) -> bool:
        return self.status == TaskStatus.SUCCESS

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "status": self.status,
            "outputs": self.outputs,
            "error": self.error,
            "duration_ms": round(self.duration_ms, 2),
            "metadata": self.metadata,
        }


class BaseAgent(ABC):
    """
    Abstract base for all framework agents.

    Subclasses must set `agent_type` (unique string identifier) and implement `execute()`.
    """

    agent_type: str = ""           # override in every subclass
    description: str = ""
    skills: list[str] = []         # capabilities this agent offers

    async def run(self, task: Task) -> TaskResult:
        """Entry point — wraps execute() with timing and error handling."""
        start = time.perf_counter()
        try:
            outputs = await self.execute(task)
            duration_ms = (time.perf_counter() - start) * 1000
            return TaskResult(
                task_id=task.id,
                status=TaskStatus.SUCCESS,
                outputs=outputs,
                duration_ms=duration_ms,
            )
        except Exception as exc:
            duration_ms = (time.perf_counter() - start) * 1000
            return TaskResult(
                task_id=task.id,
                status=TaskStatus.FAILED,
                error=str(exc),
                duration_ms=duration_ms,
            )

    @abstractmethod
    async def execute(self, task: Task) -> dict[str, Any]:
        """
        Core agent logic. Receives the task, returns output dict.
        Raise any exception to mark the task as FAILED.
        """
        ...

    def info(self) -> dict:
        return {
            "type": self.agent_type,
            "description": self.description,
            "skills": self.skills,
        }
