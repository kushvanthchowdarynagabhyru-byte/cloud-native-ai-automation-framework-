"""
Pipeline Orchestrator — the core runtime.

Responsibilities:
  - Load pipeline definitions from YAML files
  - Accept pipeline runs (manual trigger, event, webhook, schedule)
  - Execute steps in dependency order (respects run_after, parallelises independent steps)
  - Track run state and emit events on completion
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

from src.agents.base import Task, TaskResult, TaskStatus
from src.agents.registry import AgentRegistry
from src.connectors.event_bus import EventBus
from src.pipelines.pipeline import Pipeline, PipelineStep
from src.utils.config import PipelineConfig
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


class RunStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass
class StepRun:
    step_name: str
    result: TaskResult | None = None
    attempts: int = 0


@dataclass
class PipelineRun:
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    pipeline_id: str = ""
    pipeline_name: str = ""
    status: RunStatus = RunStatus.PENDING
    trigger_inputs: dict[str, Any] = field(default_factory=dict)
    step_runs: dict[str, StepRun] = field(default_factory=dict)
    started_at: float = field(default_factory=time.time)
    finished_at: float | None = None
    error: str | None = None

    def duration_ms(self) -> float:
        end = self.finished_at or time.time()
        return (end - self.started_at) * 1000

    def to_dict(self) -> dict:
        steps_out = {}
        for name, sr in self.step_runs.items():
            steps_out[name] = {
                "attempts": sr.attempts,
                "result": sr.result.to_dict() if sr.result else None,
            }
        return {
            "id": self.id,
            "pipeline_id": self.pipeline_id,
            "pipeline_name": self.pipeline_name,
            "status": self.status,
            "duration_ms": round(self.duration_ms(), 1),
            "steps": steps_out,
            "error": self.error,
        }


class PipelineOrchestrator:
    def __init__(
        self,
        registry: AgentRegistry,
        event_bus: EventBus,
        config: PipelineConfig,
    ) -> None:
        self._registry = registry
        self._event_bus = event_bus
        self._config = config
        self._pipelines: dict[str, Pipeline] = {}
        self._runs: dict[str, PipelineRun] = {}

    async def load_pipelines(self, directory: Path) -> None:
        if not directory.exists():
            logger.warning(f"Pipeline directory not found: {directory}")
            return
        for yaml_file in directory.glob("*.yaml"):
            try:
                pipeline = Pipeline.from_yaml(yaml_file)
                self._pipelines[pipeline.id] = pipeline
                logger.info(f"Loaded pipeline: {pipeline.name} ({pipeline.id})")
            except Exception as exc:
                logger.warning(f"Failed to load {yaml_file}: {exc}")

    def register_pipeline(self, pipeline: Pipeline) -> None:
        self._pipelines[pipeline.id] = pipeline

    def get_pipeline(self, pipeline_id: str) -> Pipeline:
        if pipeline_id not in self._pipelines:
            raise KeyError(f"Pipeline not found: {pipeline_id}")
        return self._pipelines[pipeline_id]

    def get_run(self, run_id: str) -> PipelineRun:
        if run_id not in self._runs:
            raise KeyError(f"Run not found: {run_id}")
        return self._runs[run_id]

    def list_pipelines(self) -> list[dict]:
        return [p.to_dict() for p in self._pipelines.values()]

    def list_runs(self, pipeline_id: str | None = None) -> list[dict]:
        runs = self._runs.values()
        if pipeline_id:
            runs = [r for r in runs if r.pipeline_id == pipeline_id]
        return [r.to_dict() for r in runs]

    def pipeline_count(self) -> int:
        return len(self._pipelines)

    async def trigger(self, pipeline_id: str, inputs: dict | None = None) -> PipelineRun:
        """Start a pipeline run asynchronously and return the run object immediately."""
        pipeline = self.get_pipeline(pipeline_id)
        run = PipelineRun(
            pipeline_id=pipeline.id,
            pipeline_name=pipeline.name,
            trigger_inputs=inputs or {},
        )
        self._runs[run.id] = run
        asyncio.create_task(self._execute(pipeline, run))
        return run

    async def _execute(self, pipeline: Pipeline, run: PipelineRun) -> None:
        run.status = RunStatus.RUNNING
        logger.info(f"Pipeline '{pipeline.name}' run {run.id} started")

        step_map = pipeline.step_map()
        completed: set[str] = set()
        context: dict[str, Any] = {**run.trigger_inputs}

        # Topologically execute steps, parallelising independent ones
        remaining = list(pipeline.steps)

        while remaining:
            # Find steps whose dependencies are all complete
            ready = [
                s for s in remaining
                if all(dep in completed for dep in s.run_after)
            ]
            if not ready:
                run.status = RunStatus.FAILED
                run.error = "Deadlock: unresolvable step dependencies"
                run.finished_at = time.time()
                return

            # Run ready steps in parallel (up to max_parallel_steps)
            batch = ready[: self._config.max_parallel_steps]
            results = await asyncio.gather(
                *[self._run_step(step, context, run) for step in batch],
                return_exceptions=True,
            )

            for step, result in zip(batch, results):
                remaining.remove(step)
                if isinstance(result, Exception):
                    if not step.skip_on_failure:
                        run.status = RunStatus.FAILED
                        run.error = str(result)
                        run.finished_at = time.time()
                        await self._emit_event("pipeline.failed", run)
                        return
                    completed.add(step.name)
                elif isinstance(result, TaskResult) and not result.succeeded:
                    if not step.skip_on_failure:
                        run.status = RunStatus.FAILED
                        run.error = result.error
                        run.finished_at = time.time()
                        await self._emit_event("pipeline.failed", run)
                        return
                    completed.add(step.name)
                else:
                    completed.add(step.name)
                    context[step.name] = result.outputs  # expose outputs to later steps

        run.status = RunStatus.SUCCESS
        run.finished_at = time.time()
        logger.info(f"Pipeline '{pipeline.name}' run {run.id} succeeded in {run.duration_ms():.0f}ms")
        await self._emit_event("pipeline.succeeded", run)

    async def _run_step(
        self,
        step: PipelineStep,
        context: dict[str, Any],
        run: PipelineRun,
    ) -> TaskResult:
        step_run = StepRun(step_name=step.name)
        run.step_runs[step.name] = step_run

        max_attempts = step.retry + 1
        for attempt in range(1, max_attempts + 1):
            step_run.attempts = attempt
            task = Task(
                name=step.name,
                agent_type=step.agent_type,
                inputs=step.inputs,
                context=context,
                timeout_seconds=step.timeout_seconds or self._config.step_timeout_seconds,
            )
            result = await self._registry.run_task(task)
            step_run.result = result

            if result.succeeded:
                logger.info(f"Step '{step.name}' succeeded (attempt {attempt})")
                return result

            logger.warning(f"Step '{step.name}' failed (attempt {attempt}): {result.error}")
            if attempt < max_attempts:
                await asyncio.sleep(0.5 * attempt)

        return step_run.result  # final failure

    async def _emit_event(self, topic: str, run: PipelineRun) -> None:
        try:
            await self._event_bus.publish(topic, run.to_dict())
        except Exception as exc:
            logger.warning(f"Event emit failed for topic '{topic}': {exc}")

    async def run_forever(self) -> None:
        """Keep the orchestrator alive (event-driven triggers are handled here)."""
        logger.info("Orchestrator running")
        await self._event_bus.subscribe("pipeline.trigger", self._handle_trigger_event)
        while True:
            await asyncio.sleep(1)

    async def _handle_trigger_event(self, message: dict) -> None:
        pipeline_id = message.get("pipeline_id")
        inputs = message.get("inputs", {})
        if pipeline_id:
            await self.trigger(pipeline_id, inputs)
