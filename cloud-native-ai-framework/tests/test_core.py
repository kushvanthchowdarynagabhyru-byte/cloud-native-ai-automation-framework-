"""
Tests — core agent, pipeline, and orchestrator unit tests.

Run with: pytest tests/ -v
"""

import asyncio
import pytest

from src.agents.base import BaseAgent, Task, TaskResult, TaskStatus
from src.agents.plugins.transform_agent import TransformAgent
from src.agents.plugins.condition_agent import ConditionAgent
from src.agents.registry import AgentRegistry
from src.pipelines.pipeline import Pipeline
from src.pipelines.orchestrator import PipelineOrchestrator, RunStatus
from src.connectors.event_bus import EventBus
from src.utils.config import AgentConfig, EventBusConfig, PipelineConfig


# ── Helpers ────────────────────────────────────────────────────────────────────

class EchoAgent(BaseAgent):
    """Test agent — echoes its inputs as outputs."""
    agent_type = "echo"
    description = "Returns inputs unchanged."
    skills = ["test"]

    async def execute(self, task: Task) -> dict:
        return {**task.inputs, "echoed": True}


class FailAgent(BaseAgent):
    """Test agent — always raises."""
    agent_type = "fail"

    async def execute(self, task: Task) -> dict:
        raise RuntimeError("Intentional failure")


def make_orchestrator() -> PipelineOrchestrator:
    config = AgentConfig(plugin_dirs=[])
    registry = AgentRegistry(config)
    registry._agents = {
        "echo": EchoAgent(),
        "fail": FailAgent(),
        "transform": TransformAgent(),
        "condition": ConditionAgent(),
    }
    event_bus_config = EventBusConfig(backend="in-memory")
    event_bus = EventBus(event_bus_config)
    orchestrator = PipelineOrchestrator(
        registry=registry,
        event_bus=event_bus,
        config=PipelineConfig(),
    )
    return orchestrator


# ── Agent tests ────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_echo_agent_success():
    agent = EchoAgent()
    task = Task(name="t", agent_type="echo", inputs={"value": 42})
    result = await agent.run(task)
    assert result.status == TaskStatus.SUCCESS
    assert result.outputs["value"] == 42
    assert result.outputs["echoed"] is True


@pytest.mark.asyncio
async def test_fail_agent_captures_error():
    agent = FailAgent()
    task = Task(name="t", agent_type="fail")
    result = await agent.run(task)
    assert result.status == TaskStatus.FAILED
    assert "Intentional failure" in result.error


@pytest.mark.asyncio
async def test_transform_agent_jmespath():
    agent = TransformAgent()
    task = Task(
        name="t",
        agent_type="transform",
        inputs={
            "data": {"items": [{"name": "a", "active": True}, {"name": "b", "active": False}]},
            "expression": "items",
        },
    )
    result = await agent.run(task)
    assert result.succeeded
    assert len(result.outputs["result"]) == 2


@pytest.mark.asyncio
async def test_condition_agent_true():
    agent = ConditionAgent()
    task = Task(
        name="t",
        agent_type="condition",
        inputs={"expression": "ctx['count'] > 5", "on_true": "step_a", "on_false": "step_b"},
        context={"count": 10},
    )
    result = await agent.run(task)
    assert result.succeeded
    assert result.outputs["passed"] is True
    assert result.outputs["next_step"] == "step_a"


@pytest.mark.asyncio
async def test_condition_agent_false():
    agent = ConditionAgent()
    task = Task(
        name="t",
        agent_type="condition",
        inputs={"expression": "ctx['count'] > 5", "on_true": "step_a", "on_false": "step_b"},
        context={"count": 2},
    )
    result = await agent.run(task)
    assert result.outputs["passed"] is False
    assert result.outputs["next_step"] == "step_b"


# ── Pipeline tests ─────────────────────────────────────────────────────────────

def make_pipeline(steps_raw: list[dict]) -> Pipeline:
    return Pipeline.from_dict({
        "name": "test-pipeline",
        "steps": steps_raw,
    })


@pytest.mark.asyncio
async def test_pipeline_single_step_success():
    orchestrator = make_orchestrator()
    pipeline = make_pipeline([
        {"name": "step1", "agent": "echo", "inputs": {"msg": "hello"}},
    ])
    orchestrator.register_pipeline(pipeline)
    run = await orchestrator.trigger(pipeline.id, {})

    # Wait for async execution
    await asyncio.sleep(0.1)
    run = orchestrator.get_run(run.id)
    assert run.status == RunStatus.SUCCESS
    assert run.step_runs["step1"].result.outputs["msg"] == "hello"


@pytest.mark.asyncio
async def test_pipeline_sequential_steps():
    orchestrator = make_orchestrator()
    pipeline = make_pipeline([
        {"name": "step1", "agent": "echo", "inputs": {"x": 1}},
        {"name": "step2", "agent": "echo", "inputs": {"x": 2}, "run_after": ["step1"]},
    ])
    orchestrator.register_pipeline(pipeline)
    run = await orchestrator.trigger(pipeline.id)
    await asyncio.sleep(0.15)
    run = orchestrator.get_run(run.id)
    assert run.status == RunStatus.SUCCESS
    assert "step1" in run.step_runs
    assert "step2" in run.step_runs


@pytest.mark.asyncio
async def test_pipeline_fails_on_step_failure():
    orchestrator = make_orchestrator()
    pipeline = make_pipeline([
        {"name": "bad_step", "agent": "fail"},
    ])
    orchestrator.register_pipeline(pipeline)
    run = await orchestrator.trigger(pipeline.id)
    await asyncio.sleep(0.1)
    run = orchestrator.get_run(run.id)
    assert run.status == RunStatus.FAILED


@pytest.mark.asyncio
async def test_pipeline_skip_on_failure():
    orchestrator = make_orchestrator()
    pipeline = make_pipeline([
        {"name": "bad_step", "agent": "fail", "skip_on_failure": True},
        {"name": "ok_step", "agent": "echo", "inputs": {"v": 99}, "run_after": ["bad_step"]},
    ])
    orchestrator.register_pipeline(pipeline)
    run = await orchestrator.trigger(pipeline.id)
    await asyncio.sleep(0.15)
    run = orchestrator.get_run(run.id)
    assert run.status == RunStatus.SUCCESS   # pipeline continues despite bad_step


# ── Registry tests ─────────────────────────────────────────────────────────────

def test_registry_resolve_agent():
    registry = AgentRegistry(AgentConfig(plugin_dirs=[]))
    registry._agents = {"echo": EchoAgent()}
    agent = registry.resolve("echo")
    assert isinstance(agent, EchoAgent)


def test_registry_missing_agent_raises():
    registry = AgentRegistry(AgentConfig(plugin_dirs=[]))
    with pytest.raises(KeyError):
        registry.resolve("does-not-exist")
