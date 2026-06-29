"""
Agent Registry — discovers agent plugins at startup and resolves the right agent for each task.

Plugins are Python modules placed in any directory listed in AgentConfig.plugin_dirs.
Each module must contain exactly one subclass of BaseAgent.
"""

from __future__ import annotations

import importlib
import importlib.util
import inspect
from pathlib import Path
from typing import Type

from src.agents.base import BaseAgent, Task, TaskResult
from src.utils.config import AgentConfig
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


class AgentRegistry:
    def __init__(self, config: AgentConfig) -> None:
        self._config = config
        self._agents: dict[str, BaseAgent] = {}   # agent_type → instance

    async def discover(self) -> None:
        """Scan plugin directories and register every BaseAgent subclass found."""
        for plugin_dir in self._config.plugin_dirs:
            self._scan_directory(Path(plugin_dir))

        # Also register built-in agents (always available)
        self._register_builtins()

    def _scan_directory(self, directory: Path) -> None:
        if not directory.exists():
            logger.warning(f"Plugin directory not found: {directory}")
            return

        for py_file in directory.glob("*.py"):
            if py_file.name.startswith("_"):
                continue
            self._load_module(py_file)

    def _load_module(self, path: Path) -> None:
        module_name = f"plugins.{path.stem}"
        spec = importlib.util.spec_from_file_location(module_name, path)
        if spec is None:
            return
        module = importlib.util.module_from_spec(spec)
        try:
            spec.loader.exec_module(module)   # type: ignore[union-attr]
        except Exception as exc:
            logger.warning(f"Failed to load plugin {path}: {exc}")
            return

        for _name, obj in inspect.getmembers(module, inspect.isclass):
            if (
                issubclass(obj, BaseAgent)
                and obj is not BaseAgent
                and obj.agent_type
            ):
                self._register(obj())

    def _register_builtins(self) -> None:
        from src.agents.plugins.llm_agent import LLMAgent
        from src.agents.plugins.http_agent import HttpAgent
        from src.agents.plugins.transform_agent import TransformAgent
        from src.agents.plugins.condition_agent import ConditionAgent

        for agent_class in [LLMAgent, HttpAgent, TransformAgent, ConditionAgent]:
            self._register(agent_class())

    def _register(self, agent: BaseAgent) -> None:
        if not agent.agent_type:
            raise ValueError(f"{type(agent).__name__} must set agent_type")
        self._agents[agent.agent_type] = agent
        logger.info(f"Registered agent: {agent.agent_type}")

    def resolve(self, agent_type: str) -> BaseAgent:
        """Return the agent for the given type, or raise KeyError."""
        if agent_type not in self._agents:
            raise KeyError(f"No agent registered for type '{agent_type}'")
        return self._agents[agent_type]

    async def run_task(self, task: Task) -> TaskResult:
        agent = self.resolve(task.agent_type)
        return await agent.run(task)

    def count(self) -> int:
        return len(self._agents)

    def names(self) -> list[str]:
        return sorted(self._agents.keys())

    def all_info(self) -> list[dict]:
        return [a.info() for a in self._agents.values()]
