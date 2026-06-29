"""
Configuration — loads and validates all framework settings from YAML + environment variables.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass
class EventBusConfig:
    backend: str = "redis"          # redis | kafka | in-memory
    url: str = "redis://localhost:6379"
    max_retries: int = 3
    retry_delay_ms: int = 500


@dataclass
class AgentConfig:
    plugin_dirs: list[str] = field(default_factory=lambda: ["src/agents/plugins"])
    timeout_seconds: int = 60
    max_concurrency: int = 10


@dataclass
class PipelineConfig:
    max_parallel_steps: int = 4
    step_timeout_seconds: int = 120
    retry_on_failure: bool = True
    max_retries: int = 2


@dataclass
class ApiConfig:
    host: str = "0.0.0.0"
    port: int = 8080
    cors_origins: list[str] = field(default_factory=lambda: ["*"])
    auth_enabled: bool = True
    jwt_secret: str = ""


@dataclass
class FrameworkConfig:
    event_bus: EventBusConfig = field(default_factory=EventBusConfig)
    agents: AgentConfig = field(default_factory=AgentConfig)
    pipelines: PipelineConfig = field(default_factory=PipelineConfig)
    api: ApiConfig = field(default_factory=ApiConfig)
    pipeline_dir: Path = Path("config/pipelines")
    log_level: str = "INFO"

    @classmethod
    def from_file(cls, path: Path) -> "FrameworkConfig":
        raw: dict[str, Any] = {}
        if path.exists():
            with path.open() as f:
                raw = yaml.safe_load(f) or {}

        # Environment variables override file values
        _apply_env_overrides(raw)

        return cls(
            event_bus=EventBusConfig(**raw.get("event_bus", {})),
            agents=AgentConfig(**raw.get("agents", {})),
            pipelines=PipelineConfig(**raw.get("pipelines", {})),
            api=ApiConfig(
                jwt_secret=os.getenv("JWT_SECRET", raw.get("api", {}).get("jwt_secret", "")),
                **{k: v for k, v in raw.get("api", {}).items() if k != "jwt_secret"},
            ),
            pipeline_dir=Path(raw.get("pipeline_dir", "config/pipelines")),
            log_level=os.getenv("LOG_LEVEL", raw.get("log_level", "INFO")),
        )


def _apply_env_overrides(raw: dict) -> None:
    """Override config values from environment variables (e.g. EVENT_BUS__URL)."""
    for key, value in os.environ.items():
        parts = key.lower().split("__")
        if len(parts) == 2:
            section, param = parts
            if section in raw and isinstance(raw[section], dict):
                raw[section][param] = value
