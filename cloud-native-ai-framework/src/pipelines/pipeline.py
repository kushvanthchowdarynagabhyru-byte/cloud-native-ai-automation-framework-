"""
Pipeline models — data structures that define an automation workflow.

A Pipeline is a directed graph of Steps.
Each Step maps to an agent type and carries its inputs.
Steps can declare dependencies (run_after) to express ordering.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

import yaml


class TriggerType(str, Enum):
    MANUAL = "manual"
    SCHEDULE = "schedule"          # cron expression
    EVENT = "event"                # event-bus topic
    WEBHOOK = "webhook"            # HTTP POST to /webhooks/{pipeline_id}


@dataclass
class Trigger:
    type: TriggerType = TriggerType.MANUAL
    schedule: str | None = None    # cron, e.g. "0 9 * * 1-5"
    event_topic: str | None = None
    webhook_secret: str | None = None


@dataclass
class PipelineStep:
    name: str                        # unique within the pipeline
    agent_type: str                  # matches BaseAgent.agent_type
    inputs: dict[str, Any] = field(default_factory=dict)
    run_after: list[str] = field(default_factory=list)   # dependency names
    retry: int = 0                   # retries on failure
    skip_on_failure: bool = False    # continue pipeline if this step fails
    timeout_seconds: int | None = None

    @classmethod
    def from_dict(cls, d: dict) -> "PipelineStep":
        return cls(
            name=d["name"],
            agent_type=d["agent"],
            inputs=d.get("inputs", {}),
            run_after=d.get("run_after", []),
            retry=d.get("retry", 0),
            skip_on_failure=d.get("skip_on_failure", False),
            timeout_seconds=d.get("timeout_seconds"),
        )


@dataclass
class Pipeline:
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    name: str = ""
    description: str = ""
    trigger: Trigger = field(default_factory=Trigger)
    steps: list[PipelineStep] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    enabled: bool = True

    @classmethod
    def from_yaml(cls, path) -> "Pipeline":
        with open(path) as f:
            raw = yaml.safe_load(f)
        return cls.from_dict(raw)

    @classmethod
    def from_dict(cls, d: dict) -> "Pipeline":
        trigger_raw = d.get("trigger", {})
        trigger = Trigger(
            type=TriggerType(trigger_raw.get("type", "manual")),
            schedule=trigger_raw.get("schedule"),
            event_topic=trigger_raw.get("event_topic"),
            webhook_secret=trigger_raw.get("webhook_secret"),
        )
        return cls(
            id=d.get("id", str(uuid.uuid4())),
            name=d["name"],
            description=d.get("description", ""),
            trigger=trigger,
            steps=[PipelineStep.from_dict(s) for s in d.get("steps", [])],
            tags=d.get("tags", []),
            enabled=d.get("enabled", True),
        )

    def step_map(self) -> dict[str, PipelineStep]:
        return {s.name: s for s in self.steps}

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "trigger": {"type": self.trigger.type},
            "steps": [
                {
                    "name": s.name,
                    "agent": s.agent_type,
                    "inputs": s.inputs,
                    "run_after": s.run_after,
                }
                for s in self.steps
            ],
            "tags": self.tags,
            "enabled": self.enabled,
        }
