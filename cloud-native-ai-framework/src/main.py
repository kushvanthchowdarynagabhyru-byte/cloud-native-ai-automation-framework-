"""
Cloud-Native AI Automation Framework
Entry point — initializes the framework, registers agents, and starts the pipeline orchestrator.
"""

import asyncio
import logging
from pathlib import Path

from src.api.server import create_app
from src.agents.registry import AgentRegistry
from src.pipelines.orchestrator import PipelineOrchestrator
from src.connectors.event_bus import EventBus
from src.utils.config import FrameworkConfig
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


async def bootstrap(config: FrameworkConfig) -> None:
    """Initialize all framework components and start the runtime."""
    logger.info("Bootstrapping Cloud-Native AI Automation Framework v1.0")

    # Core infrastructure
    event_bus = EventBus(config.event_bus)
    await event_bus.connect()
    logger.info("Event bus connected")

    # Agent registry — discovers and registers all agent plugins
    registry = AgentRegistry(config.agents)
    await registry.discover()
    logger.info(f"Registered {registry.count()} agents: {registry.names()}")

    # Pipeline orchestrator — runs automation workflows
    orchestrator = PipelineOrchestrator(
        registry=registry,
        event_bus=event_bus,
        config=config.pipelines,
    )
    await orchestrator.load_pipelines(config.pipeline_dir)
    logger.info(f"Loaded {orchestrator.pipeline_count()} pipelines")

    # REST + WebSocket API
    app = create_app(orchestrator=orchestrator, registry=registry, config=config.api)

    return app, orchestrator, event_bus


async def main() -> None:
    config = FrameworkConfig.from_file(Path("config/framework.yaml"))
    app, orchestrator, event_bus = await bootstrap(config)

    try:
        import uvicorn
        server = uvicorn.Server(
            uvicorn.Config(
                app,
                host=config.api.host,
                port=config.api.port,
                log_level="info",
            )
        )
        await asyncio.gather(
            server.serve(),
            orchestrator.run_forever(),
        )
    finally:
        await event_bus.disconnect()
        logger.info("Framework shut down cleanly")


if __name__ == "__main__":
    asyncio.run(main())
