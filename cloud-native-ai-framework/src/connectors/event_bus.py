"""
Event Bus — pub/sub backbone for the framework.

Supports three backends selectable via config:
  - in-memory  (default, ideal for development and testing)
  - redis      (production single-node)
  - kafka      (production multi-node)

The interface is identical regardless of backend; swap via config.event_bus.backend.
"""

from __future__ import annotations

import asyncio
import json
from collections import defaultdict
from typing import Any, Callable, Awaitable

from src.utils.config import EventBusConfig
from src.utils.logger import setup_logger

logger = setup_logger(__name__)

Handler = Callable[[dict], Awaitable[None]]


class EventBus:
    def __init__(self, config: EventBusConfig) -> None:
        self._config = config
        self._backend = config.backend
        self._handlers: dict[str, list[Handler]] = defaultdict(list)
        self._redis = None
        self._kafka_producer = None

    async def connect(self) -> None:
        if self._backend == "redis":
            await self._connect_redis()
        elif self._backend == "kafka":
            await self._connect_kafka()
        else:
            logger.info("Event bus using in-memory backend")

    async def _connect_redis(self) -> None:
        try:
            import redis.asyncio as aioredis
            self._redis = aioredis.from_url(
                self._config.url,
                encoding="utf-8",
                decode_responses=True,
            )
            await self._redis.ping()
            logger.info(f"Event bus connected to Redis: {self._config.url}")
        except ImportError:
            logger.warning("redis package not installed; falling back to in-memory")
            self._backend = "in-memory"
        except Exception as exc:
            logger.warning(f"Redis connection failed ({exc}); falling back to in-memory")
            self._backend = "in-memory"

    async def _connect_kafka(self) -> None:
        try:
            from aiokafka import AIOKafkaProducer
            self._kafka_producer = AIOKafkaProducer(bootstrap_servers=self._config.url)
            await self._kafka_producer.start()
            logger.info(f"Event bus connected to Kafka: {self._config.url}")
        except ImportError:
            logger.warning("aiokafka not installed; falling back to in-memory")
            self._backend = "in-memory"
        except Exception as exc:
            logger.warning(f"Kafka connection failed ({exc}); falling back to in-memory")
            self._backend = "in-memory"

    async def publish(self, topic: str, payload: dict[str, Any]) -> None:
        message = json.dumps(payload)
        logger.info(f"Event bus publish → topic={topic}")

        if self._backend == "redis" and self._redis:
            await self._redis.publish(topic, message)
        elif self._backend == "kafka" and self._kafka_producer:
            await self._kafka_producer.send(topic, message.encode())
        else:
            # In-memory: call handlers directly
            for handler in self._handlers.get(topic, []):
                asyncio.create_task(handler(payload))

    async def subscribe(self, topic: str, handler: Handler) -> None:
        self._handlers[topic].append(handler)
        logger.info(f"Subscribed handler to topic '{topic}'")

        if self._backend == "redis" and self._redis:
            asyncio.create_task(self._redis_listen(topic, handler))

    async def _redis_listen(self, topic: str, handler: Handler) -> None:
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(topic)
        async for message in pubsub.listen():
            if message["type"] == "message":
                try:
                    payload = json.loads(message["data"])
                    await handler(payload)
                except Exception as exc:
                    logger.warning(f"Error in event handler for '{topic}': {exc}")

    async def disconnect(self) -> None:
        if self._redis:
            await self._redis.close()
        if self._kafka_producer:
            await self._kafka_producer.stop()
        logger.info("Event bus disconnected")
