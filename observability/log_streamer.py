"""
Log streamer: publishes job logs to Redis pub/sub and stores history for replay.
Consumers subscribe to channel logs:{job_id} for real-time streaming.
"""
import asyncio, json, logging
from datetime import datetime, timezone
from typing import AsyncIterator

logger = logging.getLogger(__name__)


class LogStreamer:
    CHANNEL_PREFIX = "logs"
    HISTORY_PREFIX = "logs_history"
    HISTORY_TTL = 3600  # 1 hour

    def __init__(self, redis_client):
        self.redis = redis_client

    async def publish(self, job_id: str, stream: str, line: str) -> None:
        """Publish a log line to both real-time channel and history."""
        msg = json.dumps({
            "ts": datetime.now(timezone.utc).isoformat(),
            "stream": stream,
            "line": line,
        })
        channel = f"{self.CHANNEL_PREFIX}:{job_id}"
        history_key = f"{self.HISTORY_PREFIX}:{job_id}"

        async with asyncio.TaskGroup() as tg:
            tg.create_task(self.redis.publish(channel, msg))
            tg.create_task(self.redis.rpush(history_key, msg))

        await self.redis.expire(history_key, self.HISTORY_TTL)

    async def get_history(self, job_id: str) -> list[str]:
        """Return all stored log lines for a job (for late subscribers)."""
        key = f"{self.HISTORY_PREFIX}:{job_id}"
        return await self.redis.lrange(key, 0, -1)

    async def subscribe(self, job_id: str) -> AsyncIterator[str]:
        """Async generator that yields log lines from the pub/sub channel."""
        channel = f"{self.CHANNEL_PREFIX}:{job_id}"
        pubsub = self.redis.pubsub()
        await pubsub.subscribe(channel)
        try:
            async for message in pubsub.listen():
                if message["type"] == "message":
                    yield message["data"].decode() if isinstance(message["data"], bytes) else message["data"]
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.close()

    async def publish_terminal(self, job_id: str, status: str, exit_code: int = None) -> None:
        """Publish a terminal event so WebSocket subscribers know to close."""
        msg = json.dumps({
            "ts": datetime.now(timezone.utc).isoformat(),
            "stream": "system",
            "line": f"[sandbox] Job {status}" + (f" (exit code: {exit_code})" if exit_code is not None else ""),
            "terminal": True,
            "status": status,
        })
        channel = f"{self.CHANNEL_PREFIX}:{job_id}"
        await self.redis.publish(channel, msg)
