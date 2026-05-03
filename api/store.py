from __future__ import annotations

import json
from datetime import datetime
from enum import Enum
from typing import Any, Optional

from redis.asyncio import Redis

from models import Job, JobStatus


_DATETIME_FIELDS = {"created_at", "started_at", "completed_at"}
_JOB_TTL_SECONDS = 86400 * 7  # 7 days


class JobStore:
    def __init__(self, redis_client: Redis) -> None:
        self._redis = redis_client

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _job_key(job_id: str) -> str:
        return f"job:{job_id}"

    @staticmethod
    def _log_history_key(job_id: str) -> str:
        return f"logs:{job_id}:history"

    @staticmethod
    def _log_channel(job_id: str) -> str:
        return f"logs:{job_id}"

    @staticmethod
    def _serialize_value(value: Any) -> str:
        """Convert a Python value to a Redis-storable string."""
        if value is None:
            return ""
        if isinstance(value, datetime):
            return value.isoformat()
        if isinstance(value, (dict, list)):
            return json.dumps(value)
        if isinstance(value, Enum):
            return value.value
        return str(value)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def save_job(self, job: Job) -> None:
        """Persist a Job as a Redis hash and set a TTL on it."""
        key = self._job_key(str(job.id))

        raw = job.model_dump()

        # Flatten nested objects that cannot be stored directly in a hash
        flat: dict[str, str] = {}
        for field, value in raw.items():
            if field == "payload":
                flat["payload"] = json.dumps(
                    {
                        "type": value["type"],
                        "code": value["code"],
                        "env": value["env"],
                        "resources": value["resources"],
                    }
                )
            else:
                flat[field] = self._serialize_value(value)

        await self._redis.hset(key, mapping=flat)  # type: ignore[arg-type]
        await self._redis.expire(key, _JOB_TTL_SECONDS)

    async def get_job(self, job_id: str) -> Optional[Job]:
        """Reconstruct a Job from its Redis hash. Returns None if not found."""
        key = self._job_key(job_id)
        data: dict[bytes, bytes] = await self._redis.hgetall(key)

        if not data:
            return None

        # Decode bytes → str
        decoded: dict[str, str] = {
            k.decode() if isinstance(k, bytes) else k: v.decode() if isinstance(v, bytes) else v
            for k, v in data.items()
        }

        # Re-hydrate datetime fields
        def _parse_dt(raw: str) -> Optional[datetime]:
            if not raw:
                return None
            return datetime.fromisoformat(raw)

        # Re-hydrate payload
        payload_raw = json.loads(decoded["payload"])

        # Re-hydrate optional int fields
        exit_code_raw = decoded.get("exit_code", "")
        exit_code = int(exit_code_raw) if exit_code_raw else None

        return Job(
            id=decoded["id"],
            user_id=decoded["user_id"],
            priority=decoded["priority"],
            payload=payload_raw,
            status=decoded["status"],
            created_at=_parse_dt(decoded["created_at"]),  # type: ignore[arg-type]
            started_at=_parse_dt(decoded.get("started_at", "")),
            completed_at=_parse_dt(decoded.get("completed_at", "")),
            exit_code=exit_code,
            error=decoded.get("error") or None,
            artifacts_url=decoded.get("artifacts_url") or None,
            executor_id=decoded.get("executor_id") or None,
        )

    async def update_job(self, job_id: str, **fields: Any) -> None:
        """Perform a partial update on a job hash.

        Accepts keyword arguments whose names correspond to Job field names.
        datetime values are automatically serialised to ISO strings.
        """
        key = self._job_key(job_id)

        flat: dict[str, str] = {}
        for field, value in fields.items():
            flat[field] = self._serialize_value(value)

        if flat:
            await self._redis.hset(key, mapping=flat)  # type: ignore[arg-type]
            # Refresh TTL on every update so active jobs don't expire mid-run
            await self._redis.expire(key, _JOB_TTL_SECONDS)

    async def append_log(self, job_id: str, line: str) -> None:
        """Append *line* to the persistent log history AND publish it to the
        pub/sub channel so connected WebSocket clients receive it in real time.
        """
        history_key = self._log_history_key(job_id)
        channel = self._log_channel(job_id)

        await self._redis.rpush(history_key, line)  # type: ignore[misc]
        await self._redis.expire(history_key, _JOB_TTL_SECONDS)
        await self._redis.publish(channel, line)

    async def get_log_history(self, job_id: str) -> list[str]:
        """Return all stored log lines for *job_id* in insertion order."""
        history_key = self._log_history_key(job_id)
        raw: list[bytes] = await self._redis.lrange(history_key, 0, -1)
        return [line.decode() if isinstance(line, bytes) else line for line in raw]
