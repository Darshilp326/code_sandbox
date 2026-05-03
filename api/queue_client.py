from __future__ import annotations

import asyncio
import functools
from typing import Any

import boto3

from config import Settings
from models import Job, JobPriority


class QueueClient:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

        boto_kwargs: dict[str, Any] = {
            "region_name": settings.AWS_REGION,
        }
        if settings.AWS_ENDPOINT_URL:
            boto_kwargs["endpoint_url"] = settings.AWS_ENDPOINT_URL

        self._sqs = boto3.client("sqs", **boto_kwargs)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _queue_url_for_job(self, job: Job) -> str:
        priority = job.priority
        if priority == JobPriority.HIGH or priority == "high":
            return self._settings.SQS_HIGH_QUEUE_URL
        return self._settings.SQS_STANDARD_QUEUE_URL

    async def _run_sync(self, fn, *args, **kwargs):
        """Run a synchronous boto3 call in a thread-pool executor so we don't
        block the event loop."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, functools.partial(fn, *args, **kwargs))

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def enqueue(self, job: Job) -> str:
        """Send *job* to the appropriate SQS queue.

        Returns the SQS MessageId.
        """
        queue_url = self._queue_url_for_job(job)

        response = await self._run_sync(
            self._sqs.send_message,
            QueueUrl=queue_url,
            MessageBody=job.model_dump_json(),
            MessageAttributes={
                "user_id": {
                    "StringValue": job.user_id,
                    "DataType": "String",
                }
            },
        )

        return response["MessageId"]

    async def delete_message(self, queue_url: str, receipt_handle: str) -> None:
        """Delete a message from SQS after it has been successfully processed."""
        await self._run_sync(
            self._sqs.delete_message,
            QueueUrl=queue_url,
            ReceiptHandle=receipt_handle,
        )

    async def receive_messages(
        self,
        queue_url: str,
        max_messages: int = 1,
        wait_seconds: int = 20,
    ) -> list[dict]:
        """Long-poll SQS for up to *max_messages* messages.

        Returns a (possibly empty) list of raw SQS message dicts, each
        containing at minimum ``Body`` and ``ReceiptHandle`` keys.
        """
        response = await self._run_sync(
            self._sqs.receive_message,
            QueueUrl=queue_url,
            MaxNumberOfMessages=max_messages,
            WaitTimeSeconds=wait_seconds,
            MessageAttributeNames=["All"],
            AttributeNames=["All"],
        )

        return response.get("Messages", [])
