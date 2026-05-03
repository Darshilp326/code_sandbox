import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Optional

from executor.base import BaseExecutor
from observability.health_checker import HealthChecker
from worker.rate_limiter import RateLimiter

logger = logging.getLogger(__name__)

# Extra buffer added on top of the job's own timeout before the worker
# forcefully cancels the asyncio task (gives executor time to clean up).
_TASK_TIMEOUT_BUFFER = 30


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class JobConsumer:
    """Polls SQS queues (high-priority first, then standard) and dispatches
    jobs to the configured executor.

    Concurrency is bounded by a semaphore (``max_concurrent_jobs``).
    Per-user rate limits are enforced via a Redis token-bucket.
    """

    def __init__(
        self,
        sqs_client,
        redis_client,
        executor: BaseExecutor,
        high_queue_url: str,
        standard_queue_url: str,
        max_concurrent_jobs: int = 10,
        startup_deadline_seconds: float = 60.0,
    ):
        self.sqs = sqs_client
        self.redis = redis_client
        self.executor = executor
        self.high_queue_url = high_queue_url
        self.standard_queue_url = standard_queue_url

        self.rate_limiter = RateLimiter(redis_client)
        self.semaphore = asyncio.Semaphore(max_concurrent_jobs)
        self.health_checker = HealthChecker(check_interval_seconds=5.0)
        self.startup_deadline_seconds = startup_deadline_seconds

        # receipt_handle -> asyncio.Task for active jobs
        self._running_jobs: dict[str, asyncio.Task] = {}
        self._shutdown = False

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Run the main polling loop. Blocks until shutdown() is called."""
        logger.info("JobConsumer started — polling SQS queues")
        while not self._shutdown:
            message, queue_url = await self._poll_queues()
            if message is None:
                # Both queues were empty; yield to the event loop briefly.
                await asyncio.sleep(0.1)
                continue

            receipt_handle = message.get("ReceiptHandle", "")
            task = asyncio.create_task(
                self._process_message(message, queue_url),
                name=f"job-{receipt_handle[:12]}",
            )
            self._running_jobs[receipt_handle] = task
            # Remove from tracking dict when done.
            task.add_done_callback(
                lambda t, rh=receipt_handle: self._running_jobs.pop(rh, None)
            )

    async def shutdown(self) -> None:
        """Cancel all running job tasks and wait for them to finish."""
        logger.info(
            "JobConsumer shutting down — cancelling %d in-flight tasks",
            len(self._running_jobs),
        )
        self._shutdown = True
        tasks = list(self._running_jobs.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self.health_checker.shutdown()
        logger.info("JobConsumer shutdown complete")

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    async def _poll_queues(self) -> tuple[Optional[dict], Optional[str]]:
        """Try high-priority queue first, then standard. Returns (message, queue_url)."""
        loop = asyncio.get_event_loop()

        for queue_url in (self.high_queue_url, self.standard_queue_url):
            try:
                response = await loop.run_in_executor(
                    None,
                    lambda url=queue_url: self.sqs.receive_message(
                        QueueUrl=url,
                        MaxNumberOfMessages=1,
                        WaitTimeSeconds=1,  # short-poll with 1s wait
                    ),
                )
                messages = response.get("Messages", [])
                if messages:
                    return messages[0], queue_url
            except Exception as exc:
                logger.error("Error polling queue %s: %s", queue_url, exc)

        return None, None

    async def _process_message(self, message: dict, queue_url: str) -> None:
        """Full lifecycle handler for a single SQS message."""
        receipt_handle = message.get("ReceiptHandle", "")
        body_str = message.get("Body", "{}")

        try:
            job = self._parse_job(body_str)
        except Exception as exc:
            logger.error(
                "Failed to parse job from message %s: %s", receipt_handle[:12], exc
            )
            # Dead-letter it by not extending visibility — let SQS handle redrive.
            return

        # ----------------------------------------------------------------
        # Rate limit check
        # ----------------------------------------------------------------
        allowed, remaining = await self.rate_limiter.check_and_consume(job.user_id)
        if not allowed:
            logger.info(
                "Rate limit hit for user %s (job %s) — extending visibility",
                job.user_id,
                job.id,
            )
            await self._extend_visibility(queue_url, receipt_handle, delay=30)
            return

        # ----------------------------------------------------------------
        # Concurrency gate
        # ----------------------------------------------------------------
        async with self.semaphore:
            await self._execute_job(job, queue_url, receipt_handle)

    async def _execute_job(self, job, queue_url: str, receipt_handle: str) -> None:
        """Update Redis state, call executor, update state again, delete message."""

        # Mark job as running.
        await self._update_job_state(
            job.id,
            status="RUNNING",
            started_at=_utcnow_iso(),
        )

        # Define the streaming log callback.
        async def log_callback(stream: str, line: str) -> None:
            payload = json.dumps(
                {"ts": _utcnow_iso(), "stream": stream, "line": line}
            )
            channel = f"logs:{job.id}"
            history_key = f"logs:{job.id}:history"
            try:
                await asyncio.gather(
                    self.redis.publish(channel, payload),
                    self.redis.rpush(history_key, payload),
                )
            except Exception as exc:
                logger.warning(
                    "Failed to publish log for job %s: %s", job.id, exc
                )

        # ------------------------------------------------------------------
        # Health-watch wiring.
        # The executor invokes on_started(executor_id) the moment the
        # container/task is launched. We then start a HealthChecker watcher
        # that detects: startup hangs, runtime overruns, and unexpected exits.
        # If hung, we kill the executor and publish a terminal log so any
        # WebSocket subscribers see the reason.
        # ------------------------------------------------------------------
        async def on_hung(job_id: str, reason: str) -> None:
            msg = f"[health-check] Killing job — {reason}"
            logger.warning("Job %s deemed hung: %s", job_id, reason)
            await log_callback("system", msg)
            current_executor_id = current_executor_id_holder.get("id")
            if current_executor_id:
                try:
                    await self.executor.kill(current_executor_id)
                except Exception as exc:
                    logger.error(
                        "Failed to kill executor %s for hung job %s: %s",
                        current_executor_id,
                        job_id,
                        exc,
                    )

        current_executor_id_holder: dict[str, Optional[str]] = {"id": None}

        async def on_started(executor_id: str) -> None:
            current_executor_id_holder["id"] = executor_id
            await self._update_job_state(job.id, executor_id=executor_id)
            self.health_checker.watch(
                job_id=job.id,
                executor_id=executor_id,
                is_alive_fn=self.executor.is_alive,
                on_hung=on_hung,
                startup_deadline_seconds=self.startup_deadline_seconds,
                max_runtime_seconds=job.payload.resources.timeout_seconds + 30,
            )

        # Overall task timeout: job timeout + buffer for cleanup.
        task_timeout = job.payload.resources.timeout_seconds + _TASK_TIMEOUT_BUFFER

        try:
            result = await asyncio.wait_for(
                self.executor.run(job, log_callback, on_started=on_started),
                timeout=task_timeout,
            )

            if result.exit_code == 0:
                final_status = "COMPLETED"
            else:
                final_status = "FAILED"

            await self._update_job_state(
                job.id,
                status=final_status,
                exit_code=result.exit_code,
                artifacts_url=result.artifacts_url,
                executor_id=result.executor_id,
                completed_at=_utcnow_iso(),
            )

        except asyncio.TimeoutError:
            logger.warning(
                "Job %s exceeded overall worker timeout (%ds)", job.id, task_timeout
            )
            await self._update_job_state(
                job.id,
                status="TIMEOUT",
                completed_at=_utcnow_iso(),
            )

        except asyncio.CancelledError:
            logger.info("Job %s task was cancelled (shutdown in progress)", job.id)
            await self._update_job_state(
                job.id,
                status="KILLED",
                completed_at=_utcnow_iso(),
            )
            raise  # re-raise so asyncio sees the task as cancelled

        except Exception as exc:
            logger.exception("Unexpected error running job %s: %s", job.id, exc)
            await self._update_job_state(
                job.id,
                status="FAILED",
                error=str(exc),
                completed_at=_utcnow_iso(),
            )

        finally:
            # Always stop the health watcher and delete the SQS message.
            await self.health_checker.stop_watching(job.id)
            await self._delete_message(queue_url, receipt_handle)

    # ------------------------------------------------------------------
    # Redis state helpers
    # ------------------------------------------------------------------

    async def _update_job_state(self, job_id: str, **fields) -> None:
        """Merge field updates into the Redis hash ``job:{job_id}``."""
        key = f"job:{job_id}"
        # Filter out None values so we don't overwrite existing fields with null.
        mapping = {k: str(v) for k, v in fields.items() if v is not None}
        if mapping:
            try:
                await self.redis.hset(key, mapping=mapping)
            except Exception as exc:
                logger.error(
                    "Failed to update Redis state for job %s: %s", job_id, exc
                )

    # ------------------------------------------------------------------
    # SQS helpers
    # ------------------------------------------------------------------

    async def _extend_visibility(
        self, queue_url: str, receipt_handle: str, delay: int
    ) -> None:
        loop = asyncio.get_event_loop()
        try:
            await loop.run_in_executor(
                None,
                lambda: self.sqs.change_message_visibility(
                    QueueUrl=queue_url,
                    ReceiptHandle=receipt_handle,
                    VisibilityTimeout=delay,
                ),
            )
        except Exception as exc:
            logger.warning(
                "Failed to extend visibility for message %s: %s",
                receipt_handle[:12],
                exc,
            )

    async def _delete_message(self, queue_url: str, receipt_handle: str) -> None:
        loop = asyncio.get_event_loop()
        try:
            await loop.run_in_executor(
                None,
                lambda: self.sqs.delete_message(
                    QueueUrl=queue_url,
                    ReceiptHandle=receipt_handle,
                ),
            )
        except Exception as exc:
            logger.error(
                "Failed to delete SQS message %s: %s", receipt_handle[:12], exc
            )

    # ------------------------------------------------------------------
    # Job parsing
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_job(body_str: str):
        """Deserialise a JSON message body into a lightweight job object.

        We avoid importing the full api/models to keep the worker self-contained;
        we reconstruct only the fields the executor needs.
        """
        data = json.loads(body_str)

        class _Resources:
            def __init__(self, d):
                self.cpu = float(d.get("cpu", 0.25))
                self.memory_mb = int(d.get("memory_mb", 512))
                self.timeout_seconds = int(d.get("timeout_seconds", 60))

        class _Payload:
            def __init__(self, d):
                self.type = d.get("type", "shell")
                self.code = d.get("code", "")
                self.env = d.get("env", {})
                self.resources = _Resources(d.get("resources", {}))

        class _Job:
            def __init__(self, d):
                self.id = d["id"]
                self.user_id = d["user_id"]
                self.priority = d.get("priority", "standard")
                self.payload = _Payload(d.get("payload", {}))
                self.status = d.get("status", "queued")
                self.executor_id = d.get("executor_id")
                self.artifacts_url = d.get("artifacts_url")

        return _Job(data)
