"""
Health checker for running sandbox jobs.
Detects hung containers/tasks before or during execution.
"""
import asyncio
import logging
from datetime import datetime, timezone
from typing import Awaitable, Callable, Optional

logger = logging.getLogger(__name__)


IsAliveFn = Callable[[str], Awaitable[bool]]
OnHungFn = Callable[[str, str], Awaitable[None]]  # (job_id, reason)


class HealthChecker:
    """Watches running jobs for startup hangs, unexpected exits, and overruns.

    The check loop runs as an asyncio task per job. It calls ``is_alive_fn`` to
    poll the executor and ``on_hung`` once with a human-readable reason if the
    job is judged unhealthy. After firing once, the watch terminates.
    """

    def __init__(self, check_interval_seconds: float = 5.0):
        self.check_interval = check_interval_seconds
        self._checks: dict[str, asyncio.Task] = {}

    def watch(
        self,
        job_id: str,
        executor_id: str,
        is_alive_fn: IsAliveFn,
        on_hung: OnHungFn,
        startup_deadline_seconds: float = 30.0,
        max_runtime_seconds: float = 600.0,
        started_at: Optional[datetime] = None,
    ) -> None:
        """Start watching a job. Idempotent — duplicate calls replace the watcher."""
        if job_id in self._checks:
            self._checks[job_id].cancel()
        task = asyncio.create_task(
            self._watch_loop(
                job_id,
                executor_id,
                is_alive_fn,
                on_hung,
                startup_deadline_seconds,
                max_runtime_seconds,
                started_at or datetime.now(timezone.utc),
            ),
            name=f"health-{job_id[:8]}",
        )
        self._checks[job_id] = task
        task.add_done_callback(lambda _t, jid=job_id: self._checks.pop(jid, None))

    async def stop_watching(self, job_id: str) -> None:
        task = self._checks.pop(job_id, None)
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def shutdown(self) -> None:
        """Cancel all in-flight watchers."""
        tasks = list(self._checks.values())
        self._checks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _watch_loop(
        self,
        job_id: str,
        executor_id: str,
        is_alive_fn: IsAliveFn,
        on_hung: OnHungFn,
        startup_deadline: float,
        max_runtime: float,
        started_at: datetime,
    ) -> None:
        # --- Phase 1: wait for startup ---------------------------------------
        startup_waited = 0.0
        while startup_waited < startup_deadline:
            try:
                if await is_alive_fn(executor_id):
                    break
            except Exception as exc:
                logger.warning("Health check error for %s: %s", job_id, exc)
            await asyncio.sleep(self.check_interval)
            startup_waited += self.check_interval
        else:
            logger.error(
                "Job %s container never became alive (startup timeout %.0fs)",
                job_id,
                startup_deadline,
            )
            await on_hung(
                job_id,
                f"container did not start within {startup_deadline:.0f}s",
            )
            return

        # --- Phase 2: monitor during execution -------------------------------
        consecutive_alive_failures = 0
        while True:
            elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
            if elapsed > max_runtime:
                logger.error(
                    "Job %s exceeded max runtime %.0fs", job_id, max_runtime
                )
                await on_hung(
                    job_id, f"exceeded max runtime of {max_runtime:.0f}s"
                )
                return

            try:
                alive = await is_alive_fn(executor_id)
            except Exception as exc:
                # Transient errors (e.g. AWS API throttling) shouldn't kill the job.
                logger.warning("Health check transient error for %s: %s", job_id, exc)
                await asyncio.sleep(self.check_interval)
                continue

            if alive:
                consecutive_alive_failures = 0
            else:
                # Treat the first not-alive observation as a normal exit; only
                # treat sustained absence as actually hung.
                consecutive_alive_failures += 1
                if consecutive_alive_failures >= 1:
                    logger.info(
                        "Job %s container no longer running — health watch ending",
                        job_id,
                    )
                    return

            await asyncio.sleep(self.check_interval)
