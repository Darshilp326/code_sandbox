from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional


@dataclass
class ExecutionResult:
    exit_code: int
    stdout: str
    stderr: str
    duration_seconds: float
    artifacts_url: Optional[str] = None
    executor_id: Optional[str] = None


# on_started(executor_id) — invoked by the executor as soon as the container/task
# has been launched (not yet necessarily RUNNING — the health checker takes over
# from there to detect startup hangs).
OnStartedCallback = Callable[[str], Awaitable[None]]


class BaseExecutor(ABC):
    @abstractmethod
    async def run(
        self,
        job,
        log_callback,
        on_started: Optional[OnStartedCallback] = None,
    ) -> ExecutionResult:
        """
        Execute a job.

        log_callback(stream: str, line: str) -> Awaitable[None]
            Called for each line of stdout/stderr so the worker can publish to
            Redis in real-time.

        on_started(executor_id: str) -> Awaitable[None]
            Called once the executor has launched the underlying container/task
            (before it has necessarily reached RUNNING). Lets the consumer wire
            up a health checker without waiting for the run to complete.
        """

    @abstractmethod
    async def kill(self, executor_id: str) -> None:
        """Force-kill a running job by its executor_id."""

    @abstractmethod
    async def is_alive(self, executor_id: str) -> bool:
        """Check if the container/task is still running."""
