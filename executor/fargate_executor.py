import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Optional

from .base import BaseExecutor, ExecutionResult, OnStartedCallback

logger = logging.getLogger(__name__)

# Env var name fragments that indicate a secret value.
_SECRET_KEYWORDS = ("SECRET", "TOKEN", "KEY", "PASSWORD")

# How often to poll ECS task status / CloudWatch Logs (seconds).
_POLL_INTERVAL = 2

# Maximum time to wait for a Fargate task to reach RUNNING state.
_STARTUP_TIMEOUT = 180


def _is_secret_key(name: str) -> bool:
    upper = name.upper()
    return any(kw in upper for kw in _SECRET_KEYWORDS)


class FargateExecutor(BaseExecutor):
    """Runs sandbox jobs as AWS Fargate ECS tasks."""

    def __init__(
        self,
        ecs_client,
        logs_client,
        s3_client,
        ssm_client,
        cluster_arn: str,
        task_definition_arn: str,
        subnet_ids: list[str],
        security_group_ids: list[str],
        s3_bucket: str,
        log_group: str,
        container_name: str = "sandbox",
    ):
        self.ecs_client = ecs_client
        self.logs_client = logs_client
        self.s3_client = s3_client
        self.ssm_client = ssm_client
        self.cluster_arn = cluster_arn
        self.task_definition_arn = task_definition_arn
        self.subnet_ids = subnet_ids
        self.security_group_ids = security_group_ids
        self.s3_bucket = s3_bucket
        self.log_group = log_group
        self.container_name = container_name

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    async def run(
        self,
        job,
        log_callback,
        on_started: Optional[OnStartedCallback] = None,
    ) -> ExecutionResult:
        loop = asyncio.get_event_loop()
        start_time = time.monotonic()

        payload_json = json.dumps(
            {"type": job.payload.type, "code": job.payload.code}
        )

        # Separate plain vs. sensitive env vars.
        plain_env: dict[str, str] = {}
        secret_env: dict[str, str] = {}
        for k, v in job.payload.env.items():
            if _is_secret_key(k):
                secret_env[k] = v
            else:
                plain_env[k] = v

        # Non-sensitive infra keys go in plain env.
        plain_env["JOB_PAYLOAD"] = payload_json
        plain_env["JOB_ID"] = job.id

        # Pre-signed PUT URL for session.cast — sandbox uploads to it directly so
        # we don't need any AWS credentials inside the sandbox task.
        prefix = f"flights/{job.id}"
        try:
            cast_put_url = await loop.run_in_executor(
                None,
                lambda: self.s3_client.generate_presigned_url(
                    "put_object",
                    Params={
                        "Bucket": self.s3_bucket,
                        "Key": f"{prefix}/session.cast",
                        "ContentType": "application/json",
                    },
                    ExpiresIn=3600,
                ),
            )
            plain_env["SESSION_CAST_UPLOAD_URL"] = cast_put_url
        except Exception as exc:
            logger.warning(
                "Failed to mint pre-signed session.cast URL for job %s: %s",
                job.id,
                exc,
            )

        # Write sensitive vars to SSM Parameter Store as SecureString.
        ssm_param_names: list[str] = []
        if secret_env:
            ssm_param_names = await self._write_ssm_secrets(job.id, secret_env, loop)

        task_arn: Optional[str] = None
        exit_code = -1
        stdout_lines: list[str] = []
        stderr_lines: list[str] = []

        try:
            # Build ECS container overrides.
            environment_overrides = [
                {"name": k, "value": v} for k, v in plain_env.items()
            ]
            secrets_overrides = [
                {
                    "name": key_name,
                    "valueFrom": f"/sandbox/{job.id}/{key_name}",
                }
                for key_name in secret_env.keys()
            ]

            container_override: dict = {
                "name": self.container_name,
                "environment": environment_overrides,
            }
            if secrets_overrides:
                container_override["secrets"] = secrets_overrides

            run_task_kwargs = dict(
                cluster=self.cluster_arn,
                taskDefinition=self.task_definition_arn,
                launchType="FARGATE",
                networkConfiguration={
                    "awsvpcConfiguration": {
                        "subnets": self.subnet_ids,
                        "securityGroups": self.security_group_ids,
                        "assignPublicIp": "ENABLED",
                    }
                },
                overrides={"containerOverrides": [container_override]},
                tags=[
                    {"key": "sandbox", "value": "true"},
                    {"key": "job_id", "value": job.id},
                    {"key": "user_id", "value": job.user_id},
                ],
            )

            response = await loop.run_in_executor(
                None, lambda: self.ecs_client.run_task(**run_task_kwargs)
            )

            failures = response.get("failures", [])
            if failures:
                raise RuntimeError(
                    f"ECS run_task failed for job {job.id}: {failures}"
                )

            tasks = response.get("tasks", [])
            if not tasks:
                raise RuntimeError(f"ECS run_task returned no tasks for job {job.id}")

            task_arn = tasks[0]["taskArn"]
            logger.info("Launched Fargate task %s for job %s", task_arn, job.id)

            # Notify the consumer so it can start health-watching this task.
            if on_started is not None:
                try:
                    await on_started(task_arn)
                except Exception as exc:
                    logger.warning(
                        "on_started callback raised for job %s: %s", job.id, exc
                    )

            # Wait for the task to reach RUNNING state.
            await self._wait_for_running(task_arn, loop)

            # Determine CloudWatch log stream name (ECS naming convention:
            # <log-stream-prefix>/<container-name>/<task-id>).
            task_id = task_arn.split("/")[-1]
            log_stream = f"sandbox/{self.container_name}/{task_id}"

            # Stream CloudWatch logs until the task stops.
            await self._stream_logs(
                task_arn, log_stream, loop, log_callback, stdout_lines, stderr_lines
            )

            # Get final exit code.
            exit_code = await self._get_exit_code(task_arn, loop)

        finally:
            # Clean up SSM parameters regardless of outcome.
            if ssm_param_names:
                await self._delete_ssm_secrets(ssm_param_names, loop)

        duration = time.monotonic() - start_time
        artifacts_url: Optional[str] = None

        try:
            artifacts_url = await self._upload_artifacts(
                job, stdout_lines, stderr_lines, exit_code, duration, loop
            )
        except Exception as exc:
            logger.error("Failed to upload artifacts for job %s: %s", job.id, exc)

        return ExecutionResult(
            exit_code=exit_code,
            stdout="".join(stdout_lines),
            stderr="".join(stderr_lines),
            duration_seconds=duration,
            artifacts_url=artifacts_url,
            executor_id=task_arn,
        )

    async def kill(self, executor_id: str) -> None:
        loop = asyncio.get_event_loop()
        try:
            await loop.run_in_executor(
                None,
                lambda: self.ecs_client.stop_task(
                    cluster=self.cluster_arn,
                    task=executor_id,
                    reason="Killed by reaper",
                ),
            )
            logger.info("Stopped Fargate task %s", executor_id)
        except Exception as exc:
            logger.error("Error stopping Fargate task %s: %s", executor_id, exc)
            raise

    async def is_alive(self, executor_id: str) -> bool:
        loop = asyncio.get_event_loop()
        try:
            response = await loop.run_in_executor(
                None,
                lambda: self.ecs_client.describe_tasks(
                    cluster=self.cluster_arn, tasks=[executor_id]
                ),
            )
            tasks = response.get("tasks", [])
            if not tasks:
                return False
            return tasks[0].get("lastStatus") == "RUNNING"
        except Exception as exc:
            logger.error(
                "Error checking liveness of Fargate task %s: %s", executor_id, exc
            )
            return False

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    async def _write_ssm_secrets(
        self,
        job_id: str,
        secret_env: dict[str, str],
        loop: asyncio.AbstractEventLoop,
    ) -> list[str]:
        """Write each secret as an SSM SecureString parameter. Returns param names."""
        param_names: list[str] = []
        for key, value in secret_env.items():
            param_name = f"/sandbox/{job_id}/{key}"

            def _put(name=param_name, val=value):
                self.ssm_client.put_parameter(
                    Name=name,
                    Value=val,
                    Type="SecureString",
                    Overwrite=True,
                )

            await loop.run_in_executor(None, _put)
            param_names.append(param_name)
        return param_names

    async def _delete_ssm_secrets(
        self,
        param_names: list[str],
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        """Delete SSM parameters in batches of 10 (API limit)."""
        batch_size = 10
        for i in range(0, len(param_names), batch_size):
            batch = param_names[i : i + batch_size]

            def _delete(names=batch):
                self.ssm_client.delete_parameters(Names=names)

            try:
                await loop.run_in_executor(None, _delete)
            except Exception as exc:
                logger.warning("Failed to delete SSM params %s: %s", batch, exc)

    async def _wait_for_running(
        self, task_arn: str, loop: asyncio.AbstractEventLoop
    ) -> None:
        """Poll until the task reaches RUNNING or STOPPED. Raise if startup times out."""
        deadline = time.monotonic() + _STARTUP_TIMEOUT
        while time.monotonic() < deadline:
            response = await loop.run_in_executor(
                None,
                lambda: self.ecs_client.describe_tasks(
                    cluster=self.cluster_arn, tasks=[task_arn]
                ),
            )
            tasks = response.get("tasks", [])
            if not tasks:
                raise RuntimeError(f"Task {task_arn} disappeared before RUNNING")
            last_status = tasks[0].get("lastStatus", "")
            if last_status == "RUNNING":
                return
            if last_status == "STOPPED":
                stop_code = tasks[0].get("stopCode", "unknown")
                stop_reason = tasks[0].get("stoppedReason", "unknown")
                raise RuntimeError(
                    f"Task {task_arn} stopped before RUNNING: "
                    f"stopCode={stop_code}, reason={stop_reason}"
                )
            await asyncio.sleep(_POLL_INTERVAL)

        raise RuntimeError(
            f"Task {task_arn} did not reach RUNNING within {_STARTUP_TIMEOUT}s "
            "(health check detects VM not starting)"
        )

    async def _stream_logs(
        self,
        task_arn: str,
        log_stream: str,
        loop: asyncio.AbstractEventLoop,
        log_callback,
        stdout_lines: list[str],
        stderr_lines: list[str],
    ) -> None:
        """Poll CloudWatch Logs until the task stops, forwarding each event to log_callback.

        After the task stops, drain CloudWatch for ~15s more so the awslogs
        driver has time to flush its buffer and we capture the final lines.
        """
        next_token: Optional[str] = None
        task_stopped = False
        drain_iterations = 0

        while True:
            kwargs: dict = {
                "logGroupName": self.log_group,
                "logStreamName": log_stream,
                "startFromHead": True,
            }
            if next_token:
                kwargs["nextToken"] = next_token

            try:
                response = await loop.run_in_executor(
                    None, lambda: self.logs_client.get_log_events(**kwargs)
                )
                events = response.get("events", [])
                for event in events:
                    message = event.get("message", "")
                    stdout_lines.append(message + "\n")
                    await log_callback("stdout", message)

                new_token = response.get("nextForwardToken")
                if new_token and new_token != next_token:
                    next_token = new_token
            except self.logs_client.exceptions.ResourceNotFoundException:
                pass
            except Exception as exc:
                logger.warning("CloudWatch log poll error for task %s: %s", task_arn, exc)

            if not task_stopped:
                task_stopped = not await self.is_alive(task_arn)
            else:
                drain_iterations += 1
                if drain_iterations >= 8:  # ~16s of drain after task stops
                    break

            await asyncio.sleep(_POLL_INTERVAL)

    async def _get_exit_code(
        self, task_arn: str, loop: asyncio.AbstractEventLoop
    ) -> int:
        """Return the exit code of the first container in the stopped task."""
        try:
            response = await loop.run_in_executor(
                None,
                lambda: self.ecs_client.describe_tasks(
                    cluster=self.cluster_arn, tasks=[task_arn]
                ),
            )
            tasks = response.get("tasks", [])
            if tasks:
                containers = tasks[0].get("containers", [])
                if containers:
                    return containers[0].get("exitCode", -1)
        except Exception as exc:
            logger.error("Failed to retrieve exit code for task %s: %s", task_arn, exc)
        return -1

    async def _upload_artifacts(
        self,
        job,
        stdout_lines: list[str],
        stderr_lines: list[str],
        exit_code: int,
        duration_seconds: float,
        loop: asyncio.AbstractEventLoop,
    ) -> Optional[str]:
        """Upload logs and metadata to S3. Returns a pre-signed URL for metadata.json."""
        now_iso = datetime.now(timezone.utc).isoformat()
        # Did the sandbox manage to upload session.cast via pre-signed URL?
        has_replay = False
        try:
            self.s3_client.head_object(
                Bucket=self.s3_bucket, Key=f"flights/{job.id}/session.cast"
            )
            has_replay = True
        except Exception:
            has_replay = False

        metadata = {
            "job_id": job.id,
            "user_id": job.user_id,
            "exit_code": exit_code,
            "duration_seconds": duration_seconds,
            "completed_at": now_iso,
            "resource_limits": {
                "cpu": job.payload.resources.cpu,
                "memory_mb": job.payload.resources.memory_mb,
                "timeout_seconds": job.payload.resources.timeout_seconds,
            },
            "has_session_replay": has_replay,
        }

        prefix = f"flights/{job.id}"
        stdout_bytes = "".join(stdout_lines).encode("utf-8")
        stderr_bytes = "".join(stderr_lines).encode("utf-8")
        metadata_bytes = json.dumps(metadata, indent=2).encode("utf-8")

        def _upload():
            self.s3_client.put_object(
                Bucket=self.s3_bucket,
                Key=f"{prefix}/stdout.log",
                Body=stdout_bytes,
                ContentType="text/plain",
            )
            self.s3_client.put_object(
                Bucket=self.s3_bucket,
                Key=f"{prefix}/stderr.log",
                Body=stderr_bytes,
                ContentType="text/plain",
            )
            self.s3_client.put_object(
                Bucket=self.s3_bucket,
                Key=f"{prefix}/metadata.json",
                Body=metadata_bytes,
                ContentType="application/json",
            )
            url = self.s3_client.generate_presigned_url(
                "get_object",
                Params={
                    "Bucket": self.s3_bucket,
                    "Key": f"{prefix}/metadata.json",
                },
                ExpiresIn=86400,  # 24 hours
            )
            return url

        return await loop.run_in_executor(None, _upload)
