import asyncio
import io
import json
import logging
import os
import tarfile
import tempfile
import time
from datetime import datetime, timezone
from typing import Any, Optional

import docker
import docker.errors

from .base import BaseExecutor, ExecutionResult, OnStartedCallback

logger = logging.getLogger(__name__)

# Env var name fragments that indicate a secret value that must not be passed
# as a plain environment variable.
_SECRET_KEYWORDS = ("SECRET", "TOKEN", "KEY", "PASSWORD")


def _is_secret_key(name: str) -> bool:
    upper = name.upper()
    return any(kw in upper for kw in _SECRET_KEYWORDS)


class DockerExecutor(BaseExecutor):
    """Runs sandbox jobs in local Docker containers."""

    def __init__(
        self,
        s3_client,
        s3_bucket: str,
        sandbox_image: str = "codesandbox/sandbox:latest",
    ):
        self.docker_client = docker.from_env()
        self.s3_client = s3_client
        self.s3_bucket = s3_bucket
        self.sandbox_image = sandbox_image
        # Maps container.id -> container object for tracking running jobs.
        self._running: dict[str, Any] = {}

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

        # Split job env vars into plain and secret buckets.
        plain_env: dict[str, str] = {}
        secret_env: dict[str, str] = {}
        for k, v in job.payload.env.items():
            if _is_secret_key(k):
                secret_env[k] = v
            else:
                plain_env[k] = v

        # Merge JOB_PAYLOAD / JOB_ID into plain env (these are safe internal values).
        plain_env["JOB_PAYLOAD"] = payload_json
        plain_env["JOB_ID"] = job.id

        # Write secret vars to a temp file that Docker will read, then delete it.
        secret_file_path: Optional[str] = None
        if secret_env:
            fd, secret_file_path = tempfile.mkstemp(prefix="sandbox-secrets-")
            try:
                with os.fdopen(fd, "w") as fh:
                    for k, v in secret_env.items():
                        fh.write(f"{k}={v}\n")
            except Exception:
                os.close(fd)
                raise

        container = None
        stdout_lines: list[str] = []
        stderr_lines: list[str] = []
        exit_code = -1
        timed_out = False

        try:
            create_kwargs: dict[str, Any] = dict(
                image=self.sandbox_image,
                environment=plain_env,
                name=f"sandbox-{job.id[:8]}",
                nano_cpus=int(job.payload.resources.cpu * 1e9),
                mem_limit=f"{job.payload.resources.memory_mb}m",
                network_mode="bridge",
                extra_hosts={
                    "metadata.ec2.internal": "0.0.0.0",
                    "169.254.169.254": "0.0.0.0",
                },
                cap_drop=["ALL"],
                cap_add=["NET_RAW"],
                security_opt=["no-new-privileges"],
                read_only=False,
                tmpfs={"/tmp": "size=100m,noexec"},
                detach=True,
                # asciinema only mirrors its child's PTY output to its own stdout
                # when stdout is a TTY. Without this, container.logs() would be
                # empty even though the .cast recording is captured. TTY mode
                # merges stdout+stderr (Docker limitation), which is fine.
                tty=True,
            )
            if secret_file_path:
                create_kwargs["env_file"] = secret_file_path

            # Container creation is synchronous — run in thread executor.
            container = await loop.run_in_executor(
                None,
                lambda: self.docker_client.containers.run(**create_kwargs),
            )
            self._running[container.id] = container

            # Notify consumer so it can start health-watching this container.
            if on_started is not None:
                try:
                    await on_started(container.id)
                except Exception as exc:
                    logger.warning(
                        "on_started callback raised for job %s: %s", job.id, exc
                    )

            # Stream logs with timeout enforcement.
            try:
                await asyncio.wait_for(
                    self._stream_logs(
                        container, loop, log_callback, stdout_lines, stderr_lines
                    ),
                    timeout=job.payload.resources.timeout_seconds,
                )
            except asyncio.TimeoutError:
                timed_out = True
                logger.warning(
                    "Job %s timed out — killing container %s", job.id, container.id
                )
                await loop.run_in_executor(None, lambda: container.kill())
                exit_code = -1

            if not timed_out:
                # Retrieve the real exit code.
                result_info = await loop.run_in_executor(
                    None, lambda: container.wait()
                )
                exit_code = result_info.get("StatusCode", -1)

        finally:
            # Clean up the secrets temp file as soon as the container is started
            # (Docker has already read it by this point).
            if secret_file_path and os.path.exists(secret_file_path):
                try:
                    os.unlink(secret_file_path)
                except OSError:
                    pass

        duration = time.monotonic() - start_time
        artifacts_url: Optional[str] = None

        # Capture session.cast (asciinema recording) before we destroy the container.
        session_cast_bytes: Optional[bytes] = None
        if container is not None:
            try:
                session_cast_bytes = await loop.run_in_executor(
                    None, self._read_session_cast, container
                )
            except Exception as exc:
                logger.warning(
                    "Failed to read session.cast for job %s: %s", job.id, exc
                )

        if container is not None:
            try:
                artifacts_url = await self._upload_artifacts(
                    job,
                    container,
                    stdout_lines,
                    stderr_lines,
                    exit_code,
                    duration,
                    session_cast_bytes,
                )
            except Exception as exc:
                logger.error(
                    "Failed to upload artifacts for job %s: %s", job.id, exc
                )

            try:
                await loop.run_in_executor(
                    None, lambda: container.remove(force=True)
                )
            except Exception as exc:
                logger.warning(
                    "Failed to remove container %s: %s", container.id, exc
                )
            finally:
                self._running.pop(container.id, None)

        stdout_text = "".join(stdout_lines)
        stderr_text = "".join(stderr_lines)

        if timed_out:
            stderr_text += (
                f"\n[sandbox] Job killed after timeout "
                f"({job.payload.resources.timeout_seconds}s)"
            )

        return ExecutionResult(
            exit_code=exit_code,
            stdout=stdout_text,
            stderr=stderr_text,
            duration_seconds=duration,
            artifacts_url=artifacts_url,
            executor_id=container.id if container is not None else None,
        )

    async def kill(self, executor_id: str) -> None:
        loop = asyncio.get_event_loop()
        try:
            container = await loop.run_in_executor(
                None,
                lambda: self.docker_client.containers.get(executor_id),
            )
            await loop.run_in_executor(None, lambda: container.kill())
            await loop.run_in_executor(None, lambda: container.remove(force=True))
        except docker.errors.NotFound:
            logger.debug(
                "Container %s not found during kill — already gone", executor_id
            )
        except Exception as exc:
            logger.error("Error killing container %s: %s", executor_id, exc)
            raise
        finally:
            self._running.pop(executor_id, None)

    async def is_alive(self, executor_id: str) -> bool:
        loop = asyncio.get_event_loop()
        try:
            container = await loop.run_in_executor(
                None,
                lambda: self.docker_client.containers.get(executor_id),
            )
            await loop.run_in_executor(None, container.reload)
            return container.status == "running"
        except docker.errors.NotFound:
            return False
        except Exception as exc:
            logger.error(
                "Error checking liveness of container %s: %s", executor_id, exc
            )
            return False

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    async def _stream_logs(
        self,
        container,
        loop: asyncio.AbstractEventLoop,
        log_callback,
        stdout_lines: list[str],
        stderr_lines: list[str],
    ) -> None:
        """Stream container logs line-by-line.

        We run the sandbox with tty=True (so asciinema's PTY output is mirrored
        to the container's stdout). TTY mode merges stdout/stderr into one
        stream, so we label every line "stdout". stderr_lines is left empty.
        """

        def _iter_logs():
            return container.logs(stream=True, follow=True)

        log_gen = await loop.run_in_executor(None, _iter_logs)

        def _next_chunk():
            try:
                return next(log_gen)
            except StopIteration:
                return None

        buf = b""
        while True:
            chunk = await loop.run_in_executor(None, _next_chunk)
            if chunk is None:
                break
            buf += chunk
            while b"\n" in buf:
                line_bytes, buf = buf.split(b"\n", 1)
                # PTYs translate \n into \r\n; strip the \r so log lines render cleanly.
                line = line_bytes.decode("utf-8", errors="replace").rstrip("\r")
                stdout_lines.append(line + "\n")
                await log_callback("stdout", line)

        if buf:
            line = buf.decode("utf-8", errors="replace").rstrip("\r")
            stdout_lines.append(line + "\n")
            await log_callback("stdout", line)

    @staticmethod
    def _read_session_cast(container) -> Optional[bytes]:
        """Copy /workspace/session.cast out of the container, return its bytes."""
        try:
            tar_stream, _ = container.get_archive("/workspace/session.cast")
        except docker.errors.NotFound:
            return None
        except Exception as exc:
            logger.warning("get_archive failed: %s", exc)
            return None

        buf = io.BytesIO()
        for chunk in tar_stream:
            buf.write(chunk)
        buf.seek(0)
        with tarfile.open(fileobj=buf, mode="r") as tar:
            for member in tar:
                if member.isfile() and member.name.endswith("session.cast"):
                    f = tar.extractfile(member)
                    if f is not None:
                        return f.read()
        return None

    async def _upload_artifacts(
        self,
        job,
        container,
        stdout_lines: list[str],
        stderr_lines: list[str],
        exit_code: int,
        duration_seconds: float,
        session_cast_bytes: Optional[bytes],
    ) -> Optional[str]:
        """Upload stdout/stderr/metadata/session.cast to S3.

        Returns a pre-signed URL for the metadata.json object (valid 24 hours).
        """
        loop = asyncio.get_event_loop()
        now_iso = datetime.now(timezone.utc).isoformat()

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
            "has_session_replay": session_cast_bytes is not None,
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
            if session_cast_bytes:
                self.s3_client.put_object(
                    Bucket=self.s3_bucket,
                    Key=f"{prefix}/session.cast",
                    Body=session_cast_bytes,
                    ContentType="application/json",
                )
            return self.s3_client.generate_presigned_url(
                "get_object",
                Params={
                    "Bucket": self.s3_bucket,
                    "Key": f"{prefix}/metadata.json",
                },
                ExpiresIn=86400,  # 24 hours
            )

        return await loop.run_in_executor(None, _upload)
