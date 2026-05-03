"""Worker entrypoint.

Reads configuration from environment variables, builds the appropriate
executor (Docker for local development, Fargate on AWS), wires up the
SQS consumer, and handles graceful shutdown on SIGTERM/SIGINT.
"""

import asyncio
import logging
import os
import signal
import sys

import boto3
import redis.asyncio as aioredis
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

# Executor imports are relative to the repo root (both executor/ and worker/
# are top-level packages when the container WORKDIR is /app).
from executor.docker_executor import DockerExecutor
from executor.fargate_executor import FargateExecutor
from worker.consumer import JobConsumer

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("worker.main")


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Deployment environment — determines which executor to use.
    environment: str = Field("local", alias="ENVIRONMENT")

    # Redis
    redis_url: str = Field("redis://localhost:6379/0", alias="REDIS_URL")

    # SQS
    aws_region: str = Field("us-east-1", alias="AWS_REGION")
    high_priority_queue_url: str = Field(..., alias="HIGH_PRIORITY_QUEUE_URL")
    standard_queue_url: str = Field(..., alias="STANDARD_QUEUE_URL")

    # S3 artifacts bucket (both executors)
    s3_bucket: str = Field(..., alias="S3_BUCKET")

    # Worker concurrency
    max_concurrent_jobs: int = Field(10, alias="MAX_CONCURRENT_JOBS")

    # ---------- Docker-specific ----------
    sandbox_image: str = Field(
        "codesandbox/sandbox:latest", alias="SANDBOX_IMAGE"
    )

    # ---------- Fargate-specific ----------
    ecs_cluster_arn: str = Field("", alias="ECS_CLUSTER_ARN")
    task_definition_arn: str = Field("", alias="TASK_DEFINITION_ARN")
    subnet_ids: str = Field("", alias="SUBNET_IDS")          # comma-separated
    security_group_ids: str = Field("", alias="SECURITY_GROUP_IDS")  # comma-separated
    cloudwatch_log_group: str = Field(
        "/sandbox/tasks", alias="CLOUDWATCH_LOG_GROUP"
    )
    container_name: str = Field("sandbox", alias="CONTAINER_NAME")


# ---------------------------------------------------------------------------
# Executor factory
# ---------------------------------------------------------------------------

def _build_executor(settings: Settings, s3_client):
    env = settings.environment.lower()

    if env == "local":
        logger.info("Using DockerExecutor (local environment)")
        return DockerExecutor(
            s3_client=s3_client,
            s3_bucket=settings.s3_bucket,
            sandbox_image=settings.sandbox_image,
        )

    elif env == "aws":
        logger.info("Using FargateExecutor (AWS environment)")

        if not settings.ecs_cluster_arn:
            raise ValueError("ECS_CLUSTER_ARN must be set for AWS environment")
        if not settings.task_definition_arn:
            raise ValueError("TASK_DEFINITION_ARN must be set for AWS environment")
        if not settings.subnet_ids:
            raise ValueError("SUBNET_IDS must be set for AWS environment")
        if not settings.security_group_ids:
            raise ValueError("SECURITY_GROUP_IDS must be set for AWS environment")

        ecs_client = boto3.client("ecs", region_name=settings.aws_region)
        logs_client = boto3.client("logs", region_name=settings.aws_region)
        ssm_client = boto3.client("ssm", region_name=settings.aws_region)

        return FargateExecutor(
            ecs_client=ecs_client,
            logs_client=logs_client,
            s3_client=s3_client,
            ssm_client=ssm_client,
            cluster_arn=settings.ecs_cluster_arn,
            task_definition_arn=settings.task_definition_arn,
            subnet_ids=[s.strip() for s in settings.subnet_ids.split(",") if s.strip()],
            security_group_ids=[
                s.strip() for s in settings.security_group_ids.split(",") if s.strip()
            ],
            s3_bucket=settings.s3_bucket,
            log_group=settings.cloudwatch_log_group,
            container_name=settings.container_name,
        )

    else:
        raise ValueError(
            f"Unknown ENVIRONMENT '{settings.environment}'. "
            "Expected 'local' or 'aws'."
        )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def _run(settings: Settings) -> None:
    # Build shared AWS / Redis clients.
    redis_client = aioredis.from_url(
        settings.redis_url,
        encoding="utf-8",
        decode_responses=True,
    )
    sqs_client = boto3.client("sqs", region_name=settings.aws_region)
    s3_client = boto3.client("s3", region_name=settings.aws_region)

    executor = _build_executor(settings, s3_client)

    consumer = JobConsumer(
        sqs_client=sqs_client,
        redis_client=redis_client,
        executor=executor,
        high_queue_url=settings.high_priority_queue_url,
        standard_queue_url=settings.standard_queue_url,
        max_concurrent_jobs=settings.max_concurrent_jobs,
    )

    # -----------------------------------------------------------------------
    # Graceful shutdown: SIGTERM or SIGINT → consumer.shutdown()
    # -----------------------------------------------------------------------
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()

    def _signal_handler(sig):
        sig_name = signal.Signals(sig).name
        logger.info("Received %s — initiating graceful shutdown", sig_name)
        if not shutdown_event.is_set():
            shutdown_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _signal_handler, sig)

    # -----------------------------------------------------------------------
    # Startup banner
    # -----------------------------------------------------------------------
    logger.info(
        "=== Code Sandbox Worker ===\n"
        "  environment      : %s\n"
        "  executor         : %s\n"
        "  high queue       : %s\n"
        "  standard queue   : %s\n"
        "  max_concurrent   : %d\n"
        "  redis            : %s\n"
        "  s3_bucket        : %s",
        settings.environment,
        type(executor).__name__,
        settings.high_priority_queue_url,
        settings.standard_queue_url,
        settings.max_concurrent_jobs,
        settings.redis_url,
        settings.s3_bucket,
    )

    # Run consumer and shutdown watcher concurrently.
    consumer_task = asyncio.create_task(consumer.start(), name="consumer")
    watcher_task = asyncio.create_task(shutdown_event.wait(), name="shutdown-watcher")

    done, pending = await asyncio.wait(
        {consumer_task, watcher_task},
        return_when=asyncio.FIRST_COMPLETED,
    )

    # If the shutdown event fired, ask the consumer to wind down.
    if watcher_task in done:
        consumer_task.cancel()
        await consumer.shutdown()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
    else:
        # Consumer exited on its own (shouldn't happen under normal operation).
        watcher_task.cancel()

    await redis_client.aclose()
    logger.info("Worker exited cleanly")


def main() -> None:
    try:
        settings = Settings()
    except Exception as exc:
        logger.critical("Failed to load settings: %s", exc)
        sys.exit(1)

    asyncio.run(_run(settings))


if __name__ == "__main__":
    main()
