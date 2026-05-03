"""
Reaper Lambda: triggered by EventBridge every 60 seconds.
Kills any Fargate sandbox task that has been running longer than MAX_RUNTIME_SECONDS.
Also updates the corresponding job status in Redis to TIMEOUT.
"""
import os, json, logging, boto3
from datetime import datetime, timezone

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

MAX_RUNTIME_SECONDS = int(os.environ.get("MAX_RUNTIME_SECONDS", "630"))
CLUSTER_ARN = os.environ["ECS_CLUSTER_ARN"]
REDIS_URL = os.environ["REDIS_URL"]

ecs = boto3.client("ecs")


def get_redis():
    import redis
    return redis.from_url(REDIS_URL, decode_responses=True)


def handler(event, context):
    """Main Lambda handler."""
    reaped = []

    # List all running tasks with sandbox=true tag
    paginator = ecs.get_paginator("list_tasks")
    for page in paginator.paginate(cluster=CLUSTER_ARN, desiredStatus="RUNNING"):
        task_arns = page.get("taskArns", [])
        if not task_arns:
            continue

        descriptions = ecs.describe_tasks(cluster=CLUSTER_ARN, tasks=task_arns)
        for task in descriptions.get("tasks", []):
            tags = {t["key"]: t["value"] for t in task.get("tags", [])}
            if tags.get("sandbox") != "true":
                continue

            started_at = task.get("startedAt")
            if not started_at:
                continue

            # Ensure timezone-aware comparison
            if started_at.tzinfo is None:
                started_at = started_at.replace(tzinfo=timezone.utc)

            age_seconds = (datetime.now(timezone.utc) - started_at).total_seconds()

            if age_seconds > MAX_RUNTIME_SECONDS:
                job_id = tags.get("job_id", "unknown")
                task_arn = task["taskArn"]

                logger.info(f"Reaping task {task_arn} for job {job_id} (age: {age_seconds:.0f}s)")

                try:
                    ecs.stop_task(
                        cluster=CLUSTER_ARN,
                        task=task_arn,
                        reason=f"Reaper: exceeded max runtime of {MAX_RUNTIME_SECONDS}s",
                    )

                    # Update job status in Redis
                    r = get_redis()
                    r.hset(f"job:{job_id}", mapping={
                        "status": "timeout",
                        "error": f"Job exceeded maximum runtime of {MAX_RUNTIME_SECONDS}s and was reaped",
                        "completed_at": datetime.now(timezone.utc).isoformat(),
                    })
                    # Publish terminal log event
                    r.publish(f"logs:{job_id}", json.dumps({
                        "ts": datetime.now(timezone.utc).isoformat(),
                        "stream": "system",
                        "line": f"[reaper] Job killed: exceeded {MAX_RUNTIME_SECONDS}s max runtime",
                        "terminal": True,
                        "status": "timeout",
                    }))

                    reaped.append({"job_id": job_id, "task_arn": task_arn, "age_seconds": age_seconds})
                except Exception as e:
                    logger.error(f"Failed to reap task {task_arn}: {e}")

    logger.info(f"Reaper complete. Reaped {len(reaped)} tasks: {reaped}")
    return {"reaped_count": len(reaped), "reaped": reaped}
