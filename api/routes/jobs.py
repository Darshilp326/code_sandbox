from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from fastapi import APIRouter, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse

from models import Job, JobRequest, JobResponse, JobStatus

logger = logging.getLogger(__name__)

router = APIRouter()

# Job statuses that mean the run is over — no more log messages will arrive.
_TERMINAL_STATUSES = {
    JobStatus.COMPLETED,
    JobStatus.FAILED,
    JobStatus.TIMEOUT,
    JobStatus.KILLED,
    # also accept string forms in case use_enum_values kicks in
    "COMPLETED",
    "FAILED",
    "TIMEOUT",
    "KILLED",
}

_HEARTBEAT_TIMEOUT = 30  # seconds to wait for a pub/sub message before sending a heartbeat


# ---------------------------------------------------------------------------
# Dependency helpers
# ---------------------------------------------------------------------------

def _get_job_store(request: Request):
    return request.app.state.job_store


def _get_queue_client(request: Request):
    return request.app.state.queue_client


def _get_redis(request: Request):
    return request.app.state.redis


# ---------------------------------------------------------------------------
# Rate-limiting helper
# ---------------------------------------------------------------------------

async def _check_rate_limit(redis_client, user_id: str, limit: int) -> bool:
    """Return True if the user is within their rate limit, False otherwise.

    Uses a sliding-window counter stored as ``rate_limit:{user_id}``.
    The key auto-expires after 60 seconds.
    """
    key = f"rate_limit:{user_id}"
    count = await redis_client.incr(key)
    if count == 1:
        # First request in this window — set the expiry
        await redis_client.expire(key, 60)
    return count <= limit


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@router.post("/jobs", response_model=JobResponse, status_code=201)
async def create_job(request: Request, job_request: JobRequest) -> JobResponse:
    """Accept a new job, rate-check, persist to Redis, and enqueue to SQS."""
    job_store = _get_job_store(request)
    queue_client = _get_queue_client(request)
    redis_client = _get_redis(request)
    settings = request.app.state.settings

    # Rate-limit check
    within_limit = await _check_rate_limit(
        redis_client,
        job_request.user_id,
        settings.MAX_JOBS_PER_USER_PER_MINUTE,
    )
    if not within_limit:
        raise HTTPException(
            status_code=429,
            detail=f"Rate limit exceeded: max {settings.MAX_JOBS_PER_USER_PER_MINUTE} jobs per minute",
        )

    # Build and persist the job
    job = Job(
        user_id=job_request.user_id,
        priority=job_request.priority,
        payload=job_request.payload,
    )
    await job_store.save_job(job)

    # Enqueue to SQS
    try:
        await queue_client.enqueue(job)
    except Exception as exc:
        logger.error("Failed to enqueue job %s: %s", job.id, exc)
        # Update status so the record reflects the failure
        await job_store.update_job(str(job.id), status=JobStatus.FAILED, error=str(exc))
        raise HTTPException(status_code=502, detail="Failed to enqueue job") from exc

    return _job_to_response(job)


@router.get("/jobs/{job_id}", response_model=JobResponse)
async def get_job(job_id: str, request: Request) -> JobResponse:
    """Fetch a job's current state from Redis."""
    job_store = _get_job_store(request)

    job = await job_store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job {job_id!r} not found")

    return _job_to_response(job)


@router.get("/jobs/{job_id}/artifacts")
async def get_artifacts(job_id: str, request: Request) -> JSONResponse:
    """Return fresh pre-signed URLs for every artifact in S3 under flights/{job_id}/.

    This regenerates URLs at request time rather than returning a stored URL
    so flight recorder artifacts remain accessible after the original URL's
    expiry window.
    """
    job_store = _get_job_store(request)
    job = await job_store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job {job_id!r} not found")

    s3 = request.app.state.s3_client
    bucket = request.app.state.settings.S3_BUCKET
    prefix = f"flights/{job_id}/"

    try:
        listing = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    except Exception as exc:
        logger.error("Failed to list artifacts for job %s: %s", job_id, exc)
        raise HTTPException(status_code=502, detail="Could not list artifacts") from exc

    objects = listing.get("Contents", []) or []
    if not objects:
        raise HTTPException(
            status_code=404,
            detail="No artifacts available yet for this job",
        )

    artifacts: dict[str, dict[str, Any]] = {}
    for obj in objects:
        key = obj["Key"]
        # Filename without the prefix, e.g. "stdout.log" or "session.cast"
        name = key[len(prefix):]
        if not name:
            continue
        try:
            url = s3.generate_presigned_url(
                "get_object",
                Params={"Bucket": bucket, "Key": key},
                ExpiresIn=3600,
            )
        except Exception as exc:
            logger.warning("Failed to mint URL for %s: %s", key, exc)
            continue
        artifacts[name] = {
            "url": url,
            "size": obj.get("Size"),
            "last_modified": obj.get("LastModified").isoformat()
            if obj.get("LastModified") else None,
        }

    has_replay = "session.cast" in artifacts
    return JSONResponse({
        "job_id": job_id,
        "artifacts": artifacts,
        "has_session_replay": has_replay,
        "replay_url": f"/jobs/{job_id}/replay" if has_replay else None,
    })


@router.get("/jobs/{job_id}/replay", response_class=HTMLResponse)
async def replay_session(job_id: str, request: Request) -> HTMLResponse:
    """Render an asciinema-player page that streams session.cast for the job."""
    s3 = request.app.state.s3_client
    bucket = request.app.state.settings.S3_BUCKET
    cast_key = f"flights/{job_id}/session.cast"

    try:
        s3.head_object(Bucket=bucket, Key=cast_key)
    except Exception:
        raise HTTPException(
            status_code=404, detail="No session recording available for this job"
        )

    try:
        cast_url = s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": bucket, "Key": cast_key},
            ExpiresIn=3600,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail="Could not mint URL") from exc

    html = f"""<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Session replay — {job_id}</title>
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/asciinema-player@3.7.1/dist/bundle/asciinema-player.css">
  <style>
    body {{ font-family: system-ui, sans-serif; margin: 2rem; background: #1a1a1a; color: #ddd; }}
    h1 {{ font-size: 1.1rem; font-weight: 500; opacity: 0.85; }}
    code {{ background: #2a2a2a; padding: 0.1rem 0.4rem; border-radius: 3px; }}
    #player {{ margin-top: 1rem; }}
  </style>
</head>
<body>
  <h1>Session replay for job <code>{job_id}</code></h1>
  <div id="player"></div>
  <script src="https://cdn.jsdelivr.net/npm/asciinema-player@3.7.1/dist/bundle/asciinema-player.min.js"></script>
  <script>
    AsciinemaPlayer.create(
      {json.dumps(cast_url)},
      document.getElementById('player'),
      {{ autoPlay: true, idleTimeLimit: 2, theme: 'monokai' }}
    );
  </script>
</body>
</html>"""
    return HTMLResponse(content=html)


@router.websocket("/jobs/{job_id}/logs")
async def stream_logs(websocket: WebSocket, job_id: str) -> None:
    """Stream log lines for a job over a WebSocket connection.

    1. Immediately replay all persisted log history.
    2. Subscribe to the Redis pub/sub channel for live lines.
    3. Send a heartbeat every 30 seconds when idle.
    4. Close once the job reaches a terminal status or the client disconnects.
    """
    await websocket.accept()

    # Grab app-state objects from the websocket's app scope
    app = websocket.app
    job_store = app.state.job_store
    redis_client = app.state.redis

    try:
        # --- 1. Replay history ---------------------------------------------------
        history = await job_store.get_log_history(job_id)
        for line in history:
            await websocket.send_text(json.dumps({"type": "log", "line": line}))

        # Check if the job is already terminal before subscribing
        job = await job_store.get_job(job_id)
        if job is None:
            await websocket.send_text(
                json.dumps({"type": "error", "message": f"Job {job_id!r} not found"})
            )
            await websocket.close()
            return

        if job.status in _TERMINAL_STATUSES:
            await websocket.send_text(
                json.dumps({"type": "done", "status": str(job.status)})
            )
            await websocket.close()
            return

        # --- 2. Subscribe to live pub/sub ----------------------------------------
        pubsub = redis_client.pubsub()
        await pubsub.subscribe(f"logs:{job_id}")

        try:
            while True:
                # --- 3. Wait for next message with heartbeat timeout ---------------
                try:
                    message: Any = await asyncio.wait_for(
                        pubsub.get_message(ignore_subscribe_messages=True, timeout=None),
                        timeout=_HEARTBEAT_TIMEOUT,
                    )
                except asyncio.TimeoutError:
                    # No log line arrived within the timeout window — send heartbeat
                    await websocket.send_text(json.dumps({"type": "heartbeat"}))
                    continue

                if message is not None and message.get("type") == "message":
                    data = message["data"]
                    if isinstance(data, bytes):
                        data = data.decode()
                    await websocket.send_text(json.dumps({"type": "log", "line": data}))

                # --- 4. Check for terminal status after each message ---------------
                job = await job_store.get_job(job_id)
                if job is not None and job.status in _TERMINAL_STATUSES:
                    await websocket.send_text(
                        json.dumps({"type": "done", "status": str(job.status)})
                    )
                    break

        finally:
            await pubsub.unsubscribe(f"logs:{job_id}")
            await pubsub.close()

    except WebSocketDisconnect:
        logger.info("WebSocket client disconnected from job %s logs", job_id)
    except Exception as exc:
        logger.error("Error streaming logs for job %s: %s", job_id, exc)
        try:
            await websocket.send_text(json.dumps({"type": "error", "message": str(exc)}))
        except Exception:
            pass
    finally:
        try:
            await websocket.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Conversion helper
# ---------------------------------------------------------------------------

def _job_to_response(job: Job) -> JobResponse:
    return JobResponse(
        job_id=str(job.id),
        status=job.status,
        created_at=job.created_at,
        started_at=job.started_at,
        completed_at=job.completed_at,
        exit_code=job.exit_code,
        error=job.error,
        artifacts_url=job.artifacts_url,
    )
