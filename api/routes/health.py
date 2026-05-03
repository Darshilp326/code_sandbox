from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter()


@router.get("/health")
async def health_check(request: Request) -> JSONResponse:
    """Return service health, including a Redis liveness check."""
    redis_client = request.app.state.redis

    redis_status = "ok"
    try:
        await redis_client.ping()
    except Exception:
        redis_status = "error"

    return JSONResponse(
        {
            "status": "ok",
            "redis": redis_status,
            "timestamp": datetime.utcnow().isoformat() + "Z",
        }
    )
