from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager

import boto3
import redis.asyncio as aioredis
import uvicorn
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from config import Settings
from queue_client import QueueClient
from routes.health import router as health_router
from routes.jobs import router as jobs_router
from store import JobStore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Lifespan — set up and tear down shared resources
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()
    app.state.settings = settings

    # Redis client (shared across all requests)
    redis_client = aioredis.from_url(
        settings.REDIS_URL,
        encoding="utf-8",
        decode_responses=False,  # keep as bytes so store.py can handle both
    )
    app.state.redis = redis_client

    # Higher-level abstractions
    app.state.job_store = JobStore(redis_client)
    app.state.queue_client = QueueClient(settings)

    # S3 client used by the artifacts/replay endpoints to mint fresh pre-signed
    # URLs (so we don't depend on a stored URL that may have expired).
    s3_kwargs = {"region_name": settings.AWS_REGION}
    if settings.AWS_ENDPOINT_URL:
        s3_kwargs["endpoint_url"] = settings.AWS_ENDPOINT_URL
    app.state.s3_client = boto3.client("s3", **s3_kwargs)

    logger.info("Startup complete — connected to Redis at %s", settings.REDIS_URL)

    yield

    # Teardown
    await redis_client.aclose()
    logger.info("Shutdown complete — Redis connection closed")


# ---------------------------------------------------------------------------
# Application factory
# ---------------------------------------------------------------------------

app = FastAPI(
    title="Code Sandbox API",
    description="Submit, track, and stream output from sandboxed code execution jobs.",
    version="1.0.0",
    lifespan=lifespan,
)

# --- CORS (permissive for dev — tighten in production) ---------------------
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# --- Request-logging middleware --------------------------------------------
@app.middleware("http")
async def log_requests(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    duration_ms = (time.perf_counter() - start) * 1000
    logger.info(
        "%s %s -> %d (%.1f ms)",
        request.method,
        request.url.path,
        response.status_code,
        duration_ms,
    )
    return response


# --- Global exception handler ---------------------------------------------
@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.exception("Unhandled exception on %s %s", request.method, request.url.path)
    return JSONResponse(status_code=500, content={"error": str(exc)})


# --- Routers ---------------------------------------------------------------
app.include_router(jobs_router)
app.include_router(health_router)


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info",
    )
