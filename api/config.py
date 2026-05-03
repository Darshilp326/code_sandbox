from __future__ import annotations

from typing import Optional

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    REDIS_URL: str = "redis://localhost:6379"

    AWS_REGION: str = "us-east-1"
    AWS_ENDPOINT_URL: Optional[str] = None  # Set this for LocalStack

    SQS_HIGH_QUEUE_URL: str
    SQS_STANDARD_QUEUE_URL: str

    S3_BUCKET: str = "codesandbox-artifacts"

    ENVIRONMENT: str = "local"  # "local" | "aws"

    API_KEY_HEADER: str = "X-API-Key"

    MAX_JOBS_PER_USER_PER_MINUTE: int = 10
