from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field


class JobPriority(str, Enum):
    HIGH = "high"
    STANDARD = "standard"


class JobStatus(str, Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"
    KILLED = "KILLED"


class ResourceLimits(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    cpu: float = Field(default=0.5, ge=0.0, le=4.0)
    memory_mb: int = Field(default=512, ge=1, le=8192)
    timeout_seconds: int = Field(default=300, ge=1, le=600)


class JobPayload(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    type: str = Field(..., pattern="^(shell|python|script)$")
    code: str
    env: dict = Field(default_factory=dict)
    resources: ResourceLimits = Field(default_factory=ResourceLimits)


class JobRequest(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    user_id: str
    priority: JobPriority = JobPriority.STANDARD
    payload: JobPayload


class Job(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    id: uuid.UUID = Field(default_factory=uuid.uuid4)
    user_id: str
    priority: JobPriority
    payload: JobPayload
    status: JobStatus = JobStatus.QUEUED
    created_at: datetime = Field(default_factory=datetime.utcnow)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    exit_code: Optional[int] = None
    error: Optional[str] = None
    artifacts_url: Optional[str] = None
    executor_id: Optional[str] = None


class JobResponse(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    job_id: str
    status: JobStatus
    created_at: datetime
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    exit_code: Optional[int] = None
    error: Optional[str] = None
    artifacts_url: Optional[str] = None
