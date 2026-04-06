"""
SQLAlchemy ORM models + Pydantic schemas for TaskFlow.

Design decisions:
- SQLite for portability (swap to PostgreSQL in production via DATABASE_URL env var).
- Separate ORM models (DB) from Pydantic schemas (API) to keep concerns isolated.
- Job status follows a strict state machine:
    PENDING → RUNNING → DONE
                     ↘ FAILED → PENDING (on retry, up to MAX_RETRIES)
"""

from __future__ import annotations

import enum
from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field
from sqlalchemy import Column, DateTime, Enum, Integer, String, Text, func
from sqlalchemy.orm import DeclarativeBase


# ─── ORM base ────────────────────────────────────────────────────────────────
class Base(DeclarativeBase):
    pass


# ─── Job status state machine ─────────────────────────────────────────────────
class JobStatus(str, enum.Enum):
    PENDING  = "pending"
    RUNNING  = "running"
    DONE     = "done"
    FAILED   = "failed"
    DEAD     = "dead"   # exceeded MAX_RETRIES — moved to dead-letter


# ─── ORM model ───────────────────────────────────────────────────────────────
class Job(Base):
    __tablename__ = "jobs"

    id          = Column(String, primary_key=True, index=True)
    owner       = Column(String, nullable=False, index=True)
    job_type    = Column(String, nullable=False)
    status      = Column(Enum(JobStatus), default=JobStatus.PENDING, nullable=False, index=True)
    payload     = Column(Text, nullable=True)    # JSON string
    result      = Column(Text, nullable=True)    # JSON string
    error       = Column(Text, nullable=True)
    retries     = Column(Integer, default=0)
    created_at  = Column(DateTime, server_default=func.now())
    updated_at  = Column(DateTime, server_default=func.now(), onupdate=func.now())
    started_at  = Column(DateTime, nullable=True)
    finished_at = Column(DateTime, nullable=True)


# ─── Pydantic schemas ─────────────────────────────────────────────────────────
JOB_TYPES = ["data_process", "ml_inference", "report_gen", "email_send", "ping"]
MAX_RETRIES = 3


class JobCreate(BaseModel):
    job_type: str = Field(..., description=f"One of: {JOB_TYPES}")
    payload:  Optional[dict] = Field(default=None, description="Job-specific input data")

    class Config:
        json_schema_extra = {
            "example": {
                "job_type": "data_process",
                "payload": {"rows": 1000, "operation": "aggregate"}
            }
        }


class JobResponse(BaseModel):
    id:          str
    owner:       str
    job_type:    str
    status:      JobStatus
    payload:     Optional[dict]
    result:      Optional[dict]
    error:       Optional[str]
    retries:     int
    created_at:  Optional[datetime]
    updated_at:  Optional[datetime]
    started_at:  Optional[datetime]
    finished_at: Optional[datetime]

    class Config:
        from_attributes = True


class JobListResponse(BaseModel):
    total:  int
    jobs:   list[JobResponse]


class RetryResponse(BaseModel):
    job_id:  str
    message: str
    retries: int
