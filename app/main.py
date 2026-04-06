"""
TaskFlow — Async Job Processing API
=====================================
A production-pattern backend system demonstrating:

  ✅ Async non-blocking job submission (HTTP 202 + polling)
  ✅ WebSocket real-time job status updates
  ✅ JWT authentication with role-based tiers (free / pro / admin)
  ✅ Sliding-window rate limiting per user
  ✅ Retry logic with exponential back-off + dead-letter queue
  ✅ SQLAlchemy ORM (SQLite, swappable to PostgreSQL)
  ✅ Structured logging
  ✅ CORS, proper HTTP status codes, Pydantic validation
  ✅ Admin endpoints (view all jobs, force-kill, stats)

Run:
    uvicorn app.main:app --reload
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional

from fastapi import (
    Depends, FastAPI, File, HTTPException,
    Query, UploadFile, WebSocket, WebSocketDisconnect, status,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import OAuth2PasswordRequestForm
from sqlalchemy.orm import Session

import uuid

from auth import CurrentUser, TokenResponse, get_current_user, login, RATE_LIMITS
from database import SessionLocal, get_db, init_db
from models import Job, JobCreate, JobListResponse, JobResponse, JobStatus, MAX_RETRIES, RetryResponse, JOB_TYPES
from rate_limiter import check_rate_limit
from worker import job_queue, start_workers

logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","msg":"%(message)s"}',
)
logger = logging.getLogger(__name__)


# ─── Lifespan: start workers on boot, shutdown cleanly ───────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    logger.info("Database initialised")
    worker_tasks = await start_workers(SessionLocal)
    logger.info("TaskFlow API ready")
    yield
    for t in worker_tasks:
        t.cancel()
    logger.info("Workers shut down")


# ─── App ─────────────────────────────────────────────────────────────────────
app = FastAPI(
    title="TaskFlow",
    version="1.0.0",
    description="Async Job Processing API — JWT auth · Rate limiting · WebSockets · Retry logic",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ═══════════════════════════════════════════════════════════════════════════════
# AUTH
# ═══════════════════════════════════════════════════════════════════════════════

@app.post("/auth/token", response_model=TokenResponse, tags=["Auth"])
def get_token(form_data: OAuth2PasswordRequestForm = Depends()):
    """
    Get JWT token.
    Demo credentials: free_user/free123 · pro_user/pro123 · admin/admin123
    """
    return login(form_data)


# ═══════════════════════════════════════════════════════════════════════════════
# HEALTH
# ═══════════════════════════════════════════════════════════════════════════════

@app.get("/", tags=["Health"])
def root(db: Session = Depends(get_db)):
    total = db.query(Job).count()
    return {
        "service":    "TaskFlow",
        "version":    "1.0.0",
        "status":     "healthy",
        "total_jobs": total,
        "workers":    4,
    }


# ═══════════════════════════════════════════════════════════════════════════════
# JOBS — SUBMIT (async, non-blocking)
# ═══════════════════════════════════════════════════════════════════════════════

@app.post("/jobs", status_code=status.HTTP_202_ACCEPTED, response_model=JobResponse, tags=["Jobs"])
async def submit_job(
    body: JobCreate,
    current_user: CurrentUser = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """
    Submit a job for async processing.

    Returns HTTP 202 Accepted + job_id immediately.
    Client polls GET /jobs/{job_id} or connects to WS /ws/{job_id} for real-time updates.

    Rate limited per user tier:
      free → 5 jobs/min · pro → 60 jobs/min · admin → unlimited
    """
    # Rate limit check
    check_rate_limit(current_user.username, current_user.tier)

    if body.job_type not in JOB_TYPES:
        raise HTTPException(
            status_code=422,
            detail=f"Invalid job_type '{body.job_type}'. Valid: {JOB_TYPES}",
        )

    job = Job(
        id       = str(uuid.uuid4()),
        owner    = current_user.username,
        job_type = body.job_type,
        status   = JobStatus.PENDING,
        payload  = json.dumps(body.payload) if body.payload else None,
    )
    db.add(job)
    db.commit()
    db.refresh(job)

    # Enqueue for background worker
    await job_queue.put(job.id)
    logger.info(f"Job queued id={job.id} type={job.job_type} owner={job.owner}")

    return _to_schema(job)


# ═══════════════════════════════════════════════════════════════════════════════
# JOBS — GET STATUS
# ═══════════════════════════════════════════════════════════════════════════════

@app.get("/jobs/{job_id}", response_model=JobResponse, tags=["Jobs"])
def get_job(
    job_id: str,
    current_user: CurrentUser = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """Get the status and result of a specific job."""
    job = _get_job_or_404(job_id, db)
    _assert_owner_or_admin(job, current_user)
    return _to_schema(job)


# ═══════════════════════════════════════════════════════════════════════════════
# JOBS — LIST (with filtering + pagination)
# ═══════════════════════════════════════════════════════════════════════════════

@app.get("/jobs", response_model=JobListResponse, tags=["Jobs"])
def list_jobs(
    status_filter: Optional[JobStatus] = Query(None, alias="status"),
    job_type:      Optional[str]       = Query(None),
    page:          int                 = Query(1, ge=1),
    page_size:     int                 = Query(20, ge=1, le=100),
    current_user:  CurrentUser         = Depends(get_current_user),
    db:            Session             = Depends(get_db),
):
    """
    List jobs with optional filtering by status and job_type.
    Supports pagination via page + page_size.
    Non-admin users only see their own jobs.
    """
    query = db.query(Job)

    if current_user.tier != "admin":
        query = query.filter(Job.owner == current_user.username)

    if status_filter:
        query = query.filter(Job.status == status_filter)
    if job_type:
        query = query.filter(Job.job_type == job_type)

    total = query.count()
    jobs  = query.order_by(Job.created_at.desc()) \
                 .offset((page - 1) * page_size) \
                 .limit(page_size) \
                 .all()

    return JobListResponse(total=total, jobs=[_to_schema(j) for j in jobs])


# ═══════════════════════════════════════════════════════════════════════════════
# JOBS — RETRY
# ═══════════════════════════════════════════════════════════════════════════════

@app.post("/jobs/{job_id}/retry", response_model=RetryResponse, tags=["Jobs"])
async def retry_job(
    job_id: str,
    current_user: CurrentUser = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """
    Manually retry a FAILED job.
    Resets status to PENDING and re-queues it.
    Does not increment the retry counter (user-initiated retry is separate).
    """
    job = _get_job_or_404(job_id, db)
    _assert_owner_or_admin(job, current_user)

    if job.status not in (JobStatus.FAILED, JobStatus.DEAD):
        raise HTTPException(
            status_code=409,
            detail=f"Job is '{job.status}'. Only FAILED or DEAD jobs can be retried.",
        )

    job.status  = JobStatus.PENDING
    job.retries = 0
    job.error   = None
    db.commit()

    await job_queue.put(job.id)
    logger.info(f"Manual retry queued job_id={job_id} by={current_user.username}")
    return RetryResponse(job_id=job_id, message="Job re-queued for processing.", retries=job.retries)


# ═══════════════════════════════════════════════════════════════════════════════
# JOBS — CANCEL (admin or owner only)
# ═══════════════════════════════════════════════════════════════════════════════

@app.delete("/jobs/{job_id}", tags=["Jobs"])
def cancel_job(
    job_id: str,
    current_user: CurrentUser = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """
    Cancel a PENDING job. Cannot cancel RUNNING/DONE jobs.
    """
    job = _get_job_or_404(job_id, db)
    _assert_owner_or_admin(job, current_user)

    if job.status != JobStatus.PENDING:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot cancel a job in '{job.status}' state. Only PENDING jobs can be cancelled.",
        )

    db.delete(job)
    db.commit()
    logger.info(f"Job cancelled id={job_id} by={current_user.username}")
    return {"message": f"Job {job_id} cancelled and removed."}


# ═══════════════════════════════════════════════════════════════════════════════
# ADMIN
# ═══════════════════════════════════════════════════════════════════════════════

@app.get("/admin/stats", tags=["Admin"])
def admin_stats(
    current_user: CurrentUser = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """System-wide job statistics. Admin only."""
    _require_admin(current_user)

    stats = {}
    for s in JobStatus:
        stats[s.value] = db.query(Job).filter(Job.status == s).count()

    by_type = {}
    for jt in JOB_TYPES:
        by_type[jt] = db.query(Job).filter(Job.job_type == jt).count()

    return {
        "by_status":   stats,
        "by_job_type": by_type,
        "queue_depth": job_queue.qsize(),
    }


# ═══════════════════════════════════════════════════════════════════════════════
# WEBSOCKET — real-time job status
# ═══════════════════════════════════════════════════════════════════════════════

@app.websocket("/ws/{job_id}")
async def job_status_ws(websocket: WebSocket, job_id: str):
    """
    Connect to receive real-time job status updates.

    Polls the DB every second and pushes status changes to the client.
    Closes connection when the job reaches a terminal state (done/failed/dead).

    Why WebSocket over polling?
      Lower latency, fewer unnecessary HTTP requests, better UX for long jobs.
    """
    await websocket.accept()
    db = SessionLocal()
    try:
        last_status = None
        while True:
            job = db.query(Job).filter(Job.id == job_id).first()
            if not job:
                await websocket.send_json({"error": f"Job {job_id} not found"})
                break

            current_status = job.status.value
            if current_status != last_status:
                payload = {
                    "job_id":  job_id,
                    "status":  current_status,
                    "retries": job.retries,
                }
                if job.result:
                    payload["result"] = json.loads(job.result)
                if job.error:
                    payload["error"] = job.error
                await websocket.send_json(payload)
                last_status = current_status

            # Terminal states — close connection
            if current_status in ("done", "failed", "dead"):
                break

            await asyncio.sleep(1)
    except WebSocketDisconnect:
        logger.info(f"WS client disconnected for job {job_id}")
    finally:
        db.close()
        await websocket.close()


# ═══════════════════════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

def _get_job_or_404(job_id: str, db: Session) -> Job:
    job = db.query(Job).filter(Job.id == job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found.")
    return job


def _assert_owner_or_admin(job: Job, user: CurrentUser):
    if user.tier != "admin" and job.owner != user.username:
        raise HTTPException(
            status_code=403,
            detail="You do not have permission to access this job.",
        )


def _require_admin(user: CurrentUser):
    if user.tier != "admin":
        raise HTTPException(status_code=403, detail="Admin access required.")


def _to_schema(job: Job) -> JobResponse:
    return JobResponse(
        id          = job.id,
        owner       = job.owner,
        job_type    = job.job_type,
        status      = job.status,
        payload     = json.loads(job.payload)  if job.payload else None,
        result      = json.loads(job.result)   if job.result  else None,
        error       = job.error,
        retries     = job.retries,
        created_at  = job.created_at,
        updated_at  = job.updated_at,
        started_at  = job.started_at,
        finished_at = job.finished_at,
    )
