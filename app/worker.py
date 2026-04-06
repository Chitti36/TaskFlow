"""
Background worker — processes jobs from the in-memory queue.

Architecture
------------
- asyncio.Queue acts as the job queue (replace with Redis/Celery in production).
- N_WORKERS coroutines run concurrently, each picking jobs from the queue.
- Jobs update their DB record at each state transition (PENDING→RUNNING→DONE/FAILED).
- Failed jobs are retried up to MAX_RETRIES with exponential back-off.
- After MAX_RETRIES the job is moved to DEAD status (dead-letter queue pattern).

Why this matters in interviews:
  "The worker pattern decouples job acceptance from execution.
   The API always responds in <10ms. Slow jobs run independently.
   If a worker crashes, the job stays RUNNING and an operator can reset it."
"""

import asyncio
import json
import logging
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

from models import Job, JobStatus, MAX_RETRIES
from job_handlers import execute_job

logger   = logging.getLogger(__name__)
job_queue: asyncio.Queue = asyncio.Queue()
_executor = ThreadPoolExecutor(max_workers=4)

N_WORKERS = 4


async def _process_one(job_id: str, db_factory):
    """Process a single job. Handles retries and dead-letter logic."""
    db = db_factory()
    try:
        job = db.query(Job).filter(Job.id == job_id).first()
        if not job:
            logger.warning(f"Job {job_id} not found in DB — skipping")
            return

        # State transition: PENDING → RUNNING
        job.status     = JobStatus.RUNNING
        job.started_at = datetime.utcnow()
        db.commit()
        logger.info(f"[worker] Started job_id={job_id} type={job.job_type} attempt={job.retries+1}")

        payload = json.loads(job.payload) if job.payload else None

        # Run blocking handler in thread pool — never blocks the event loop
        loop   = asyncio.get_event_loop()
        result = await loop.run_in_executor(
            _executor,
            execute_job,
            job.job_type,
            payload,
        )

        # State transition: RUNNING → DONE
        job.status      = JobStatus.DONE
        job.result      = json.dumps(result)
        job.finished_at = datetime.utcnow()
        db.commit()
        logger.info(f"[worker] Completed job_id={job_id}")

    except Exception as exc:
        # Refresh job from DB in case of concurrent modification
        db.expire_all()
        job = db.query(Job).filter(Job.id == job_id).first()
        if not job:
            return

        job.retries += 1
        job.error    = str(exc)

        if job.retries >= MAX_RETRIES:
            job.status      = JobStatus.DEAD
            job.finished_at = datetime.utcnow()
            logger.error(f"[worker] Job {job_id} DEAD after {job.retries} retries: {exc}")
        else:
            # Exponential back-off before re-queuing
            backoff = 2 ** job.retries
            job.status = JobStatus.FAILED
            db.commit()
            logger.warning(f"[worker] Job {job_id} FAILED attempt={job.retries}, retrying in {backoff}s")
            await asyncio.sleep(backoff)
            job.status = JobStatus.PENDING
            db.commit()
            await job_queue.put(job_id)
            return

        db.commit()
    finally:
        db.close()


async def worker_loop(db_factory):
    """Coroutine: continuously pulls job IDs from the queue and processes them."""
    while True:
        job_id = await job_queue.get()
        try:
            await _process_one(job_id, db_factory)
        except Exception as exc:
            logger.exception(f"[worker] Unhandled error for job {job_id}: {exc}")
        finally:
            job_queue.task_done()


async def start_workers(db_factory):
    """Launch N_WORKERS background coroutines. Call once at app startup."""
    tasks = [asyncio.create_task(worker_loop(db_factory)) for _ in range(N_WORKERS)]
    logger.info(f"[worker] {N_WORKERS} workers started")
    return tasks
