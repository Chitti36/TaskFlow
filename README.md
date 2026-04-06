# TaskFlow — Async Job Processing API

A production-pattern backend system for submitting and tracking long-running async jobs.

## Why this project

Every backend system at scale — Flipkart, Swiggy, Amazon — offloads heavy work (ML inference, report generation, email dispatch, data pipelines) to async job queues. This project implements that pattern from scratch.

## Architecture

```
Client
  │
  ├─ POST /jobs           → Enqueue job, return job_id (HTTP 202, instant)
  │
  ├─ GET  /jobs/{id}      → Poll status  (PENDING → RUNNING → DONE/FAILED)
  │
  └─ WS   /ws/{id}        → Real-time status push via WebSocket

                              ┌─────────────┐
                              │  asyncio    │
  FastAPI ──── job_queue ────▶│  Queue      │──▶ Worker 1
  (async)     (in-memory,    │             │──▶ Worker 2
               swap to Redis) │  N_WORKERS=4│──▶ Worker 3
                              └─────────────┘──▶ Worker 4
                                     │
                               SQLAlchemy ORM
                                     │
                              SQLite (dev) / PostgreSQL (prod)
```

## Key Engineering Features

| Feature | Implementation |
|---|---|
| Non-blocking job submission | HTTP 202 + asyncio.Queue |
| Real-time updates | WebSocket with 1s polling |
| Authentication | JWT with role-based tiers (free/pro/admin) |
| Rate limiting | Sliding-window per user (in-memory → Redis in prod) |
| Retry logic | Exponential back-off, max 3 retries |
| Dead-letter queue | Jobs exceeding MAX_RETRIES → DEAD status |
| Database | SQLAlchemy ORM, SQLite/PostgreSQL swappable |
| Workers | Thread pool (CPU-bound work off the event loop) |
| Admin endpoints | System stats, all-user job visibility |

## API Reference

| Method | Endpoint | Auth | Description |
|---|---|---|---|
| POST | `/auth/token` | No | Get JWT token |
| GET | `/` | No | Health check + stats |
| POST | `/jobs` | Yes | Submit a job |
| GET | `/jobs` | Yes | List jobs (filter + paginate) |
| GET | `/jobs/{id}` | Yes | Get job status/result |
| POST | `/jobs/{id}/retry` | Yes | Retry failed job |
| DELETE | `/jobs/{id}` | Yes | Cancel pending job |
| GET | `/admin/stats` | Admin | System-wide stats |
| WS | `/ws/{id}` | No | Real-time status stream |

## Job Types

| Type | Description | Simulated Duration |
|---|---|---|
| `ping` | Health check | Instant |
| `data_process` | CSV ingestion + aggregation | 1.5–4s |
| `ml_inference` | Model prediction batch | 0.5–2s |
| `report_gen` | Markdown/PDF report | 1–3s |
| `email_send` | SMTP dispatch | 0.2–0.6s |

## Setup

```bash
pip install -r requirements.txt
cd app
uvicorn main:app --reload
```

Open [http://localhost:8000/docs](http://localhost:8000/docs) for interactive API docs.

### Demo credentials

| Username | Password | Tier |
|---|---|---|
| free_user | free123 | free (5 jobs/min) |
| pro_user | pro123 | pro (60 jobs/min) |
| admin | admin123 | admin (unlimited) |

## Quick Test

```bash
# 1. Get token
TOKEN=$(curl -s -X POST localhost:8000/auth/token \
  -d "username=pro_user&password=pro123" | jq -r .access_token)

# 2. Submit a job
JOB=$(curl -s -X POST localhost:8000/jobs \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"job_type":"data_process","payload":{"rows":1000}}' | jq -r .id)

# 3. Poll status
curl -s localhost:8000/jobs/$JOB \
  -H "Authorization: Bearer $TOKEN" | jq .status

# 4. Or connect via WebSocket
wscat -c ws://localhost:8000/ws/$JOB
```

## Docker

```bash
docker-compose up
```

## Production Upgrades

| Current | Production |
|---|---|
| asyncio.Queue | Redis + Celery / RQ |
| SQLite | PostgreSQL |
| In-memory rate limiter | Redis ZADD sliding window |
| Demo user registry | PostgreSQL users table with bcrypt |
| Single process | Kubernetes horizontal pod autoscaling |

## Author

Built by **Ruthik Chitti**
