"""
Job handler registry.

Each handler simulates a real long-running task.
In production these would call actual services (ML models, data pipelines, email APIs).

Design: handlers are plain functions (not async) — they run in a thread pool
so they can safely block without freezing the event loop.
"""

import json
import random
import time
from typing import Any, Optional


def handle_ping(payload: Optional[dict]) -> dict:
    """Instant health-check job. Verifies the worker is alive."""
    return {"message": "pong", "echo": payload}


def handle_data_process(payload: Optional[dict]) -> dict:
    """
    Simulates a data processing pipeline:
    ingest → validate → transform → aggregate → emit result.
    """
    rows      = (payload or {}).get("rows", 500)
    operation = (payload or {}).get("operation", "aggregate")

    stages = ["ingesting", "validating", "transforming", "aggregating"]
    for stage in stages:
        time.sleep(random.uniform(0.3, 0.8))   # simulate I/O work

    return {
        "rows_processed":  rows,
        "operation":       operation,
        "nulls_removed":   random.randint(0, rows // 10),
        "output_rows":     rows - random.randint(0, rows // 20),
        "processing_time": f"{random.uniform(1.5, 4.0):.2f}s",
    }


def handle_ml_inference(payload: Optional[dict]) -> dict:
    """
    Simulates ML model inference:
    load model → preprocess input → run inference → post-process.
    """
    model_name = (payload or {}).get("model", "churn_predictor_v2")
    inputs     = (payload or {}).get("inputs", [{"feature_a": 1, "feature_b": 0}])

    time.sleep(random.uniform(0.5, 1.5))   # model load time
    time.sleep(random.uniform(0.1, 0.3) * len(inputs))  # inference time

    predictions = [
        {
            "input_idx":   i,
            "prediction":  random.choice(["positive", "negative"]),
            "confidence":  round(random.uniform(0.6, 0.99), 3),
        }
        for i in range(len(inputs))
    ]

    return {
        "model":       model_name,
        "n_inputs":    len(inputs),
        "predictions": predictions,
        "latency_ms":  round(random.uniform(80, 400), 1),
    }


def handle_report_gen(payload: Optional[dict]) -> dict:
    """
    Simulates generating a structured report (PDF/Markdown).
    """
    title    = (payload or {}).get("title", "Untitled Report")
    sections = (payload or {}).get("sections", ["summary", "details", "conclusion"])

    time.sleep(random.uniform(1.0, 3.0))   # report generation time

    return {
        "report_title":   title,
        "sections_built": sections,
        "word_count":     random.randint(800, 3000),
        "download_url":   f"/reports/{title.lower().replace(' ', '_')}.pdf",
    }


def handle_email_send(payload: Optional[dict]) -> dict:
    """
    Simulates sending an email via an SMTP/SES provider.
    """
    to      = (payload or {}).get("to", "user@example.com")
    subject = (payload or {}).get("subject", "Notification")

    time.sleep(random.uniform(0.2, 0.6))   # SMTP round-trip

    # Simulate occasional delivery failure (5% chance)
    if random.random() < 0.05:
        raise RuntimeError(f"SMTP delivery failed for {to}: connection timeout")

    return {
        "to":         to,
        "subject":    subject,
        "status":     "delivered",
        "message_id": f"msg_{random.randint(100000, 999999)}",
    }


# ─── Registry ─────────────────────────────────────────────────────────────────
HANDLERS = {
    "ping":         handle_ping,
    "data_process": handle_data_process,
    "ml_inference": handle_ml_inference,
    "report_gen":   handle_report_gen,
    "email_send":   handle_email_send,
}


def execute_job(job_type: str, payload: Optional[dict]) -> dict:
    handler = HANDLERS.get(job_type)
    if not handler:
        raise ValueError(f"Unknown job type: '{job_type}'. Valid types: {list(HANDLERS.keys())}")
    return handler(payload)
