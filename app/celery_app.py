"""Celery app — Redis-backed task queue for the two async workloads the design calls out:

  1. Long-running orchestration offload (future): enqueue a 2-5s /query so the API tier
     isn't blocked on Google/LLM I/O.
  2. Pre-computation: the 15-min background sync that keeps pgvector fresh (Celery Beat).

Run a worker:   celery -A app.celery_app.celery_app worker --loglevel=info
Run the beat:   celery -A app.celery_app.celery_app beat   --loglevel=info

Both broker and result backend are Redis (same instance as the cache — different logical
use). If no worker is running, enqueues still succeed (the task waits in the Redis list),
and the API falls back to in-process execution where it must.
"""
from __future__ import annotations

from celery import Celery

from app.config import settings

celery_app = Celery(
    "orchestrator",
    broker=settings.redis_url,
    backend=settings.redis_url,
    include=["app.tasks"],
)

celery_app.conf.update(
    task_track_started=True,          # surface a STARTED state so the UI shows "active"
    task_time_limit=120,
    task_soft_time_limit=100,
    worker_prefetch_multiplier=1,     # fair dispatch for long tasks
    result_expires=3600,
)

# Pre-computation: refresh every connected user's cache every 15 minutes.
celery_app.conf.beat_schedule = {
    "sync-all-users-every-15-min": {
        "task": "sync_all_users",
        "schedule": 15 * 60.0,
    },
}
