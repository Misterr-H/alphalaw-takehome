"""Celery tasks + a status probe for the observability panel.

The sync pipeline is async (asyncpg). Celery workers are sync processes, so each task
drives the coroutine with ``asyncio.run`` on a *fresh* engine — asyncpg connections are
bound to the event loop that created them, and reusing the app-wide engine across a new
loop per task raises "attached to a different loop". A per-task engine sidesteps that.
"""
from __future__ import annotations

import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.celery_app import celery_app
from app.config import settings
from app.ingest import sync_user


def _run(coro):
    """Run a coroutine on a throwaway engine bound to this task's fresh event loop."""
    async def _wrapped():
        engine = create_async_engine(settings.database_url, pool_pre_ping=True)
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessionmaker() as session:
                return await coro(session)
        finally:
            await engine.dispose()

    return asyncio.run(_wrapped())


@celery_app.task(name="sync_user", bind=True)
def sync_user_task(self, user_id: str) -> dict:
    """Background sync of one user's Gmail/Calendar/Drive → embeddings → pgvector."""
    counts = _run(lambda s: sync_user(s, user_id))
    return {"user_id": user_id, "counts": counts}


@celery_app.task(name="sync_all_users")
def sync_all_users_task() -> dict:
    """Beat entrypoint: fan out a per-user sync task for every connected account."""
    async def _ids(session):
        rows = (await session.execute(text("SELECT id FROM users"))).all()
        return [str(r.id) for r in rows]

    ids = _run(_ids)
    for uid in ids:
        sync_user_task.delay(uid)
    return {"enqueued": len(ids)}


# --------------------------------------------------------------------------- #
# Status probe (blocking — the endpoint calls it via asyncio.to_thread)
# --------------------------------------------------------------------------- #
def celery_status() -> dict:
    """Queue depth + live/active tasks for the observability panel. Never raises."""
    out: dict = {"available": False, "workers": 0, "queued": 0, "active": [], "reserved": 0}
    try:
        insp = celery_app.control.inspect(timeout=0.6)
        active = insp.active() or {}
        reserved = insp.reserved() or {}
        out["workers"] = len(active)
        out["available"] = len(active) > 0
        out["reserved"] = sum(len(v) for v in reserved.values())
        for worker, tasks in active.items():
            for t in tasks:
                out["active"].append({"name": t.get("name"), "id": (t.get("id") or "")[:8], "worker": worker})
    except Exception as e:  # noqa: BLE001
        out["error"] = str(e)
    # Broker queue depth = length of the default Redis list "celery".
    try:
        import redis as _redis
        rc = _redis.from_url(settings.redis_url)
        out["queued"] = rc.llen("celery")
        out["broker_up"] = True
    except Exception:  # noqa: BLE001
        out["broker_up"] = False
    return out
