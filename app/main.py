"""FastAPI app — Milestone 1 surface.

Endpoints:
  GET  /health                 liveness
  GET  /auth/google            begin OAuth (redirects to Google)
  GET  /auth/google/callback   exchange code, store encrypted tokens, kick off sync
  POST /sync/trigger           re-sync a user's Gmail/Calendar/Drive
  GET  /sync/status            last sync time + item counts per service
  GET  /search                 quick check that vector search works (dev helper)

Milestone 2 adds:
  POST /api/v1/query           intent -> planner DAG -> parallel agents -> synthesis
"""
import asyncio
import json
from pathlib import Path

from fastapi import (
    BackgroundTasks, Depends, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect,
)
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, RedirectResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app import cache, testdata
from app.crypto import encrypt
from app.db import SessionLocal, get_session
from app.google.oauth import auth_url, exchange_code, expiry_utc, get_user_email
from app.ingest import sync_user
from app.orchestrator.pipeline import handle_query
from app.orchestrator.schemas import QueryRequest, QueryResponse
from app.search import semantic_search
from app.tasks import celery_status, sync_user_task

app = FastAPI(title="AlphaLaw Workspace Orchestrator", version="0.1.0")

_STATIC = Path(__file__).parent / "static"


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
async def _resolve_user_id(session: AsyncSession, email: str | None) -> str:
    """Look up a user by email, or fall back to the most recently connected one
    (convenient for single-account local dev)."""
    if email:
        row = (
            await session.execute(
                text("SELECT id FROM users WHERE email = :email"), {"email": email}
            )
        ).first()
    else:
        # Most recently connected REAL account — never the seeded test workspace, or a stray
        # test user (created during eval/testing) would shadow the user's real Gmail.
        row = (
            await session.execute(
                text("SELECT id FROM users WHERE email != :test ORDER BY created_at DESC LIMIT 1"),
                {"test": testdata.TEST_EMAIL},
            )
        ).first()
    if row is None:
        raise HTTPException(status_code=404, detail="no connected user; hit /auth/google first")
    return str(row.id)


async def _run_sync(user_id: str) -> None:
    """Background task — owns its own DB session."""
    async with SessionLocal() as session:
        await sync_user(session, user_id)


# --------------------------------------------------------------------------- #
# Health
# --------------------------------------------------------------------------- #
@app.get("/health")
async def health():
    return {"status": "ok"}


# --------------------------------------------------------------------------- #
# OAuth
# --------------------------------------------------------------------------- #
@app.get("/auth/google")
async def google_login():
    url, _state = auth_url()  # TODO(M2): persist `state` in Redis for CSRF protection
    return RedirectResponse(url)


@app.get("/auth/google/callback")
async def google_callback(
    background: BackgroundTasks,
    code: str = Query(...),
    session: AsyncSession = Depends(get_session),
):
    creds = exchange_code(code)
    email = get_user_email(creds)

    row = (
        await session.execute(
            text(
                """
                INSERT INTO users (email, access_token_enc, refresh_token_enc, token_expiry)
                VALUES (:email, :access, :refresh, :expiry)
                ON CONFLICT (email) DO UPDATE SET
                    access_token_enc = EXCLUDED.access_token_enc,
                    refresh_token_enc = COALESCE(EXCLUDED.refresh_token_enc, users.refresh_token_enc),
                    token_expiry = EXCLUDED.token_expiry
                RETURNING id
                """
            ),
            {
                "email": email,
                "access": encrypt(creds.token),
                "refresh": encrypt(creds.refresh_token),
                "expiry": expiry_utc(creds),
            },
        )
    ).first()
    await session.commit()

    user_id = str(row.id)
    background.add_task(_run_sync, user_id)  # start pulling data immediately
    return {"status": "connected", "email": email, "user_id": user_id, "sync": "started"}


# --------------------------------------------------------------------------- #
# Sync
# --------------------------------------------------------------------------- #
@app.post("/sync/trigger")
async def sync_trigger(
    background: BackgroundTasks,
    email: str | None = Query(None),
    session: AsyncSession = Depends(get_session),
):
    """Enqueue a background sync on the Celery queue. Falls back to an in-process
    task if the broker is unreachable, so a dev run without a worker still syncs."""
    user_id = await _resolve_user_id(session, email)
    try:
        task = sync_user_task.delay(user_id)
        return {"status": "queued", "via": "celery", "task_id": task.id, "user_id": user_id}
    except Exception as e:  # noqa: BLE001 — broker down ⇒ degrade to in-process
        background.add_task(_run_sync, user_id)
        return {"status": "sync_started", "via": "background_tasks", "note": str(e), "user_id": user_id}


@app.get("/sync/status")
async def sync_status(
    email: str | None = Query(None),
    session: AsyncSession = Depends(get_session),
):
    user_id = await _resolve_user_id(session, email)
    rows = (
        await session.execute(
            text(
                "SELECT service, last_synced_at, item_count FROM sync_status "
                "WHERE user_id = (:id)::uuid ORDER BY service"
            ),
            {"id": user_id},
        )
    ).mappings().all()
    return {"user_id": user_id, "services": [dict(r) for r in rows]}


# --------------------------------------------------------------------------- #
# Orchestrator — the Milestone 2 surface
# --------------------------------------------------------------------------- #
@app.post("/api/v1/query", response_model=QueryResponse)
async def query_endpoint(
    body: QueryRequest,
    email: str | None = Query(None, description="which connected account (defaults to most recent)"),
    test: bool = Query(False, description="run against the seeded test workspace (no real Google)"),
    session: AsyncSession = Depends(get_session),
):
    """Natural-language query across Gmail/Calendar/Drive.

    `conversation_id` threads turns for context ("that email…"); omit it to start a new
    thread (the id is returned). `confirm=true` opts into executing write actions
    (draft/send/create/delete/share) — otherwise they come back as proposed dry-runs.
    `test=true` runs against the seeded test workspace and simulates writes there.
    """
    user_id = (await testdata.get_or_create_test_user(session)) if test \
        else await _resolve_user_id(session, email)
    return await handle_query(
        session, user_id, body.query, body.conversation_id, body.confirm,
        confirm_pending=body.confirm_pending, cancel_pending=body.cancel_pending,
        test_mode=test,
    )


@app.websocket("/api/v1/query/stream")
async def query_stream(ws: WebSocket):
    """Streaming variant: the client sends {query, conversation_id?, confirm?, email?}
    and receives a live event stream (thinking, intent, plan, node_start/node_end,
    synthesis tokens, final). Writes are serialized through a queue so the concurrent
    DAG nodes never race on the socket."""
    await ws.accept()
    queue: asyncio.Queue = asyncio.Queue()

    async def emit(ev: dict):
        await queue.put(ev)

    async def writer():
        while True:
            ev = await queue.get()
            if ev is None:
                break
            await ws.send_json(ev)

    writer_task = asyncio.create_task(writer())
    try:
        req = await ws.receive_json()
        test = bool(req.get("test", False))
        async with SessionLocal() as session:
            user_id = (await testdata.get_or_create_test_user(session)) if test \
                else await _resolve_user_id(session, req.get("email"))
            resp = await handle_query(
                session, user_id, req.get("query", ""), req.get("conversation_id"),
                bool(req.get("confirm", False)), emit=emit,
                confirm_pending=bool(req.get("confirm_pending", False)),
                cancel_pending=bool(req.get("cancel_pending", False)),
                test_mode=test,
            )
            await queue.put({"type": "final", "data": jsonable_encoder(resp)})
    except WebSocketDisconnect:
        pass
    except Exception as e:  # noqa: BLE001 — surface any failure to the client
        await queue.put({"type": "error", "message": str(e)})
    finally:
        await queue.put(None)
        await writer_task
        try:
            await ws.close()
        except Exception:  # noqa: BLE001
            pass


# --------------------------------------------------------------------------- #
# Conversation history (backs the chat sidebar)
# --------------------------------------------------------------------------- #
@app.get("/api/v1/conversations")
async def list_conversations(
    email: str | None = Query(None),
    test: bool = Query(False),
    session: AsyncSession = Depends(get_session),
):
    user_id = (await testdata.get_or_create_test_user(session)) if test \
        else await _resolve_user_id(session, email)
    rows = (
        await session.execute(
            text(
                """
                SELECT thread_id::text AS thread_id,
                       max(created_at) AS last_at,
                       count(*) AS turns,
                       (array_agg(query ORDER BY created_at))[1] AS title
                FROM conversations
                WHERE user_id = (:uid)::uuid AND thread_id IS NOT NULL
                GROUP BY thread_id
                ORDER BY last_at DESC
                LIMIT 50
                """
            ),
            {"uid": user_id},
        )
    ).mappings().all()
    return {"threads": [dict(r) for r in rows]}


@app.get("/api/v1/conversations/{thread_id}")
async def get_conversation(
    thread_id: str,
    email: str | None = Query(None),
    test: bool = Query(False),
    session: AsyncSession = Depends(get_session),
):
    user_id = (await testdata.get_or_create_test_user(session)) if test \
        else await _resolve_user_id(session, email)
    rows = (
        await session.execute(
            text(
                "SELECT query, response, intent, latency_ms, created_at FROM conversations "
                "WHERE user_id = (:uid)::uuid AND thread_id = (:tid)::uuid ORDER BY created_at"
            ),
            {"uid": user_id, "tid": thread_id},
        )
    ).mappings().all()
    turns = []
    for r in rows:
        d = dict(r)
        if isinstance(d.get("intent"), str):  # jsonb comes back as text via asyncpg
            try:
                d["intent"] = json.loads(d["intent"])
            except (json.JSONDecodeError, TypeError):
                pass
        turns.append(d)
    return {"thread_id": thread_id, "turns": turns}


# --------------------------------------------------------------------------- #
# Test workspace — a seeded Gmail/Calendar/Drive so the whole system (incl. the
# assignment's sample queries + write actions) works without a real Google account.
# --------------------------------------------------------------------------- #
@app.post("/api/v1/test/seed")
async def test_seed(session: AsyncSession = Depends(get_session)):
    """(Re)seed the test workspace with relative-dated fixtures. Needs OPENAI_API_KEY."""
    return await testdata.seed_scenario(session)


@app.get("/api/v1/test/status")
async def test_status(session: AsyncSession = Depends(get_session)):
    """Per-service counts in the test workspace (0 ⇒ hit /api/v1/test/seed first)."""
    user_id = await testdata.get_or_create_test_user(session)
    counts = {}
    for svc, tbl in (("gmail", "gmail_cache"), ("gcal", "gcal_cache"), ("gdrive", "gdrive_cache")):
        counts[svc] = (await session.execute(
            text(f"SELECT count(*) FROM {tbl} WHERE user_id=(:u)::uuid"), {"u": user_id})).scalar()
    return {"user_id": user_id, "counts": counts, "seeded": sum(counts.values()) > 0}


@app.get("/api/v1/test/data")
async def test_data(
    service: str = Query("gmail", pattern="^(gmail|gcal|gdrive)$"),
    session: AsyncSession = Depends(get_session),
):
    """Browse the seeded test items for one service (backs the UI's mock Inbox/Cal/Drive)."""
    user_id = await testdata.get_or_create_test_user(session)
    cols = {
        "gmail": "email_id AS id, subject, sender, body_preview, received_at AS ts",
        "gcal": "event_id AS id, title, description, attendees, start_time AS ts, end_time",
        "gdrive": "file_id AS id, name, mime_type, web_view_link, modified_at AS ts",
    }[service]
    tbl = {"gmail": "gmail_cache", "gcal": "gcal_cache", "gdrive": "gdrive_cache"}[service]
    rows = (await session.execute(
        text(f"SELECT {cols} FROM {tbl} WHERE user_id=(:u)::uuid ORDER BY ts DESC"),
        {"u": user_id})).mappings().all()
    return {"service": service, "items": [dict(r) for r in rows]}


# --------------------------------------------------------------------------- #
# Observability — backs the live Redis + Celery panels in the UI
# --------------------------------------------------------------------------- #
@app.get("/api/v1/observability")
async def observability():
    """Snapshot of the two Tier-1 infra pieces: what's in the Redis cache (keys,
    TTLs, lifetime hit/miss counters) and the Celery queue (depth + active tasks).
    Polled by the frontend every couple of seconds."""
    redis_snap = await cache.snapshot()
    cel = await asyncio.to_thread(celery_status)  # inspect() is blocking
    return {"redis": redis_snap, "celery": cel}


# --------------------------------------------------------------------------- #
# Frontend (single-file React app served from app/static/index.html)
# --------------------------------------------------------------------------- #
@app.get("/")
async def index():
    return FileResponse(_STATIC / "index.html")


@app.get("/simulation")
async def simulation():
    """Interactive frontend-only capacity model for the 1M-user scaling story
    (mirrors DESIGN.md's tier/trigger table). No backend load is generated."""
    return FileResponse(_STATIC / "simulation.html")


# --------------------------------------------------------------------------- #
# Dev helper — confirms embeddings + vector search are working
# --------------------------------------------------------------------------- #
@app.get("/search")
async def search(
    q: str = Query(..., description="natural language query"),
    service: str = Query("gmail", pattern="^(gmail|gcal|gdrive)$"),
    email: str | None = Query(None),
    limit: int = Query(5, ge=1, le=20),
    session: AsyncSession = Depends(get_session),
):
    user_id = await _resolve_user_id(session, email)
    results = await semantic_search(session, service, q, user_id, limit=limit)
    # Drop the raw embedding from the response payload.
    for r in results:
        r.pop("embedding", None)
    return {"query": q, "service": service, "results": results}
