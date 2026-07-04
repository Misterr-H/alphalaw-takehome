"""Sync pipeline: Google API -> normalize -> embed -> upsert into pgvector.

One embedding per item in Milestone 1 (subject+body / title+desc / name+content).
Thread-aware chunking + temporal decay is the Milestone-2 embedding-quality work.
"""
import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.crypto import decrypt, encrypt
from app.db import vec_literal
from app.embeddings import embed_texts
from app.google import client
from app.google.oauth import credentials_from_tokens, expiry_utc, refresh_if_needed

# --------------------------------------------------------------------------- #
# Credentials: load (decrypt) -> refresh if expired -> persist new access token
# --------------------------------------------------------------------------- #
async def _load_creds(session: AsyncSession, user_id: str):
    row = (
        await session.execute(
            text(
                "SELECT access_token_enc, refresh_token_enc, token_expiry "
                "FROM users WHERE id = (:id)::uuid"
            ),
            {"id": user_id},
        )
    ).first()
    if row is None:
        raise ValueError(f"user {user_id} not found")

    creds = credentials_from_tokens(
        decrypt(row.access_token_enc), decrypt(row.refresh_token_enc), row.token_expiry
    )
    if not creds.valid and creds.refresh_token:
        creds = refresh_if_needed(creds)
        await session.execute(
            text(
                "UPDATE users SET access_token_enc = :tok, token_expiry = :exp "
                "WHERE id = (:id)::uuid"
            ),
            {"tok": encrypt(creds.token), "exp": expiry_utc(creds), "id": user_id},
        )
        await session.commit()
    return creds


# --------------------------------------------------------------------------- #
# Upserts (idempotent on the natural key, so re-syncs are safe)
# --------------------------------------------------------------------------- #
_UPSERT_GMAIL = text(
    """
    INSERT INTO gmail_cache
        (user_id, email_id, thread_id, subject, sender, body_preview, content, embedding, received_at)
    VALUES
        ((:user_id)::uuid, :email_id, :thread_id, :subject, :sender, :body_preview, :content,
         (:embedding)::vector, :received_at)
    ON CONFLICT (user_id, email_id) DO UPDATE SET
        subject = EXCLUDED.subject, sender = EXCLUDED.sender,
        body_preview = EXCLUDED.body_preview, content = EXCLUDED.content,
        embedding = EXCLUDED.embedding, received_at = EXCLUDED.received_at
    """
)

_UPSERT_GCAL = text(
    """
    INSERT INTO gcal_cache
        (user_id, event_id, title, description, location, attendees, content, embedding, start_time, end_time)
    VALUES
        ((:user_id)::uuid, :event_id, :title, :description, :location, :attendees, :content,
         (:embedding)::vector, :start_time, :end_time)
    ON CONFLICT (user_id, event_id) DO UPDATE SET
        title = EXCLUDED.title, description = EXCLUDED.description, location = EXCLUDED.location,
        attendees = EXCLUDED.attendees, content = EXCLUDED.content, embedding = EXCLUDED.embedding,
        start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time
    """
)

_UPSERT_GDRIVE = text(
    """
    INSERT INTO gdrive_cache
        (user_id, file_id, name, mime_type, content, embedding, modified_at, web_view_link)
    VALUES
        ((:user_id)::uuid, :file_id, :name, :mime_type, :content, (:embedding)::vector,
         :modified_at, :web_view_link)
    ON CONFLICT (user_id, file_id) DO UPDATE SET
        name = EXCLUDED.name, mime_type = EXCLUDED.mime_type, content = EXCLUDED.content,
        embedding = EXCLUDED.embedding, modified_at = EXCLUDED.modified_at,
        web_view_link = EXCLUDED.web_view_link
    """
)


def _embed_input_gmail(r: dict) -> str:
    return f"{r['subject']}\n\n{r['content']}"


def _embed_input_gcal(r: dict) -> str:
    return r["content"] or r["title"]


def _embed_input_gdrive(r: dict) -> str:
    return f"{r['name']}\n\n{r['content']}"


async def _ingest(session, user_id, rows, embed_input_fn, upsert_stmt) -> int:
    if not rows:
        return 0
    # Cap each item's embedding input so token spend stays bounded regardless of how
    # long individual emails/docs are.
    limit = settings.embed_char_limit
    vectors = await embed_texts([embed_input_fn(r)[:limit] for r in rows])
    for r, vec in zip(rows, vectors):
        await session.execute(upsert_stmt, {**r, "user_id": user_id, "embedding": vec_literal(vec)})
    await session.commit()
    return len(rows)


async def _record_status(session, user_id, service, count):
    await session.execute(
        text(
            """
            INSERT INTO sync_status (user_id, service, last_synced_at, item_count)
            VALUES ((:user_id)::uuid, :service, now(), :count)
            ON CONFLICT (user_id, service) DO UPDATE SET
                last_synced_at = now(), item_count = EXCLUDED.item_count
            """
        ),
        {"user_id": user_id, "service": service, "count": count},
    )
    await session.commit()


async def sync_user(session: AsyncSession, user_id: str) -> dict:
    """Full sync of all three services for one user. Returns per-service counts."""
    creds = await _load_creds(session, user_id)
    counts = {}

    # google-api-python-client is blocking -> offload to a thread.
    # Item counts are capped via settings to bound embedding cost on large accounts.
    emails = await asyncio.to_thread(client.fetch_emails, creds, settings.sync_max_emails)
    counts["gmail"] = await _ingest(session, user_id, emails, _embed_input_gmail, _UPSERT_GMAIL)
    await _record_status(session, user_id, "gmail", counts["gmail"])

    events = await asyncio.to_thread(
        client.fetch_events, creds, settings.sync_max_events, settings.sync_calendar_days_back
    )
    counts["gcal"] = await _ingest(session, user_id, events, _embed_input_gcal, _UPSERT_GCAL)
    await _record_status(session, user_id, "gcal", counts["gcal"])

    files = await asyncio.to_thread(client.fetch_files, creds, settings.sync_max_files)
    counts["gdrive"] = await _ingest(session, user_id, files, _embed_input_gdrive, _UPSERT_GDRIVE)
    await _record_status(session, user_id, "gdrive", counts["gdrive"])

    return counts
