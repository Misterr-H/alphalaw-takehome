"""Search over the pgvector caches.

Milestone 1 ships plain cosine vector search so you can verify the pipeline
end-to-end. Milestone 2 layers metadata filters on top (date ranges, sender,
attendee, mime type) — the `filters` hook below is where that goes. Remember:
several sample queries are metadata-FIRST (e.g. "calendar next week where john
is invited" is basically a WHERE clause), so hybrid > pure vector.
"""
from datetime import datetime

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import vec_literal
from app.embeddings import embed_query

# Whitelist — never interpolate a raw table name from user input.
_TABLES = {
    "gmail": "gmail_cache",
    "gcal": "gcal_cache",
    "gdrive": "gdrive_cache",
}


def _as_dt(value):
    """Filter values may arrive as ISO-8601 strings (from the planner's resolved date
    range) or already-parsed datetimes. asyncpg binds timestamptz params as datetimes."""
    if value is None or isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value))


async def semantic_search(
    session: AsyncSession,
    service: str,
    query: str,
    user_id: str,
    limit: int = 5,
    filters: dict | None = None,
) -> list[dict]:
    table = _TABLES[service]
    qvec = vec_literal(await embed_query(query))

    where = ["user_id = (:user_id)::uuid", "embedding IS NOT NULL"]
    params: dict = {"user_id": user_id, "emb": qvec, "limit": limit}

    # --- Milestone 2 hook: translate structured filters into SQL predicates ---
    # Metadata-first: cheap WHERE clauses shrink the candidate set before the vector
    # sort, which is both faster and more precise than pure similarity.
    filters = filters or {}
    if service == "gmail":
        if filters.get("sender"):
            where.append("sender ILIKE :sender")
            params["sender"] = f"%{filters['sender']}%"
        if filters.get("received_after"):
            where.append("received_at >= :received_after")
            params["received_after"] = _as_dt(filters["received_after"])
        if filters.get("received_before"):
            where.append("received_at <= :received_before")
            params["received_before"] = _as_dt(filters["received_before"])
    if service == "gcal":
        if filters.get("attendee"):
            where.append(":attendee = ANY(attendees)")
            params["attendee"] = filters["attendee"]
        if filters.get("start_after"):
            where.append("start_time >= :start_after")
            params["start_after"] = _as_dt(filters["start_after"])
        if filters.get("start_before"):
            where.append("start_time <= :start_before")
            params["start_before"] = _as_dt(filters["start_before"])
    if service == "gdrive":
        if filters.get("mime_type"):
            where.append("mime_type = :mime_type")
            params["mime_type"] = filters["mime_type"]
        if filters.get("modified_after"):
            where.append("modified_at >= :modified_after")
            params["modified_after"] = _as_dt(filters["modified_after"])
        if filters.get("modified_before"):
            where.append("modified_at <= :modified_before")
            params["modified_before"] = _as_dt(filters["modified_before"])

    sql = text(
        f"""
        SELECT *, 1 - (embedding <=> (:emb)::vector) AS score
        FROM {table}
        WHERE {' AND '.join(where)}
        ORDER BY embedding <=> (:emb)::vector
        LIMIT :limit
        """
    )
    rows = (await session.execute(sql, params)).mappings().all()
    return [dict(r) for r in rows]
