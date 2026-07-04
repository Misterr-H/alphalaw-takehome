"""Redis cache layer + per-query hit/miss instrumentation.

Two cached layers, both with a 1-hour TTL (per the scaling design):

  emb:<hash>      query embeddings          — skips an OpenAI embeddings call on a repeat
  intent:<hash>   intent classifications    — skips a Groq LLM call on a repeat

Everything degrades safely: if Redis is unreachable the getters simply return None
(treated as a miss) and the app runs uncached — Redis is a Tier-1 optimization, never a
hard dependency. A contextvar tallies per-query hits/misses so the pipeline can surface
them in the live trace; a persistent counter hash + a key snapshot back the observability
panel (`GET /api/v1/observability`).
"""
from __future__ import annotations

import contextvars
import hashlib
import json
from datetime import date

import redis.asyncio as aioredis

from app.config import settings

TTL = 3600  # 1 hour, per the design's caching strategy
_client: aioredis.Redis | None = None


def _redis() -> aioredis.Redis:
    global _client
    if _client is None:
        _client = aioredis.from_url(settings.redis_url, decode_responses=True)
    return _client


# --------------------------------------------------------------------------- #
# Per-query tally. The value is a *mutable dict* set once at the top of a query;
# concurrent DAG nodes (asyncio.gather children) copy the context but share the
# same dict reference, so in-place bumps stay visible to the parent after gather.
# --------------------------------------------------------------------------- #
_q: contextvars.ContextVar[dict | None] = contextvars.ContextVar("cache_query", default=None)


def _blank() -> dict:
    return {"embedding": {"hit": 0, "miss": 0}, "intent": {"hit": 0, "miss": 0}}


def begin_query() -> None:
    _q.set(_blank())


def query_stats() -> dict:
    return _q.get() or _blank()


def _tally(layer: str, event: str) -> None:
    d = _q.get()
    if d is not None:
        d[layer][event] += 1


async def _incr(field: str) -> None:
    try:
        await _redis().hincrby("orch:stats", field, 1)
    except Exception:  # noqa: BLE001 — stats are best-effort
        pass


def _hash(*parts: str) -> str:
    return hashlib.sha1("\x1f".join(parts).encode()).hexdigest()[:16]


# --------------------------------------------------------------------------- #
# Query embeddings
# --------------------------------------------------------------------------- #
async def get_embedding(text: str) -> list[float] | None:
    key = "emb:" + _hash(settings.embedding_model, text)
    try:
        raw = await _redis().hget(key, "vec")
    except Exception:  # noqa: BLE001 — Redis down ⇒ behave as a miss, uncached
        raw = None
    if raw:
        _tally("embedding", "hit")
        await _incr("emb_hit")
        return json.loads(raw)
    _tally("embedding", "miss")
    await _incr("emb_miss")
    return None


async def set_embedding(text: str, vec: list[float]) -> None:
    key = "emb:" + _hash(settings.embedding_model, text)
    try:
        r = _redis()
        await r.hset(key, mapping={"text": text[:140], "vec": json.dumps(vec), "dims": len(vec)})
        await r.expire(key, TTL)
    except Exception:  # noqa: BLE001
        pass


# --------------------------------------------------------------------------- #
# Intent classifications (keyed on query + recent-context + day, since resolved
# dates like "next week" depend on the current date)
# --------------------------------------------------------------------------- #
def intent_key(query: str, context: list[dict] | None) -> str:
    ctx = "|".join((t.get("query", "") for t in (context or [])[-5:]))
    return "intent:" + _hash(settings.llm_model, str(date.today()), ctx, query)


async def get_intent(key: str) -> dict | None:
    try:
        raw = await _redis().hget(key, "data")
    except Exception:  # noqa: BLE001
        raw = None
    if raw:
        _tally("intent", "hit")
        await _incr("intent_hit")
        return json.loads(raw)
    _tally("intent", "miss")
    await _incr("intent_miss")
    return None


async def set_intent(key: str, data: dict, query: str) -> None:
    try:
        r = _redis()
        await r.hset(key, mapping={"query": query[:140], "data": json.dumps(data)})
        await r.expire(key, TTL)
    except Exception:  # noqa: BLE001
        pass


# --------------------------------------------------------------------------- #
# Observability snapshot — what's in the cache + lifetime hit/miss counters
# --------------------------------------------------------------------------- #
async def snapshot(limit: int = 40) -> dict:
    out: dict = {"available": False, "stats": {}, "counts": {"embedding": 0, "intent": 0}, "keys": []}
    try:
        r = _redis()
        await r.ping()
        out["available"] = True
        out["stats"] = {k: int(v) for k, v in (await r.hgetall("orch:stats")).items()}
        keys: list[tuple[str, str]] = []
        async for k in r.scan_iter(match="emb:*", count=200):
            keys.append(("embedding", k))
        async for k in r.scan_iter(match="intent:*", count=200):
            keys.append(("intent", k))
        out["counts"]["embedding"] = sum(1 for t, _ in keys if t == "embedding")
        out["counts"]["intent"] = sum(1 for t, _ in keys if t == "intent")
        for typ, k in keys[:limit]:
            field = "text" if typ == "embedding" else "query"
            out["keys"].append({
                "type": typ, "key": k,
                "preview": await r.hget(k, field),
                "ttl": await r.ttl(k),
            })
    except Exception as e:  # noqa: BLE001
        out["available"] = False
        out["error"] = str(e)
    return out
