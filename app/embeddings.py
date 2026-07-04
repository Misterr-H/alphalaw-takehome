"""OpenAI embeddings wrapper with batching + retry.

text-embedding-3-small -> 1536 dims, which matches the vector(1536) columns.
Keep the model and the schema dimension in lockstep; changing to -3-large (3072)
means a migration.
"""
from openai import AsyncOpenAI
from tenacity import retry, stop_after_attempt, wait_exponential

from app import cache
from app.config import settings

_client = AsyncOpenAI(api_key=settings.openai_api_key)

# OpenAI accepts large batches; 128 keeps requests small and latency predictable.
_BATCH = 128


@retry(stop=stop_after_attempt(4), wait=wait_exponential(multiplier=1, min=1, max=20))
async def _embed_batch(texts: list[str]) -> list[list[float]]:
    resp = await _client.embeddings.create(model=settings.embedding_model, input=texts)
    return [d.embedding for d in resp.data]


async def embed_texts(texts: list[str]) -> list[list[float]]:
    """Embed a list of strings, preserving order. Empty strings are embedded as-is
    (OpenAI rejects truly empty input, so we substitute a single space)."""
    if not texts:
        return []
    cleaned = [t if t and t.strip() else " " for t in texts]
    out: list[list[float]] = []
    for i in range(0, len(cleaned), _BATCH):
        out.extend(await _embed_batch(cleaned[i : i + _BATCH]))
    return out


async def embed_query(text: str) -> list[float]:
    """Embed a single search query, served from the Redis cache when warm.

    Only the *query* path is cached (high repeat rate, 1 vector each). Bulk ingest
    embeddings stay uncached — they're unique per item and would just bloat Redis.
    The get/set records the hit/miss for the live trace + observability counters.
    """
    cached = await cache.get_embedding(text)
    if cached is not None:
        return cached
    vec = (await embed_texts([text]))[0]
    await cache.set_embedding(text, vec)
    return vec
