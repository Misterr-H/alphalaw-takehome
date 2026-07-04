"""Reasoning-layer LLM wrapper (Groq / gpt-oss-120b).

Groq exposes an OpenAI-compatible chat API. We use it for the three reasoning steps
(intent classification, ... , response synthesis) while embeddings stay on OpenAI.

Why json_object mode + manual validation instead of `response_format=json_schema`:
gpt-oss-120b on Groq has a documented regression where strict json_schema is sometimes
ignored and free-form text comes back. So we ask for a JSON object, parse defensively,
validate against a Pydantic model, and retry on any failure (tenacity) — the same
resilience posture as app/embeddings.py.
"""
from __future__ import annotations

import json
from typing import TypeVar

from groq import AsyncGroq
from pydantic import BaseModel, ValidationError
from tenacity import retry, stop_after_attempt, wait_exponential

from app.config import settings

_client = AsyncGroq(api_key=settings.groq_api_key)

T = TypeVar("T", bound=BaseModel)


def _extract_json(text: str) -> dict:
    """Best-effort JSON extraction. Handles clean objects, ```json fences, and stray
    prose around the object (grab first '{' to last '}')."""
    text = text.strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    start, end = text.find("{"), text.rfind("}")
    if start != -1 and end > start:
        return json.loads(text[start : end + 1])
    raise ValueError(f"no JSON object in model output: {text[:200]!r}")


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=8))
async def chat_json(system: str, user: str, model_cls: type[T], temperature: float = 0.0,
                    on_reasoning=None) -> T:
    """Call the model, expect a JSON object, validate it into `model_cls`.

    Retries the whole round-trip on malformed JSON or schema-violating output, so a
    one-off bad completion self-heals instead of crashing the request. If `on_reasoning`
    is given, the model's reasoning trace (gpt-oss exposes one) is forwarded for the
    observability panel."""
    resp = await _client.chat.completions.create(
        model=settings.llm_model,
        temperature=temperature,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    )
    msg = resp.choices[0].message
    if on_reasoning:
        reasoning = getattr(msg, "reasoning", None)
        if reasoning:
            await on_reasoning(reasoning)
    try:
        return model_cls.model_validate(_extract_json(msg.content or ""))
    except (ValueError, ValidationError) as e:
        # Re-raise so tenacity retries; the final failure propagates to the caller.
        raise ValueError(f"{model_cls.__name__} validation failed: {e}") from e


@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=8))
async def chat_text(system: str, user: str, temperature: float = 0.3) -> str:
    """Plain-text completion for response synthesis (non-streaming)."""
    resp = await _client.chat.completions.create(
        model=settings.llm_model,
        temperature=temperature,
        messages=[
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    )
    return (resp.choices[0].message.content or "").strip()


async def chat_text_stream(system: str, user: str, on_delta=None, temperature: float = 0.3) -> str:
    """Streaming synthesis. Calls `on_delta(kind, text)` per chunk where kind is
    'reasoning' (the model thinking) or 'content' (the answer), and returns the full
    answer text. Not retried — a mid-stream failure surfaces to the caller."""
    stream = await _client.chat.completions.create(
        model=settings.llm_model,
        temperature=temperature,
        stream=True,
        messages=[
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    )
    parts: list[str] = []
    async for chunk in stream:
        if not chunk.choices:
            continue
        delta = chunk.choices[0].delta
        reasoning = getattr(delta, "reasoning", None)
        if reasoning and on_delta:
            await on_delta("reasoning", reasoning)
        content = getattr(delta, "content", None)
        if content:
            parts.append(content)
            if on_delta:
                await on_delta("content", content)
    return "".join(parts).strip()
