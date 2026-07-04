"""Drive agent: search (read) + share (write, degraded-safe)."""
from __future__ import annotations

import asyncio
import re

from app.agents.util import clean_row
from app.google import client
from app.search import semantic_search

_DRY_RUN_NOTE = "dry-run — set confirm=true (and re-auth for the drive.file scope) to execute"

_EMAIL_RE = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")


def _recipient(entities: dict, ctx: dict) -> str | None:
    """Resolve who to share with. The classifier's entity vocabulary is free-form
    (share_with / recipient / email / attendee all occur in practice), so check the
    known keys first, then fall back to the first email-shaped value anywhere in the
    entities, then to one in the raw query. Drive permissions need an actual address —
    a bare name ("share it with John") resolves to None and stays a proposal."""
    for key in ("share_with", "recipient", "email", "attendee", "share_to"):
        v = entities.get(key)
        if isinstance(v, str) and (m := _EMAIL_RE.search(v)):
            return m.group(0)
    for v in entities.values():
        for s in v if isinstance(v, list) else [v]:
            if isinstance(s, str) and (m := _EMAIL_RE.search(s)):
                return m.group(0)
    m = _EMAIL_RE.search(ctx.get("query") or "")
    return m.group(0) if m else None


async def _search(args: dict, ctx: dict) -> list[dict]:
    rows = await semantic_search(
        ctx["session"], "gdrive", args["query"], ctx["user_id"],
        limit=args.get("limit", 5), filters=args.get("filters"),
    )
    # Keep a truncated slice of file content so the synthesizer can actually summarize.
    return [clean_row(r, keep_content_chars=1500) for r in rows]


def _target_file(upstream: dict) -> dict | None:
    for res in upstream.values():
        if res.agent == "gdrive" and res.status == "ok" and isinstance(res.data, list) and res.data:
            return res.data[0]
    return None


async def _share(args: dict, upstream: dict, ctx: dict) -> dict:
    entities = args.get("entities", {})
    target = _target_file(upstream)
    recipient = _recipient(entities, ctx)
    proposed = {"action": "share_file", "target_file": target, "share_with": recipient}

    if not ctx.get("confirm"):
        return {**proposed, "executed": False, "note": _DRY_RUN_NOTE}
    creds = ctx.get("creds")
    if creds is None or not target or not recipient:
        return {**proposed, "executed": False,
                "error": "need credentials, a target file, and a recipient to share"}
    try:
        res = await asyncio.to_thread(client.share_file, creds, target["file_id"], recipient)
        return {**proposed, "executed": True, "result": res}
    except Exception as e:  # noqa: BLE001
        return {**proposed, "executed": False,
                "error": f"share failed (likely missing drive.file scope — re-auth): {e}"}


async def handle(op: str, args: dict, upstream: dict, ctx: dict):
    if op == "search":
        return await _search(args, ctx)
    if op == "share":
        return await _share(args, upstream, ctx)
    raise ValueError(f"gdrive: unknown op {op!r}")
