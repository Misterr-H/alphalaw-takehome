"""Gmail agent: search (read, from pgvector) + draft/send/update_labels (write).

Reads hit the M1 cache via semantic_search — fast, no live API. Writes are
degraded-safe: proposed as a dry-run unless the request sets confirm=true, and even
then they fail soft (a read-only M1 token 403s → "re-auth required") so one missing
scope never sinks the whole orchestration.
"""
from __future__ import annotations

import asyncio

from pydantic import BaseModel

from app.agents.util import clean_row, summarize_upstream
from app.google import client
from app.llm import chat_json
from app.search import semantic_search

_DRY_RUN_NOTE = "dry-run — set confirm=true (and re-auth for write scopes) to execute"


class DraftEmail(BaseModel):
    to: str
    subject: str
    body: str


async def _search(args: dict, ctx: dict) -> list[dict]:
    rows = await semantic_search(
        ctx["session"], "gmail", args["query"], ctx["user_id"],
        limit=args.get("limit", 5), filters=args.get("filters"),
    )
    return [clean_row(r) for r in rows]


async def _draft(args: dict, upstream: dict, ctx: dict) -> dict:
    entities = args.get("entities", {})
    digest = summarize_upstream(upstream)
    kind = args.get("kind", "email")
    system = (
        "You draft concise, professional emails for a Google Workspace assistant. "
        "Return ONLY JSON: {\"to\": string, \"subject\": string, \"body\": string}. "
        "Infer the recipient (e.g. airline support) from the context; if unknown use a "
        "clearly-marked placeholder like \"support@<airline>.com\"."
    )
    user = (
        f"Task: write a {kind} email.\n"
        f"Known entities: {entities}\n"
        f"Relevant items found:\n{digest}\n\n"
        "Reference any booking/flight/reservation identifiers you can see in the items."
    )
    draft = await chat_json(system, user, DraftEmail)
    proposed = {"action": "draft_email", "draft": draft.model_dump()}

    if not ctx.get("confirm"):
        return {**proposed, "executed": False, "note": _DRY_RUN_NOTE}
    creds = ctx.get("creds")
    if creds is None:
        return {**proposed, "executed": False, "error": "no credentials"}
    try:
        res = await asyncio.to_thread(client.create_draft, creds, draft.to, draft.subject, draft.body)
        return {**proposed, "executed": True, "result": res}
    except Exception as e:  # noqa: BLE001
        return {**proposed, "executed": False,
                "error": f"draft creation failed (likely missing gmail.compose scope — re-auth): {e}"}


async def _send(args: dict, upstream: dict, ctx: dict) -> dict:
    # Sending is destructive → always propose first; only send with confirm=true.
    drafted = await _draft({**args, "kind": args.get("kind", "email")}, upstream, ctx)
    draft = drafted["draft"]
    if not ctx.get("confirm"):
        return {"action": "send_email", "draft": draft, "executed": False, "note": _DRY_RUN_NOTE}
    creds = ctx.get("creds")
    if creds is None:
        return {"action": "send_email", "draft": draft, "executed": False, "error": "no credentials"}
    try:
        res = await asyncio.to_thread(client.send_message, creds, draft["to"], draft["subject"], draft["body"])
        return {"action": "send_email", "draft": draft, "executed": True, "result": res}
    except Exception as e:  # noqa: BLE001
        return {"action": "send_email", "draft": draft, "executed": False,
                "error": f"send failed (likely missing gmail.send scope — re-auth): {e}"}


async def handle(op: str, args: dict, upstream: dict, ctx: dict):
    if op == "search":
        return await _search(args, ctx)
    if op == "draft":
        return await _draft(args, upstream, ctx)
    if op == "send":
        return await _send(args, upstream, ctx)
    if op == "update_labels":
        return {"action": "update_labels", "executed": False,
                "note": "not implemented in the core build; proposed only"}
    raise ValueError(f"gmail: unknown op {op!r}")
