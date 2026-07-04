"""Calendar agent: search (read) + create/update/delete (write, degraded-safe)."""
from __future__ import annotations

import asyncio

from app.agents.util import clean_row
from app.google import client
from app.search import semantic_search

_DRY_RUN_NOTE = "dry-run — set confirm=true (and re-auth for the calendar scope) to execute"


async def _search(args: dict, ctx: dict) -> list[dict]:
    rows = await semantic_search(
        ctx["session"], "gcal", args["query"], ctx["user_id"],
        limit=args.get("limit", 5), filters=args.get("filters"),
    )
    return [clean_row(r) for r in rows]


def _target_event(upstream: dict) -> dict | None:
    """Pick the top calendar hit from any upstream gcal search to act on."""
    for res in upstream.values():
        if res.agent == "gcal" and res.status == "ok" and isinstance(res.data, list) and res.data:
            return res.data[0]
    return None


async def _write(op: str, args: dict, upstream: dict, ctx: dict) -> dict:
    target = _target_event(upstream)
    # A move/delete needs an existing event. If the search found none, report it cleanly —
    # do NOT propose a phantom action (which would prepare an update on an empty target and
    # let the synthesizer contradict itself with "couldn't find it… I've prepared to move it").
    if op in ("update", "delete") and not target:
        return {"action": f"{op}_event", "executed": False, "target_event": None,
                "not_found": True, "error": f"No matching event was found to {op}."}
    proposed = {"action": f"{op}_event", "entities": args.get("entities", {}),
                "target_event": target}

    if not ctx.get("confirm"):
        return {**proposed, "executed": False, "note": _DRY_RUN_NOTE}
    creds = ctx.get("creds")
    if creds is None:
        return {**proposed, "executed": False, "error": "no credentials"}
    try:
        if op == "delete":
            if not target:
                return {**proposed, "executed": False, "error": "no target event found to delete"}
            res = await asyncio.to_thread(client.delete_event, creds, target["event_id"])
        elif op == "update":
            if not target:
                return {**proposed, "executed": False, "error": "no target event found to update"}
            res = await asyncio.to_thread(client.update_event, creds, target["event_id"],
                                          args.get("updates", {}))
        else:  # create
            e = args.get("entities", {})
            res = await asyncio.to_thread(
                client.create_event, creds, e.get("title", "New event"),
                e.get("start", ""), e.get("end", ""), e.get("attendees", []),
                e.get("description", ""))
        return {**proposed, "executed": True, "result": res}
    except Exception as ex:  # noqa: BLE001
        return {**proposed, "executed": False,
                "error": f"{op} failed (likely missing calendar scope — re-auth): {ex}"}


async def handle(op: str, args: dict, upstream: dict, ctx: dict):
    if op == "search":
        return await _search(args, ctx)
    if op in {"create", "update", "delete"}:
        return await _write(op, args, upstream, ctx)
    raise ValueError(f"gcal: unknown op {op!r}")
