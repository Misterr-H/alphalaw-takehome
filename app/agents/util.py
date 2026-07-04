"""Shared agent helpers: result sanitizing + upstream digest for LLM prompts."""
from __future__ import annotations

from typing import Any

from app.orchestrator.schemas import NodeResult

# The raw embedding is never worth returning; content is dropped by default (bulky)
# but kept truncated when the caller needs it — e.g. to summarize a document.
def clean_row(row: dict, keep_content_chars: int = 0) -> dict:
    """Strip the raw embedding + internal ids from a search row. Drops `content` unless
    `keep_content_chars` > 0, in which case it's truncated. `id`/`user_id` are internal
    UUIDs — dropping them keeps payloads clean and JSON-serializable when a hit becomes a
    stored pending action (a move/share target)."""
    base = {"embedding", "id", "user_id"}
    drop = base if keep_content_chars else base | {"content"}
    out = {k: v for k, v in row.items() if k not in drop}
    if keep_content_chars and out.get("content"):
        out["content"] = str(out["content"])[:keep_content_chars]
    if isinstance(out.get("score"), float):
        out["score"] = round(out["score"], 4)
    return out


def _fmt_hit(agent: str, hit: dict) -> str:
    if agent == "gmail":
        return f'  • email "{hit.get("subject","")}" from {hit.get("sender","")} ({hit.get("received_at","")})'
    if agent == "gcal":
        return (f'  • event "{hit.get("title","")}" {hit.get("start_time","")} '
                f'attendees={hit.get("attendees",[])}')
    if agent == "gdrive":
        return f'  • file "{hit.get("name","")}" ({hit.get("mime_type","")}) {hit.get("web_view_link","")}'
    return f"  • {hit}"


def summarize_upstream(upstream: dict[str, NodeResult]) -> str:
    """Render upstream node results as a compact text digest for a write op's LLM prompt."""
    lines: list[str] = []
    for node_id, res in upstream.items():
        agent = res.agent
        if res.status != "ok":
            lines.append(f"[{node_id}] {agent}: <{res.status}: {res.error}>")
            continue
        hits: Any = res.data or []
        lines.append(f"[{node_id}] {agent}: {len(hits) if isinstance(hits, list) else 1} result(s)")
        if isinstance(hits, list):
            for h in hits[:3]:
                if isinstance(h, dict):
                    lines.append(_fmt_hit(agent, h))
    return "\n".join(lines) or "(no upstream results)"
