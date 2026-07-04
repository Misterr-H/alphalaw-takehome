"""Query Planner — Intent → execution DAG (Plan of PlanNodes).

Deterministic on purpose: no extra LLM hop keeps latency down and makes the plan
inspectable/testable. The shape is always "search the named services in parallel,
then run any dependent write/derived nodes after the searches they rely on."

    gmail_search ┐
                 ├─▶ draft_cancel        (cancel_flight)
    gcal_search  ┘

Response synthesis is not a node here — the synthesizer runs once over all NodeResults.
"""
from __future__ import annotations

from app.orchestrator.schemas import Intent, Plan, PlanNode

# Derived/write nodes per intent verb. `after` lists the services whose search must
# complete first. Only added when the required service search is in the plan.
_ACTIONS: dict[str, list[dict]] = {
    "cancel_flight": [
        {"id": "draft_cancel", "agent": "gmail", "op": "draft",
         "after": ["gmail", "gcal"], "args": {"kind": "cancellation"}},
    ],
    "share_file": [
        {"id": "share", "agent": "gdrive", "op": "share", "after": ["gdrive"], "args": {}},
    ],
    "move_meeting": [
        {"id": "update_event", "agent": "gcal", "op": "update", "after": ["gcal"], "args": {}},
    ],
}


def _search_text(intent: Intent, query: str) -> str:
    """Build the string we embed for vector search — prefer the salient entities
    (airline/client/keywords) over the raw query so search stays on-topic."""
    e = intent.entities
    parts: list[str] = []
    for k in ("airline", "client", "subject", "location", "attendee_name", "attendee"):
        if e.get(k):
            parts.append(str(e[k]))
    kw = e.get("keywords")
    if isinstance(kw, list):
        parts.extend(str(x) for x in kw)
    elif isinstance(kw, str):
        parts.append(kw)
    return " ".join(parts).strip() or query


def _filters(service: str, intent: Intent, apply_date: bool = True) -> dict:
    """Translate entities + resolved date range into semantic_search's filter dict
    (metadata-first: these become SQL WHERE predicates, not vector work).

    `apply_date` gates the date-range predicate. A multi-service query's date range usually
    describes the EVENT ("prepare for tomorrow's meeting"), not the historical emails/files
    about it — applying `received_after=tomorrow` to Gmail would wrongly hide the very
    correspondence we want. So the caller only applies the date filter where it belongs
    (see `plan`): always to the calendar, and to Gmail/Drive only when they're the sole service.
    """
    e = intent.entities
    dr = intent.date_range if apply_date else None
    f: dict = {}
    if service == "gmail":
        if e.get("sender"):
            f["sender"] = e["sender"]
        if dr and dr.start:
            f["received_after"] = dr.start
        if dr and dr.end:
            f["received_before"] = dr.end
    elif service == "gcal":
        if e.get("attendee"):
            f["attendee"] = e["attendee"]
        if dr and dr.start:
            f["start_after"] = dr.start
        if dr and dr.end:
            f["start_before"] = dr.end
    elif service == "gdrive":
        if e.get("mime_type"):
            f["mime_type"] = e["mime_type"]
        if dr and dr.start:
            f["modified_after"] = dr.start
        if dr and dr.end:
            f["modified_before"] = dr.end
    return f


# Intents where a date in the query is the DESTINATION (move/reschedule the event TO a new
# time), not a window to FIND the event by — so the search must NOT filter the calendar on it,
# or it excludes the very event being moved.
_DATE_IS_TARGET = {"move_meeting", "move_event", "reschedule_meeting", "reschedule",
                   "update_event", "update_meeting"}


def plan(intent: Intent, query: str) -> Plan:
    nodes: list[PlanNode] = []
    search_ids: dict[str, str] = {}
    text = _search_text(intent, query)

    # A date range in a multi-service query scopes the calendar, not the historical
    # emails/files — so only the calendar (or a single-service query) gets the date filter.
    multi = len(intent.services) > 1
    date_is_target = intent.intent in _DATE_IS_TARGET
    for svc in intent.services:
        nid = f"{svc}_search"
        apply_date = ((svc == "gcal") or not multi) and not (date_is_target and svc == "gcal")
        nodes.append(
            PlanNode(
                id=nid,
                agent=svc,
                op="search",
                args={"query": text, "filters": _filters(svc, intent, apply_date), "limit": 5},
            )
        )
        search_ids[svc] = nid

    # Never take write actions on an ambiguous request — just gather + let the
    # synthesizer ask for clarification.
    if not intent.ambiguous:
        for spec in _ACTIONS.get(intent.intent, []):
            deps = [search_ids[s] for s in spec["after"] if s in search_ids]
            if spec["agent"] not in {"gmail", "gcal", "gdrive"}:
                continue
            nodes.append(
                PlanNode(
                    id=spec["id"],
                    agent=spec["agent"],
                    op=spec["op"],
                    args={**spec.get("args", {}), "intent": intent.intent,
                          "entities": intent.entities},
                    depends_on=deps,
                )
            )

    return Plan(nodes=nodes)
