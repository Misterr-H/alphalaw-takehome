"""Typed contracts that flow through the orchestration pipeline.

    query ─▶ Intent ─▶ Plan (PlanNodes) ─▶ [NodeResult] ─▶ QueryResponse

Pydantic models double as (a) the validation target for the LLM's JSON output and
(b) the internal data structures the planner/executor pass around.
"""
from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

Service = Literal["gmail", "gcal", "gdrive"]


# --------------------------------------------------------------------------- #
# Intent (produced by the classifier LLM)
# --------------------------------------------------------------------------- #
class Followup(BaseModel):
    """Structured capture of a generative offer the synthesizer made ("shall I summarize
    this doc?"). If `offers_action`, `instruction` is a concrete imperative the system can
    re-run when the user says yes."""
    offers_action: bool = False
    instruction: Optional[str] = None
    label: Optional[str] = None


class DateRange(BaseModel):
    """Resolved absolute window for a relative expression ("next week"). ISO-8601,
    tz-aware. Either bound may be null (open-ended)."""
    start: Optional[str] = None
    end: Optional[str] = None


class Intent(BaseModel):
    services: list[Service] = Field(default_factory=list)
    intent: str = "general_search"
    # Free-form extracted slots: airline, sender, attendee, client, keywords, mime_type...
    entities: dict[str, Any] = Field(default_factory=dict)
    date_range: Optional[DateRange] = None
    steps: list[str] = Field(default_factory=list)
    # Set when the query can't be resolved without asking the user ("which John?").
    ambiguous: bool = False
    clarification: Optional[str] = None
    # True when the query leans on prior turns ("that email about the proposal").
    needs_prior_context: bool = False


# --------------------------------------------------------------------------- #
# Plan (produced deterministically by the planner)
# --------------------------------------------------------------------------- #
Agent = Literal["gmail", "gcal", "gdrive"]


class PlanNode(BaseModel):
    id: str
    agent: Agent
    op: str                                   # search | get_context | draft | create | delete | share ...
    args: dict[str, Any] = Field(default_factory=dict)
    depends_on: list[str] = Field(default_factory=list)


class Plan(BaseModel):
    nodes: list[PlanNode] = Field(default_factory=list)


# --------------------------------------------------------------------------- #
# Execution results
# --------------------------------------------------------------------------- #
class NodeResult(BaseModel):
    node_id: str
    agent: str
    op: str
    status: Literal["ok", "failed", "skipped"]
    data: Any = None
    error: Optional[str] = None
    ms: Optional[int] = None      # wall-clock the node took (observability)


# --------------------------------------------------------------------------- #
# API response
# --------------------------------------------------------------------------- #
class QueryRequest(BaseModel):
    query: str
    conversation_id: Optional[str] = None     # thread id; omit to start a new thread
    confirm: bool = False                      # gate for destructive writes (send/delete)
    confirm_pending: bool = False              # Confirm button: execute the stored draft
    cancel_pending: bool = False               # Discard button: drop the stored draft


class QueryResponse(BaseModel):
    conversation_id: str
    response: str
    actions_taken: list[str] = Field(default_factory=list)
    intent: Intent
    results: list[NodeResult] = Field(default_factory=list)
    needs_confirmation: bool = False
    # The structured proposed action awaiting a Confirm/Discard, echoed to the UI.
    pending_action: Optional[dict] = None
    latency_ms: Optional[int] = None     # full-pipeline wall-clock (persisted)
