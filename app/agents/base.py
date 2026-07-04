"""Agent dispatch — route a PlanNode to its service agent's handler.

    ctx keys the agents read:
      session   AsyncSession
      user_id   str
      creds     google Credentials | None   (None ⇒ writes stay proposed)
      confirm   bool                         (gate for destructive writes)
"""
from __future__ import annotations

from app.agents import drive_agent, gcal_agent, gmail_agent
from app.orchestrator.schemas import NodeResult, PlanNode

_AGENTS = {
    "gmail": gmail_agent,
    "gcal": gcal_agent,
    "gdrive": drive_agent,
}


async def dispatch(node: PlanNode, upstream: dict[str, NodeResult], ctx: dict):
    agent = _AGENTS.get(node.agent)
    if agent is None:
        raise ValueError(f"unknown agent {node.agent!r}")
    return await agent.handle(node.op, node.args, upstream, ctx)
