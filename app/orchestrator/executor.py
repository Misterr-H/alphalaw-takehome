"""DAG executor — runs a Plan with maximum parallelism and graceful degradation.

Topological *waves*: every node whose dependencies are already resolved runs
concurrently (asyncio.gather). A node that fails or times out is recorded as
`failed` and its result still flows downstream — dependents run with whatever
succeeded, so "Gmail succeeds, Calendar fails" yields a partial answer rather than
a hard error. A dependency that never resolves (cycle / failed-upstream chain that
a node hard-requires) leaves the node `skipped`.
"""
from __future__ import annotations

import asyncio
import time

from app.agents.base import dispatch
from app.orchestrator.schemas import NodeResult, Plan, PlanNode

NODE_TIMEOUT_S = 15.0


async def _noop(_ev):  # default emit sink
    return None


def _summary(res: NodeResult) -> str:
    if res.status != "ok":
        return res.status
    if isinstance(res.data, list):
        return f"{len(res.data)} result(s)"
    if isinstance(res.data, dict):
        state = "executed" if res.data.get("executed") else "proposed"
        return f"{res.data.get('action', res.op)} ({state})"
    return "ok"


async def _run_node(node: PlanNode, resolved: dict[str, NodeResult], ctx: dict, emit) -> NodeResult:
    upstream = {dep: resolved[dep] for dep in node.depends_on if dep in resolved}
    await emit({"type": "node_start", "node_id": node.id, "agent": node.agent,
                "op": node.op, "depends_on": node.depends_on})
    t0 = time.perf_counter()
    try:
        data = await asyncio.wait_for(dispatch(node, upstream, ctx), timeout=NODE_TIMEOUT_S)
        res = NodeResult(node_id=node.id, agent=node.agent, op=node.op, status="ok", data=data)
    except asyncio.TimeoutError:
        res = NodeResult(node_id=node.id, agent=node.agent, op=node.op,
                         status="failed", error=f"timed out after {NODE_TIMEOUT_S}s")
    except Exception as e:  # noqa: BLE001 — one node's failure must not sink the query
        res = NodeResult(node_id=node.id, agent=node.agent, op=node.op,
                         status="failed", error=str(e))
    res.ms = int((time.perf_counter() - t0) * 1000)
    await emit({"type": "node_end", "node_id": res.node_id, "status": res.status,
                "ms": res.ms, "summary": _summary(res), "error": res.error})
    return res


async def run(plan: Plan, ctx: dict, emit=None) -> list[NodeResult]:
    emit = emit or _noop
    resolved: dict[str, NodeResult] = {}
    remaining: dict[str, PlanNode] = {n.id: n for n in plan.nodes}

    while remaining:
        ready = [n for n in remaining.values()
                 if all(d in resolved for d in n.depends_on)]
        if not ready:
            # No progress possible (cycle or dangling dep) — skip the rest.
            for n in remaining.values():
                resolved[n.id] = NodeResult(node_id=n.id, agent=n.agent, op=n.op,
                                            status="skipped", error="unsatisfied dependencies")
            break

        results = await asyncio.gather(*(_run_node(n, resolved, ctx, emit) for n in ready))
        for res in results:
            resolved[res.node_id] = res
            remaining.pop(res.node_id, None)

    # Return in the plan's declared order for stable output.
    return [resolved[n.id] for n in plan.nodes]
