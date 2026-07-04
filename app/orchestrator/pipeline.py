"""End-to-end orchestration: the single entry point POST /api/v1/query calls.

    load context ─▶ classify ─▶ plan (DAG) ─▶ execute (parallel) ─▶ synthesize ─▶ persist

Conversation context = the last 5 turns of the same thread (conversation_id), so
"that email about the proposal" resolves against history.
"""
from __future__ import annotations

import json
import time
import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app import cache
from app.ingest import _load_creds
from app.orchestrator import executor
from app.orchestrator import pending as pending_mod
from app.orchestrator.intent import classify, classify_reply
from app.orchestrator.planner import plan
from app.orchestrator.schemas import Intent, QueryResponse
from app.orchestrator.synthesizer import synthesize


async def _load_context(session: AsyncSession, user_id: str, thread_id: str) -> list[dict]:
    rows = (
        await session.execute(
            text(
                "SELECT query, response FROM conversations "
                "WHERE user_id = (:uid)::uuid AND thread_id = (:tid)::uuid "
                "ORDER BY created_at DESC LIMIT 5"
            ),
            {"uid": user_id, "tid": thread_id},
        )
    ).mappings().all()
    return [dict(r) for r in reversed(rows)]  # oldest → newest


async def _load_pending(session: AsyncSession, user_id: str, thread_id: str) -> dict | None:
    """A proposed action is 'open' only if the LATEST turn carries it. Confirm/Discard
    (and any later normal turn) persist a NULL, which supersedes it — so we read the most
    recent row's pending_action directly rather than the last non-NULL one."""
    row = (
        await session.execute(
            text(
                "SELECT pending_action FROM conversations "
                "WHERE user_id = (:uid)::uuid AND thread_id = (:tid)::uuid "
                "ORDER BY created_at DESC LIMIT 1"
            ),
            {"uid": user_id, "tid": thread_id},
        )
    ).first()
    if row is None or row.pending_action is None:
        return None
    pa = row.pending_action
    return json.loads(pa) if isinstance(pa, str) else pa  # asyncpg hands jsonb back as text


async def _persist(session, user_id, thread_id, query, intent_json, response, latency_ms,
                   pending_action=None) -> None:
    await session.execute(
        text(
            "INSERT INTO conversations (user_id, thread_id, query, intent, response, latency_ms, pending_action) "
            "VALUES ((:uid)::uuid, (:tid)::uuid, :q, (:intent)::jsonb, :resp, :lat, (:pa)::jsonb)"
        ),
        {"uid": user_id, "tid": thread_id, "q": query,
         # default=str so any stray datetime/UUID in a pending target serializes cleanly.
         "intent": json.dumps(intent_json, default=str), "resp": response, "lat": latency_ms,
         "pa": json.dumps(pending_action, default=str) if pending_action is not None else None},
    )
    await session.commit()


def _synth_intent(name: str, services: list[str]) -> Intent:
    """A lightweight Intent for the confirm/discard turns that skip classification."""
    return Intent(intent=name, services=services)


async def _noop(_ev):  # default emit sink for the non-streaming path
    return None


async def handle_query(
    session: AsyncSession,
    user_id: str,
    query: str,
    conversation_id: str | None = None,
    confirm: bool = False,
    emit=None,
    confirm_pending: bool = False,
    cancel_pending: bool = False,
    test_mode: bool = False,
) -> QueryResponse:
    """Run the full pipeline. If `emit` (async callable taking a dict) is given, it
    receives orchestration events as they happen: thinking, intent, plan, node_start,
    node_end, synthesis token stream.

    A pending proposed action (a drafted email / event change from a prior turn)
    short-circuits the normal path: `confirm_pending` executes it, `cancel_pending`
    (or a typed "no") discards it, and a typed "yes" re-surfaces it for the Confirm
    button rather than auto-sending — so a stray affirmation can never fire a real write.
    """
    emit = emit or _noop
    t0 = time.perf_counter()
    cache.begin_query()  # reset the per-query cache hit/miss tally
    thread_id = conversation_id or str(uuid.uuid4())
    await emit({"type": "started", "conversation_id": thread_id})

    pending = await _load_pending(session, user_id, thread_id)
    clar = pending if pending and pending.get("kind") == "clarification" else None

    # --- A pending clarification: the next reply ANSWERS our question, it isn't a
    # fresh query. Typed text (even "yes"/"list all"/"ceg ag") is merge-classified
    # against the stored intent further down; only an explicit discard drops it. ---
    if clar and (cancel_pending or pending_mod.is_negation(query)):
        msg = "Okay — dropped that. What else can I help with?"
        latency_ms = int((time.perf_counter() - t0) * 1000)
        await _persist(session, user_id, thread_id, query or "[Discard]",
                       {"intent": "cancel_clarification"}, msg, latency_ms, pending_action=None)
        return QueryResponse(conversation_id=thread_id, response=msg, actions_taken=[],
                             intent=_synth_intent("cancel_clarification", []),
                             needs_confirmation=False, pending_action=None, latency_ms=latency_ms)
    if clar and confirm_pending:  # stale Confirm click — just re-ask the question
        msg = clar.get("question") or "Could you clarify what you'd like me to do?"
        latency_ms = int((time.perf_counter() - t0) * 1000)
        await _persist(session, user_id, thread_id, "[Confirm]",
                       {"intent": "clarification_prompt"}, msg, latency_ms, pending_action=clar)
        return QueryResponse(conversation_id=thread_id, response=msg, actions_taken=[],
                             intent=_synth_intent("clarification_prompt", []),
                             needs_confirmation=False, pending_action=None, latency_ms=latency_ms)

    # --- Confirm button, or a typed "yes" to a non-destructive offer: fulfil it ---
    # A generative follow-up ("summarize this doc") just re-runs its instruction as a
    # fresh turn — the recursive normal run supersedes the pending row, clearing it.
    generative_yes = pending and not confirm_pending and pending_mod.is_affirmation(query) \
        and not pending_mod.is_destructive(pending)
    if pending and pending.get("kind") == "followup" and (confirm_pending or generative_yes):
        return await handle_query(session, user_id, pending["instruction"], thread_id,
                                  confirm=confirm, emit=emit, test_mode=test_mode)

    # --- Confirm button on a destructive write: execute the exact stored action ---
    if pending and confirm_pending:
        await emit({"type": "plan", "data": {"nodes": [
            {"id": "confirm", "agent": pending["agent"], "op": pending["kind"], "depends_on": []}]}})
        await emit({"type": "synthesis_start"})
        text_out, actions, _ok = await pending_mod.execute(session, user_id, pending, emit, test_mode=test_mode)
        # A failed execute (missing scope, expired creds) KEEPS the action pending, so
        # after re-auth the user clicks Confirm again instead of redoing the whole turn.
        keep = None if _ok else pending
        latency_ms = int((time.perf_counter() - t0) * 1000)
        await _persist(session, user_id, thread_id, "[Confirm & send]",
                       {"intent": "confirm_action"}, text_out, latency_ms, pending_action=keep)
        return QueryResponse(conversation_id=thread_id, response=text_out, actions_taken=actions,
                             intent=_synth_intent("confirm_action", [pending["agent"]]),
                             needs_confirmation=not _ok, pending_action=keep, latency_ms=latency_ms)

    # --- Discard button, or a typed "no": drop the pending action ---
    if pending and (cancel_pending or pending_mod.is_negation(query)):
        msg = "Okay — discarded that draft. Nothing was sent."
        latency_ms = int((time.perf_counter() - t0) * 1000)
        await _persist(session, user_id, thread_id, query or "[Discard]",
                       {"intent": "cancel_action"}, msg, latency_ms, pending_action=None)
        return QueryResponse(conversation_id=thread_id, response=msg, actions_taken=[],
                             intent=_synth_intent("cancel_action", []),
                             needs_confirmation=False, pending_action=None, latency_ms=latency_ms)

    # --- Typed affirmation on a DESTRUCTIVE write: re-surface, DON'T auto-send ---
    # (Generative follow-ups were already fulfilled above; only writes reach here.)
    if pending and pending_mod.is_destructive(pending) and pending_mod.is_affirmation(query):
        msg = pending_mod.resurface_text(pending)
        await emit({"type": "intent", "data": {"intent": "confirm_prompt",
                    "services": [pending["agent"]], "entities": {}, "ambiguous": False}})
        latency_ms = int((time.perf_counter() - t0) * 1000)
        await _persist(session, user_id, thread_id, query, {"intent": "confirm_prompt"},
                       msg, latency_ms, pending_action=pending)  # keep it pending for the button
        return QueryResponse(conversation_id=thread_id, response=msg, actions_taken=[],
                             intent=_synth_intent("confirm_prompt", [pending["agent"]]),
                             needs_confirmation=True, pending_action=pending, latency_ms=latency_ms)

    # --- Nothing pending: never run the pipeline on a bare confirmation ---
    # Without this, "yes" gets classified and vector-searched LITERALLY (a Drive
    # search for "yes" returns an arbitrary top hit, which a write node would then
    # target). Also covers a stale Confirm/Discard click racing a cleared pending row.
    if pending is None and (confirm_pending or cancel_pending
                            or pending_mod.is_affirmation(query)
                            or pending_mod.is_negation(query)):
        msg = ("I don't have a pending action to confirm or cancel — it may have already "
               "been resolved. Tell me what you'd like me to do.")
        latency_ms = int((time.perf_counter() - t0) * 1000)
        await _persist(session, user_id, thread_id, query or "[Confirm]",
                       {"intent": "no_pending_action"}, msg, latency_ms, pending_action=None)
        return QueryResponse(conversation_id=thread_id, response=msg, actions_taken=[],
                             intent=_synth_intent("no_pending_action", []),
                             needs_confirmation=False, pending_action=None, latency_ms=latency_ms)

    # --- Normal path ---
    context = await _load_context(session, user_id, thread_id)
    if clar:  # reply to our clarifying question → merge into the stored intent
        intent = await classify_reply(clar, query, context, emit=emit)
    else:
        intent = await classify(query, context, emit=emit)  # emits the intent cache hit/miss
    await emit({"type": "intent", "data": intent.model_dump()})

    if intent.intent == "abandoned":  # the reply walked away from the clarified request
        msg = "Okay — dropped that. What else can I help with?"
        latency_ms = int((time.perf_counter() - t0) * 1000)
        await _persist(session, user_id, thread_id, query, intent.model_dump(), msg,
                       latency_ms, pending_action=None)
        return QueryResponse(conversation_id=thread_id, response=msg, actions_taken=[],
                             intent=intent, needs_confirmation=False,
                             pending_action=None, latency_ms=latency_ms)

    execution_plan = plan(intent, query)
    await emit({"type": "plan", "data": execution_plan.model_dump()})

    # Credentials are only needed to *execute* writes; reads use the pgvector cache.
    # Skip the token refresh entirely unless the caller opted into execution.
    creds = None
    if confirm and not test_mode:  # test mode never touches Google — writes are simulated
        try:
            creds = await _load_creds(session, user_id)
        except Exception:  # noqa: BLE001 — fall back to proposed-only
            creds = None

    ctx = {"session": session, "user_id": user_id, "creds": creds, "confirm": confirm,
           "query": query, "intent": intent, "test_mode": test_mode}
    results = await executor.run(execution_plan, ctx, emit=emit)

    # Surface the per-query embedding cache tally (one search embedding per service node).
    _emb = cache.query_stats()["embedding"]
    await emit({"type": "cache", "layer": "embedding", "hits": _emb["hit"], "misses": _emb["miss"]})

    await emit({"type": "synthesis_start"})
    response_text, actions = await synthesize(query, intent, results, emit=emit)

    # Capture what the next turn can confirm: a proposed write, or — if none — a
    # generative offer the synthesizer made ("shall I summarize this doc?"). Storing the
    # latest offer here is what makes a bare "yes" resolve against THIS turn, not an older one.
    pending_action = pending_mod.extract(results)
    # An unanswered clarifying question is first-class state: the next turn's reply is
    # merge-classified against it instead of being treated as a fresh query. Chained
    # clarifications keep the ORIGINAL query and accumulate slots via the merged intent.
    if pending_action is None and intent.ambiguous and intent.clarification:
        pending_action = {
            "kind": "clarification", "agent": "orchestrator",
            "query": (clar or {}).get("query") or query,
            "intent": intent.model_dump(),
            "question": intent.clarification,
            "label": "awaiting clarification",
        }
    if pending_action is None:
        pending_action = await pending_mod.extract_followup(query, response_text)

    latency_ms = int((time.perf_counter() - t0) * 1000)
    await _persist(session, user_id, thread_id, query, intent.model_dump(), response_text,
                   latency_ms, pending_action=pending_action)

    # A clarification is conversational state, not a confirmable action — persist it
    # (above) so the next turn merges against it, but don't surface Confirm/Discard UI.
    is_clar = pending_action is not None and pending_action.get("kind") == "clarification"
    return QueryResponse(
        conversation_id=thread_id,
        response=response_text,
        actions_taken=actions,
        intent=intent,
        results=results,
        needs_confirmation=pending_action is not None and not is_clar,
        pending_action=None if is_clar else pending_action,
        latency_ms=latency_ms,
    )
