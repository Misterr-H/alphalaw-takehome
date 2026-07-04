"""Multi-turn confirmation loop — the pending-action state machine.

When a turn proposes a write (a drafted email, an event change) the orchestrator stores
the *exact structured action* (see `extract`). The follow-up then has three safe outcomes,
none of which re-plans or searches:

  • the user clicks **Confirm & send**  → `execute` runs the stored action (confirm=true)
  • the user clicks **Discard**         → the pending action is cleared
  • the user *types* an affirmation      → we re-surface the draft + the Confirm button
    ("yeah send it") — we DON'T auto-send, keeping the human-in-the-loop gate the user chose

This is why turn 2 no longer flails into a Gmail search: a pending action short-circuits
the classify→plan→execute path entirely.
"""
from __future__ import annotations

import asyncio
import re

from app.google import client
from app.llm import chat_json
from app.orchestrator.schemas import Followup

# Write actions that need the explicit-Confirm-button gate. A generative follow-up
# (summarize / draft an agenda) is not destructive → a typed "yes" just runs it.
# share_file counts: it grants an external party access to a document.
_DESTRUCTIVE = {"send_email", "delete_event", "update_event", "create_event", "share_file"}


def is_destructive(pending: dict | None) -> bool:
    return bool(pending) and pending.get("kind") in _DESTRUCTIVE

# Clear yes / no signals, token-based so multi-word affirmations ("yeah send it") work
# while modified instructions ("send it to bob instead", "yes but change the subject")
# fall through to normal classification. Deliberately conservative: an affirmation must
# be composed ENTIRELY of allowed words *and* contain at least one strong "core" word.
_CORE_AFFIRM = {"y", "yes", "yeah", "yea", "yep", "yup", "sure", "ok", "okay", "k",
                "confirm", "confirmed", "send", "go", "do", "proceed", "please",
                "absolutely", "definitely", "👍"}
_OK_AFFIRM = _CORE_AFFIRM | {"it", "ahead", "now", "the", "email", "draft", "and",
                             "for", "right", "away", "sounds", "looks", "good", "yeah"}
# Negations use the same all-tokens rule as affirmations. A single stray negate word
# must NOT discard the pending action: "no check legal docs on drive and send them to
# bob@x.com" is a new instruction (falls through to classification), not a "no".
_CORE_NEGATE = {"no", "nope", "nah", "cancel", "discard", "stop", "abort", "dont",
                "nevermind", "never", "wait", "hold", "👎"}
_OK_NEGATE = _CORE_NEGATE | {"it", "that", "this", "the", "them", "draft", "email",
                             "mind", "do", "not", "on", "send", "thanks", "thank",
                             "you", "please"}


def _tokens(query: str) -> list[str]:
    return re.findall(r"[a-z0-9]+|👍|👎", (query or "").lower().replace("'", ""))


def is_affirmation(query: str) -> bool:
    t = _tokens(query)
    return bool(t) and any(w in _CORE_AFFIRM for w in t) and all(w in _OK_AFFIRM for w in t)


def is_negation(query: str) -> bool:
    t = _tokens(query)
    return bool(t) and any(w in _CORE_NEGATE for w in t) and all(w in _OK_NEGATE for w in t)


def extract(results) -> dict | None:
    """Pull a structured pending action out of a proposed (not-yet-executed) write result.
    Returns None when the turn proposed nothing executable."""
    for r in results:
        data = r.data
        if not (isinstance(data, dict) and data.get("action") and not data.get("executed")):
            continue
        action = data["action"]
        if action in ("draft_email", "send_email") and data.get("draft"):
            d = data["draft"]
            return {
                "kind": "send_email",
                "agent": "gmail",
                "payload": {"to": d.get("to"), "subject": d.get("subject"), "body": d.get("body")},
                "label": f"email to {d.get('to')}",
            }
        # update/delete need a real target — never store a pending action on an empty one.
        if action in ("update_event", "delete_event") and not data.get("target_event"):
            continue
        if action in ("update_event", "delete_event", "create_event"):
            return {
                "kind": action,
                "agent": "gcal",
                "payload": {"target_event": data.get("target_event"), "entities": data.get("entities", {})},
                "label": action.replace("_", " "),
            }
        if action == "share_file" and data.get("target_file") and data.get("share_with"):
            f = data["target_file"]
            return {
                "kind": "share_file",
                "agent": "gdrive",
                "payload": {"file_id": f.get("file_id"), "name": f.get("name"),
                            "share_with": data["share_with"]},
                "label": f'share “{f.get("name", "file")}” with {data["share_with"]}',
            }
    return None


# --------------------------------------------------------------------------- #
# Generative follow-ups: when the synthesizer OFFERS a next action ("shall I
# summarize this doc?"), capture it so a later "yes" runs *that* — not whatever
# older question the LLM would otherwise latch onto.
# --------------------------------------------------------------------------- #
_OFFER = re.compile(
    r"(would you like|shall i|should i|want me to|do you want me to|"
    r"i can (open|create|draft|generate|summar|prepare|pull|send|build|write)|"
    r"let me know if you|would you like me to)",
    re.IGNORECASE,
)

_FOLLOWUP_SYS = (
    "The assistant just either OFFERED to perform a next action, or ASKED the user for "
    "information. Decide which. Return ONLY JSON: "
    '{"offers_action": bool, "instruction": string|null, "label": string|null}.\n'
    "- offers_action=true ONLY when it offered to DO something it can execute on its own "
    "(summarize a doc, draft an agenda, share a file). Then `instruction` is ONE concrete "
    "imperative the system can run unattended (e.g. \"summarize the CEG AG Website Legal "
    "Pages document\"), and `label` is a short human phrase (e.g. \"summarize the legal doc\").\n"
    "- offers_action=false when it only asked the user to PROVIDE information (a date, a "
    "choice) — there is nothing to execute yet."
)


async def extract_followup(query: str, response: str) -> dict | None:
    """If the response offered a next action, structure it as a pending follow-up."""
    if not response or not _OFFER.search(response):
        return None
    try:
        fu = await chat_json(_FOLLOWUP_SYS,
                             f'User asked: "{query}"\nAssistant replied:\n"{response}"', Followup)
    except Exception:  # noqa: BLE001 — extraction is best-effort; no offer captured on failure
        return None
    if fu.offers_action and fu.instruction:
        return {"kind": "followup", "agent": "orchestrator",
                "instruction": fu.instruction, "label": fu.label or fu.instruction}
    return None


def resurface_text(pending: dict) -> str:
    """What we say when the user TYPES a 'yes' — re-present the draft, defer to the button."""
    if pending["kind"] == "send_email":
        p = pending["payload"]
        return (
            f"Your draft is ready to send — **{pending['label']}**\n\n"
            f"**Subject:** {p.get('subject','')}\n\n"
            f"{p.get('body','')}\n\n"
            "Click **Confirm & send** below to send it, or **Discard** to drop it."
        )
    return (
        f"The **{pending['label']}** is ready. Click **Confirm & send** to apply it, "
        "or **Discard** to drop it."
    )


async def execute(session, user_id, pending: dict, emit, test_mode: bool = False) -> tuple[str, list[str], bool]:
    """Execute a confirmed pending action. Degrades safely: if credentials / write scopes
    are missing, reports that instead of raising. In test mode, mutate the seeded test
    tables instead of calling Google. Returns (response_text, actions_taken, ok)."""
    from app.ingest import _load_creds  # local import avoids a cycle

    await emit({"type": "node_start", "node_id": "confirm", "agent": pending["agent"],
                "op": pending["kind"], "depends_on": []})

    # Test mode: never touch Google — simulate the write into the test workspace.
    if test_mode:
        from app import testdata  # local import avoids a cycle
        out = await testdata.simulate_write(session, user_id, pending)
        await emit({"type": "node_end", "node_id": "confirm", "status": "ok" if out[2] else "failed",
                    "ms": 0, "summary": "simulated", "error": None})
        return out

    try:
        creds = await _load_creds(session, user_id)
    except Exception:  # noqa: BLE001
        creds = None
    if creds is None:
        msg = ("I couldn't reach your Google credentials to execute this — re-connect via "
               "`/auth/google` (the write scopes) and try again. The draft is preserved.")
        await emit({"type": "node_end", "node_id": "confirm", "status": "failed",
                    "ms": 0, "summary": "no credentials", "error": "no credentials"})
        return msg, [], False

    try:
        if pending["kind"] == "send_email":
            p = pending["payload"]
            res = await asyncio.to_thread(client.send_message, creds, p["to"], p["subject"], p["body"])
            text = f"✓ Sent — {pending['label']} (message id `{res.get('id','?')}`)."
            actions = [f"✓ executed: send email to {p['to']}"]
        elif pending["kind"] == "delete_event":
            ev = (pending["payload"].get("target_event") or {})
            res = await asyncio.to_thread(client.delete_event, creds, ev.get("event_id"))
            text = f"✓ Deleted the calendar event “{ev.get('title','')}”."
            actions = ["✓ executed: delete event"]
        elif pending["kind"] == "update_event":
            ev = (pending["payload"].get("target_event") or {})
            res = await asyncio.to_thread(client.update_event, creds, ev.get("event_id"),
                                          pending["payload"].get("entities", {}))
            text = f"✓ Updated the calendar event “{ev.get('title','')}”."
            actions = ["✓ executed: update event"]
        elif pending["kind"] == "create_event":
            e = pending["payload"].get("entities", {})
            res = await asyncio.to_thread(client.create_event, creds, e.get("title", "New event"),
                                          e.get("start", ""), e.get("end", ""),
                                          e.get("attendees", []), e.get("description", ""))
            text = "✓ Created the calendar event."
            actions = ["✓ executed: create event"]
        elif pending["kind"] == "share_file":
            p = pending["payload"]
            res = await asyncio.to_thread(client.share_file, creds, p["file_id"], p["share_with"])
            text = f"✓ Shared “{p.get('name', 'the file')}” with {p['share_with']}."
            actions = [f"✓ executed: share file with {p['share_with']}"]
        else:
            return f"I don't know how to execute “{pending['kind']}”.", [], False

        await emit({"type": "node_end", "node_id": "confirm", "status": "ok",
                    "ms": 0, "summary": "executed", "error": None})
        return text, actions, True
    except Exception as e:  # noqa: BLE001 — likely a missing scope; stay degraded-safe
        await emit({"type": "node_end", "node_id": "confirm", "status": "failed",
                    "ms": 0, "summary": "failed", "error": str(e)})
        return (f"I tried to execute it but Google rejected the call (likely a missing write "
                f"scope — re-auth via `/auth/google`): {e}"), [], False
