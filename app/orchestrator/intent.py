"""Intent Classifier — natural language query → structured Intent.

The prompt injects the current date + timezone so the model resolves relative
temporal expressions ("next Tuesday", "tomorrow", "next week") into absolute ISO
ranges, and injects the last few conversation turns so anaphora ("that email")
resolves against context. Few-shot examples cover single-service, multi-service,
temporal, and ambiguous cases.
"""
from __future__ import annotations

import json
from datetime import datetime
from zoneinfo import ZoneInfo

from app import cache
from app.config import settings
from app.llm import chat_json
from app.orchestrator.schemas import Intent

_SYSTEM = """You are the intent classifier for a Google Workspace orchestrator that spans
Gmail, Google Calendar, and Google Drive. Convert the user's natural-language query into a
single JSON object. Output ONLY the JSON — no prose, no code fences.

Schema:
{
  "services":  string[]  // subset of ["gmail","gcal","gdrive"] the query needs
  "intent":    string    // snake_case, e.g. search_calendar, find_emails, cancel_flight,
                         //   prepare_meeting, move_meeting, find_conflicts, share_file
  "entities":  object    // extracted slots: airline, sender, attendee, client, mime_type,
                         //   keywords (string[]), location, share_with, etc. Omit unknown slots.
                         //   The address a file/email should go TO is ALWAYS "share_with".
  "date_range": { "start": ISO8601|null, "end": ISO8601|null } | null   // resolved window
  "steps":     string[]  // high-level plan, e.g. ["search_gmail_for_booking",
                         //   "find_calendar_event","draft_cancellation_email"]
  "ambiguous": boolean   // true if you cannot proceed without asking the user
  "clarification": string|null  // the question to ask when ambiguous
  "needs_prior_context": boolean  // true if the query refers to earlier turns ("that email")
}

Rules:
- Resolve ALL relative dates using the provided "Current time" and timezone. A calendar
  "week" is Mon-Sun. "next week" = the following Mon..Sun. "tomorrow" = the next full day.
  "next <weekday>" (e.g. "next Tuesday") = the FIRST occurrence of that weekday strictly
  AFTER today (never today); compute it from the given Current time's weekday, and a bare
  weekday query is a single-day range for that date.
- gmail for mail, gcal for events/meetings/flights-on-calendar, gdrive for files/docs/PDFs.
- A flight cancellation touches BOTH the gmail booking and the gcal event.
- Set ambiguous=true ONLY when a referent is genuinely under-specified (e.g. "the meeting
  with John" when multiple Johns/meetings could match) — then write a clarification question.
- mime_type hints: "PDF"→"application/pdf", "doc/Google Doc"→"application/vnd.google-apps.document".
"""

_FEWSHOT = """Examples (Current time = 2026-07-03T09:00:00-04:00, America/New_York):

Q: "What's on my calendar next week?"
{"services":["gcal"],"intent":"search_calendar","entities":{},"date_range":{"start":"2026-07-06T00:00:00-04:00","end":"2026-07-12T23:59:59-04:00"},"steps":["search_events"],"ambiguous":false,"clarification":null,"needs_prior_context":false}

Q: "Find emails from sarah@company.com about the budget"
{"services":["gmail"],"intent":"find_emails","entities":{"sender":"sarah@company.com","keywords":["budget"]},"date_range":null,"steps":["search_gmail"],"ambiguous":false,"clarification":null,"needs_prior_context":false}

Q: "Show me PDFs in Drive from last month"
{"services":["gdrive"],"intent":"find_files","entities":{"mime_type":"application/pdf"},"date_range":{"start":"2026-06-01T00:00:00-04:00","end":"2026-06-30T23:59:59-04:00"},"steps":["search_files"],"ambiguous":false,"clarification":null,"needs_prior_context":false}

Q: "Cancel my Turkish Airlines flight"
{"services":["gmail","gcal"],"intent":"cancel_flight","entities":{"airline":"Turkish Airlines","keywords":["flight","booking"]},"date_range":null,"steps":["search_gmail_for_booking","find_calendar_event","draft_cancellation_email"],"ambiguous":false,"clarification":null,"needs_prior_context":false}

Q: "Prepare for tomorrow's client meeting with Acme Corp"
{"services":["gcal","gmail","gdrive"],"intent":"prepare_meeting","entities":{"client":"Acme Corp","keywords":["Acme"]},"date_range":{"start":"2026-07-04T00:00:00-04:00","end":"2026-07-04T23:59:59-04:00"},"steps":["find_calendar_event","search_client_emails","pull_drive_documents"],"ambiguous":false,"clarification":null,"needs_prior_context":false}

Q: "What's on my calendar next week where john@company.com is invited?"
{"services":["gcal"],"intent":"search_calendar","entities":{"attendee":"john@company.com"},"date_range":{"start":"2026-07-06T00:00:00-04:00","end":"2026-07-12T23:59:59-04:00"},"steps":["search_events","filter_by_attendee"],"ambiguous":false,"clarification":null,"needs_prior_context":false}

Q: "Share the Q3 budget doc with bob@company.com"
{"services":["gdrive"],"intent":"share_file","entities":{"share_with":"bob@company.com","keywords":["Q3","budget"]},"date_range":null,"steps":["search_files","share_file"],"ambiguous":false,"clarification":null,"needs_prior_context":false}

Q: "Move the meeting with John"
{"services":["gcal"],"intent":"move_meeting","entities":{"attendee_name":"John"},"date_range":null,"steps":["search_events"],"ambiguous":true,"clarification":"You have meetings with more than one John — which one should I move, and to when?","needs_prior_context":false}

Q: "Next Tuesday"
{"services":["gcal"],"intent":"search_calendar","entities":{},"date_range":{"start":"2026-07-07T00:00:00-04:00","end":"2026-07-07T23:59:59-04:00"},"steps":["search_events"],"ambiguous":false,"clarification":null,"needs_prior_context":false}

Q: "That email about the proposal"
{"services":["gmail"],"intent":"find_emails","entities":{"keywords":["proposal"]},"date_range":null,"steps":["search_gmail"],"ambiguous":false,"clarification":null,"needs_prior_context":true}
"""


def _context_block(context: list[dict]) -> str:
    if not context:
        return "(no prior turns)"
    lines = []
    for turn in context[-5:]:
        lines.append(f'- user: "{turn.get("query", "")}"')
        resp = (turn.get("response") or "").strip().replace("\n", " ")
        if resp:
            lines.append(f"  assistant: {resp[:200]}")
    return "\n".join(lines)


async def classify(query: str, context: list[dict] | None = None, emit=None) -> Intent:
    # Cache the classification (1h TTL) — a repeat of the same query in the same
    # conversation/day skips the Groq round-trip entirely.
    key = cache.intent_key(query, context)
    cached = await cache.get_intent(key)
    if cached is not None:
        if emit:
            await emit({"type": "cache", "layer": "intent", "event": "hit"})
        return Intent(**cached)
    if emit:
        await emit({"type": "cache", "layer": "intent", "event": "miss"})

    tz = ZoneInfo(settings.default_timezone)
    now = datetime.now(tz)
    user = (
        f"Current time: {now.isoformat()} ({settings.default_timezone})\n"
        f"Recent conversation (oldest→newest):\n{_context_block(context or [])}\n\n"
        f'Classify this query:\n"{query}"'
    )
    on_reasoning = None
    if emit:
        async def on_reasoning(text):  # noqa: E306
            await emit({"type": "thinking", "stage": "intent", "text": text})
    intent = await chat_json(_SYSTEM + "\n\n" + _FEWSHOT, user, Intent, on_reasoning=on_reasoning)
    await cache.set_intent(key, intent.model_dump(), query)
    return intent


_MERGE_SYS = _SYSTEM + """

SPECIAL CASE — the assistant just asked the user a CLARIFYING QUESTION about an
under-specified request. The query you are classifying is the user's REPLY to that
question, not a fresh request. Apply these rules on top of the schema above:
- If the reply answers the question (even tersely — a name, a keyword, "the CEG AG one",
  "the 3pm one") return the ORIGINAL intent with the missing slot(s) filled from the reply.
  Keep every original entity (share_with, airline, attendee, …) and merge in the new ones
  (e.g. keywords naming the chosen item). Set ambiguous=false.
- If the reply asks to see the options ("list all", "show me them", "which ones are there?"),
  keep the original intent, services and entities, but set ambiguous=true with an updated
  clarification (e.g. "Which of these should I share?") — the search results will be listed.
- If the reply is an unrelated new request, classify it fresh on its own terms.
- If the reply abandons the request ("never mind", "forget it", "no"), return
  {"services":[],"intent":"abandoned","entities":{},"date_range":null,"steps":[],
   "ambiguous":false,"clarification":null,"needs_prior_context":false}."""


async def classify_reply(clar: dict, query: str, context: list[dict] | None = None,
                         emit=None) -> Intent:
    """Classify a reply to a pending clarification by MERGING it into the original intent.
    Not cached — the result depends on the stored clarification state, not the text alone."""
    tz = ZoneInfo(settings.default_timezone)
    now = datetime.now(tz)
    user = (
        f"Current time: {now.isoformat()} ({settings.default_timezone})\n"
        f"Recent conversation (oldest→newest):\n{_context_block(context or [])}\n\n"
        f'Original request: "{clar.get("query", "")}"\n'
        f"Intent so far (slots may be missing): {json.dumps(clar.get('intent', {}))}\n"
        f'Clarifying question the assistant asked: "{clar.get("question", "")}"\n\n'
        f'Classify the user\'s reply:\n"{query}"'
    )
    on_reasoning = None
    if emit:
        async def on_reasoning(text):  # noqa: E306
            await emit({"type": "thinking", "stage": "intent", "text": text})
    return await chat_json(_MERGE_SYS, user, Intent, on_reasoning=on_reasoning)
