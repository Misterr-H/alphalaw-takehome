"""Self-contained test workspace — a seeded Gmail/Calendar/Drive scenario.

Lets the whole system be exercised (all 10 assignment sample queries, multi-turn context,
and write actions) WITHOUT connecting a real Google account. Everything is seeded under one
dedicated **test user** into the same pgvector tables the app already uses, so every code
path — search, agents, planner, synthesis — runs unchanged.

Dates are RELATIVE to seed time, so temporal queries resolve correctly whenever you run it:
  • "Acme Corp meeting" is tomorrow            • "flight" / other events are next week
  • "PDFs from last month" are ~3 weeks back   • an OOO doc overlaps two next-week events
  • two different "John" meetings (ambiguous)   • a "proposal" email for the context case

The same `embed_and_upsert` seeder backs `scripts/eval_search.py`, unifying the eval harness
with the test workspace.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import text

from app.config import settings
from app.db import vec_literal
from app.embeddings import embed_texts

TEST_EMAIL = "test-workspace@alphalaw.local"


# --------------------------------------------------------------------------- #
# Relative-date anchors, computed from `now` at seed time
# --------------------------------------------------------------------------- #
def _anchors(now: datetime) -> dict:
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)
    days_to_mon = (7 - now.weekday()) % 7 or 7          # next calendar Monday
    next_mon = day + timedelta(days=days_to_mon)
    at = lambda d, h: d.replace(hour=h)                  # noqa: E731
    return {
        "tomorrow_10": at(day + timedelta(days=1), 10),
        "next_mon_9": at(next_mon, 9),
        "next_tue_14": at(next_mon + timedelta(days=1), 14),
        "next_wed_11": at(next_mon + timedelta(days=2), 11),
        "next_thu_15": at(next_mon + timedelta(days=3), 15),
        "next_fri_10": at(next_mon + timedelta(days=4), 10),
        "last_month_a": day - timedelta(days=24),
        "last_month_b": day - timedelta(days=19),
        "last_month_c": day - timedelta(days=16),
        "days_ago_10": now - timedelta(days=10),
        "days_ago_5": now - timedelta(days=5),
        "days_ago_4": now - timedelta(days=4),
        "days_ago_3": now - timedelta(days=3),
        "days_ago_2": now - timedelta(days=2),
    }


# --------------------------------------------------------------------------- #
# The scenario. Each item carries a stable id so writes/labels can reference it.
# --------------------------------------------------------------------------- #
def build_scenario(now: datetime) -> dict:
    a = _anchors(now)
    emails = [
        # id, subject, sender, content, received_at
        ("m_tk", "Turkish Airlines Booking Confirmation TK1234", "no-reply@turkishairlines.com",
         "Your flight from Istanbul (IST) to New York (JFK) is confirmed. Booking reference TK1234. "
         "Departure next week. Manage or cancel your booking from your account.", a["days_ago_10"]),
        ("m_bud1", "Q3 Budget review", "sarah@company.com",
         "Attached is the draft Q3 budget. Marketing is up 12%, headcount flat. Please review the numbers "
         "before the finance sign-off.", a["days_ago_5"]),
        ("m_bud2", "Re: Q3 Budget — revised figures", "sarah@company.com",
         "Updated the Q3 budget with finance's corrections on the travel and software lines. Let me know if "
         "the marketing allocation looks right.", a["days_ago_3"]),
        ("m_acme", "Acme Corp — kickoff agenda for our meeting", "diana@acmecorp.com",
         "Looking forward to our meeting. Agenda: partnership scope, the MSA, and next steps. I've shared the "
         "brief in Drive.", a["days_ago_2"]),
        ("m_prop", "The Q3 partnership proposal", "diana@acmecorp.com",
         "Here is the proposal for the Q3 partnership we discussed — pricing, timeline and deliverables. "
         "Happy to walk through it on the call.", a["days_ago_4"]),
        ("m_news", "Weekly travel deals", "deals@travelzoo.com",
         "This week's cheapest flights and hotel bundles worldwide.", a["days_ago_5"]),
    ]
    events = [
        # id, title, description, attendees[list], start, end
        ("e_acme", "Meeting with Acme Corp", "Partnership kickoff with Acme Corp. Review MSA and proposal.",
         ["diana@acmecorp.com"], a["tomorrow_10"], a["tomorrow_10"] + timedelta(hours=1)),
        ("e_john1", "Meeting with John", "Weekly sync with John Doe on the matter.",
         ["john@company.com"], a["next_mon_9"], a["next_mon_9"] + timedelta(hours=1)),
        ("e_flight", "Istanbul → New York Flight", "Turkish Airlines TK1234, IST to JFK.",
         [], a["next_tue_14"], a["next_tue_14"] + timedelta(hours=10)),
        ("e_sync", "Team sync", "Weekly team sync and planning.",
         ["team@company.com"], a["next_wed_11"], a["next_wed_11"] + timedelta(hours=1)),
        ("e_client", "Client strategy call", "Strategy call with the client on Q3 deliverables.",
         ["diana@acmecorp.com"], a["next_thu_15"], a["next_thu_15"] + timedelta(hours=1)),
        ("e_john2", "1:1 with John Smith", "One-on-one with John Smith from Acme.",
         ["john.smith@acmecorp.com"], a["next_fri_10"], a["next_fri_10"] + timedelta(hours=1)),
    ]
    files = [
        # id, name, mime_type, content, modified_at
        ("f_ooo", "Out of Office — next week", _DOC,
         "Out of office notice: I will be away Wednesday and Thursday next week. Please avoid scheduling "
         "meetings on those days; I will have no calendar availability.", a["last_month_c"]),
        ("f_acme", "Acme Corp — partnership brief.pdf", _PDF,
         "Acme Corp partnership brief. Scope of the master services agreement, commercials and the proposed "
         "Q3 timeline for the engagement.", a["last_month_b"]),
        ("f_q2", "Q2 Report.pdf", _PDF,
         "Quarterly report for Q2: revenue, pipeline and headcount summary.", a["last_month_a"]),
        ("f_notes", "Client meeting notes.pdf", _PDF,
         "Notes from the last client meeting: action items, owners and deadlines.", a["last_month_c"]),
        ("f_legal", "CEG AG — Website Legal Pages", _DOC,
         "Website legal pages: terms of use, privacy policy, disclaimers and governing law.", a["last_month_a"]),
    ]
    return {"emails": emails, "events": events, "files": files, "now": now}


_PDF = "application/pdf"
_DOC = "application/vnd.google-apps.document"

# Ground-truth relevance for the assignment's sample queries (used by the CLI/eval to
# score retrieval on the realistic scenario). Sparse by design — real inboxes are.
LABELS = {
    "What's on my calendar next week?": ("gcal", {"e_john1", "e_flight", "e_sync", "e_client", "e_john2"}),
    "Find emails from sarah@company.com about the budget": ("gmail", {"m_bud1", "m_bud2"}),
    "Show me PDFs in Drive from last month": ("gdrive", {"f_acme", "f_q2", "f_notes"}),
    "Cancel my Turkish Airlines flight": ("gmail", {"m_tk"}),
    "Prepare for tomorrow's meeting with Acme Corp": ("gcal", {"e_acme"}),
    "That email about the proposal": ("gmail", {"m_prop"}),
}


# --------------------------------------------------------------------------- #
# Seeding (shared with scripts/eval_search.py)
# --------------------------------------------------------------------------- #
async def embed_and_upsert(session, user_id: str, emails, events, files) -> dict:
    """Embed every item's text in three batches and upsert into the cache tables.
    Idempotent on the natural keys, so re-seeding is safe."""
    e_vecs = await embed_texts([f"{s}\n\n{c}" for (_, s, _, c, _) in emails]) if emails else []
    v_vecs = await embed_texts([f"{t}\n\n{d}" for (_, t, d, _, _, _) in events]) if events else []
    f_vecs = await embed_texts([f"{n}\n\n{c}" for (_, n, _, c, _) in files]) if files else []

    for (eid, subj, sender, content, rcv), vec in zip(emails, e_vecs):
        await session.execute(text(
            "INSERT INTO gmail_cache (user_id,email_id,subject,sender,body_preview,content,embedding,received_at) "
            "VALUES ((:u)::uuid,:i,:s,:se,:bp,:c,(:e)::vector,:ts) "
            "ON CONFLICT (user_id,email_id) DO UPDATE SET subject=EXCLUDED.subject,sender=EXCLUDED.sender,"
            "body_preview=EXCLUDED.body_preview,content=EXCLUDED.content,embedding=EXCLUDED.embedding,"
            "received_at=EXCLUDED.received_at"),
            {"u": user_id, "i": eid, "s": subj, "se": sender, "bp": content[:120], "c": content,
             "e": vec_literal(vec), "ts": rcv})
    for (cid, title, desc, att, start, end), vec in zip(events, v_vecs):
        await session.execute(text(
            "INSERT INTO gcal_cache (user_id,event_id,title,description,attendees,content,embedding,start_time,end_time) "
            "VALUES ((:u)::uuid,:i,:t,:d,:a,:c,(:e)::vector,:st,:en) "
            "ON CONFLICT (user_id,event_id) DO UPDATE SET title=EXCLUDED.title,description=EXCLUDED.description,"
            "attendees=EXCLUDED.attendees,content=EXCLUDED.content,embedding=EXCLUDED.embedding,"
            "start_time=EXCLUDED.start_time,end_time=EXCLUDED.end_time"),
            {"u": user_id, "i": cid, "t": title, "d": desc, "a": att, "c": f"{title} {desc}",
             "e": vec_literal(vec), "st": start, "en": end})
    for (fid, name, mime, content, mod), vec in zip(files, f_vecs):
        await session.execute(text(
            "INSERT INTO gdrive_cache (user_id,file_id,name,mime_type,content,embedding,modified_at,web_view_link) "
            "VALUES ((:u)::uuid,:i,:n,:m,:c,(:e)::vector,:ts,:l) "
            "ON CONFLICT (user_id,file_id) DO UPDATE SET name=EXCLUDED.name,mime_type=EXCLUDED.mime_type,"
            "content=EXCLUDED.content,embedding=EXCLUDED.embedding,modified_at=EXCLUDED.modified_at"),
            {"u": user_id, "i": fid, "n": name, "m": mime, "c": content, "e": vec_literal(vec),
             "ts": mod, "l": f"https://drive.google.com/file/d/{fid}/view"})
    await session.commit()
    return {"gmail": len(emails), "gcal": len(events), "gdrive": len(files)}


async def simulate_write(session, user_id: str, pending: dict, now: datetime | None = None) -> tuple[str, list[str], bool]:
    """Test-mode execution: instead of calling Google, mutate the test tables so the effect
    is visible in the browser (a 'sent' email appears, a created event shows up, etc.).
    Returns (response_text, actions_taken, ok)."""
    if now is None:
        now = datetime.now(ZoneInfo(settings.default_timezone))
    kind = pending["kind"]
    p = pending.get("payload", {})

    if kind == "send_email":
        eid = f"sent_{int(now.timestamp())}"
        content = p.get("body", "")
        vec = (await embed_texts([f"{p.get('subject','')}\n\n{content}"]))[0]
        await session.execute(text(
            "INSERT INTO gmail_cache (user_id,email_id,subject,sender,body_preview,content,embedding,received_at) "
            "VALUES ((:u)::uuid,:i,:s,:se,:bp,:c,(:e)::vector,:ts) "
            "ON CONFLICT (user_id,email_id) DO NOTHING"),
            {"u": user_id, "i": eid, "s": "[Sent] " + p.get("subject", ""), "se": TEST_EMAIL,
             "bp": content[:120], "c": content, "e": vec_literal(vec), "ts": now})
        await session.commit()
        return (f"✓ Sent (simulated in test mode) — “{p.get('subject','')}” to {p.get('to')}. "
                "It now appears in your test Sent mail."), [f"✓ executed: send email to {p.get('to')}"], True

    if kind == "create_event":
        e = p.get("entities", {})
        cid = f"created_{int(now.timestamp())}"
        title = e.get("title", "New event")
        vec = (await embed_texts([title])) [0]
        await session.execute(text(
            "INSERT INTO gcal_cache (user_id,event_id,title,description,attendees,content,embedding,start_time,end_time) "
            "VALUES ((:u)::uuid,:i,:t,:d,:a,:c,(:e)::vector,:st,:en) ON CONFLICT (user_id,event_id) DO NOTHING"),
            {"u": user_id, "i": cid, "t": title, "d": e.get("description", ""),
             "a": e.get("attendees", []), "c": title, "e": vec_literal(vec),
             "st": now + timedelta(days=1), "en": now + timedelta(days=1, hours=1)})
        await session.commit()
        return f"✓ Created (simulated) — the event “{title}” is now on your test calendar.", ["✓ executed: create event"], True

    if kind in ("delete_event", "update_event"):
        ev = (p.get("target_event") or {})
        if kind == "delete_event":
            await session.execute(text("DELETE FROM gcal_cache WHERE user_id=(:u)::uuid AND event_id=:i"),
                                  {"u": user_id, "i": ev.get("event_id")})
            msg = f"✓ Deleted (simulated) — removed “{ev.get('title','')}” from your test calendar."
        else:
            await session.execute(text(
                "UPDATE gcal_cache SET title = title || ' (updated)' WHERE user_id=(:u)::uuid AND event_id=:i"),
                {"u": user_id, "i": ev.get("event_id")})
            msg = f"✓ Updated (simulated) — “{ev.get('title','')}” was modified on your test calendar."
        await session.commit()
        return msg, [f"✓ executed: {kind.replace('_',' ')}"], True

    if kind == "share_file":
        return (f"✓ Shared (simulated) — “{p.get('name','file')}” shared with {p.get('share_with')}."), \
               [f"✓ executed: share file with {p.get('share_with')}"], True

    return f"(test mode) Nothing to simulate for “{kind}”.", [], False


async def get_or_create_test_user(session) -> str:
    """The test user owns all seeded fixtures. Created on first use."""
    uid = (await session.execute(text(
        "INSERT INTO users (email) VALUES (:e) ON CONFLICT (email) DO UPDATE SET email=EXCLUDED.email RETURNING id"),
        {"e": TEST_EMAIL})).scalar()
    await session.commit()
    return str(uid)


async def seed_scenario(session, user_id: str | None = None, now: datetime | None = None) -> dict:
    """(Re)seed the whole scenario for the test user. Wipes the test user's cache first so
    simulated writes from prior runs (sent mail, created/updated events) don't accumulate —
    every reseed yields a pristine, relative-dated workspace. Returns per-service counts."""
    if user_id is None:
        user_id = await get_or_create_test_user(session)
    if now is None:
        now = datetime.now(ZoneInfo(settings.default_timezone))
    for tbl in ("gmail_cache", "gcal_cache", "gdrive_cache"):
        await session.execute(text(f"DELETE FROM {tbl} WHERE user_id = (:u)::uuid"), {"u": user_id})
    await session.commit()
    s = build_scenario(now)
    counts = await embed_and_upsert(session, user_id, s["emails"], s["events"], s["files"])
    return {"user_id": user_id, "counts": counts}
