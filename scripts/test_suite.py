"""Unified test suite — run the assignment's sample queries against the seeded test
workspace (no real Google account), demonstrate the confirm/write + multi-turn flows, and
optionally run the Precision@5 + latency eval. This is the single entry point that ties the
test workspace and the retrieval eval together.

    python scripts/test_suite.py            # seed + run all 10 sample queries + write/context demos
    python scripts/test_suite.py --eval     # also run the Precision@5 / <500ms harness
    python scripts/test_suite.py --no-seed  # reuse existing test data (skip re-embedding)

Needs Postgres + OPENAI_API_KEY + GROQ_API_KEY. Writes are simulated into the test tables,
so nothing leaves the machine.
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app import testdata
from app.db import SessionLocal
from app.orchestrator.pipeline import handle_query

SINGLE = [
    "What's on my calendar next week?",
    "Find emails from sarah@company.com about the budget",
    "Show me PDFs in Drive from last month",
]
MULTI = [
    "Prepare for tomorrow's meeting with Acme Corp",
    "Find events next week that conflict with my out-of-office doc",
]
HARD = [
    "Move the meeting with John",       # ambiguous — two Johns
    "Next Tuesday",                     # temporal + timezone
]


def show(title: str, r) -> None:
    print(f"\n{'─' * 82}\nQ: {title}")
    it = r.intent
    print(f"  intent   : {it.intent}   services={it.services}   ambiguous={it.ambiguous}")
    if r.actions_taken:
        print(f"  actions  : {r.actions_taken}")
    if r.needs_confirmation and r.pending_action:
        print(f"  pending  : {r.pending_action.get('kind')} · {r.pending_action.get('label','')}")
    resp = (r.response or "").strip().replace("\n", "\n             ")
    print(f"  response : {resp[:600]}")


async def _q(session, uid, query, cid=None, **kw):
    return await handle_query(session, uid, query, cid, test_mode=True, **kw)


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--eval", action="store_true", help="also run the Precision@5 / <500ms harness")
    ap.add_argument("--no-seed", action="store_true", help="reuse existing test data (skip seeding)")
    args = ap.parse_args()

    async with SessionLocal() as session:
        uid = await testdata.get_or_create_test_user(session)
        if not args.no_seed:
            print("Seeding the test workspace (relative-dated Gmail/Calendar/Drive)…")
            try:
                counts = await testdata.seed_scenario(session, uid)
                print(f"  seeded: {counts['counts']}")
            except Exception as e:  # noqa: BLE001
                print(f"✗ Seeding failed (need OPENAI_API_KEY + Postgres): {e}")
                return

        print("\n" + "=" * 82 + "\nSINGLE-SERVICE")
        for q in SINGLE:
            show(q, await _q(session, uid, q))

        print("\n" + "=" * 82 + "\nMULTI-SERVICE")
        for q in MULTI:
            show(q, await _q(session, uid, q))

        # Write flow: propose a cancellation draft, then Confirm → simulated send.
        print("\n" + "=" * 82 + "\nWRITE FLOW  (propose → Confirm → simulated send)")
        r = await _q(session, uid, "Cancel my Turkish Airlines flight")
        show("Cancel my Turkish Airlines flight", r)
        if r.pending_action:
            r2 = await _q(session, uid, "", r.conversation_id, confirm_pending=True)
            show("[Confirm & send]  (test-mode simulated write)", r2)

        # Context flow: a follow-up that only resolves against the prior turn.
        print("\n" + "=" * 82 + "\nCONVERSATION CONTEXT")
        r = await _q(session, uid, "Find emails about the proposal")
        show("Find emails about the proposal", r)
        show("That email about the proposal  (same thread)",
             await _q(session, uid, "That email about the proposal", r.conversation_id))

        print("\n" + "=" * 82 + "\nHARD CASES")
        for q in HARD:
            show(q, await _q(session, uid, q))

    if args.eval:
        print("\n" + "=" * 82 + "\nRETRIEVAL EVAL  (Precision@5 + <500ms)")
        import eval_search
        await eval_search.run()


if __name__ == "__main__":
    asyncio.run(main())
