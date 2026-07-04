"""Fire the assignment's sample queries at a running orchestrator and print results.

Prereqs: the app is running (uvicorn app.main:app --port 8010), an account is connected
and synced, and GROQ_API_KEY is set. Usage:

    python scripts/demo_queries.py [--base http://localhost:8010] [--email you@example.com]

Multi-turn context is exercised by threading a conversation_id through the last pair.
"""
from __future__ import annotations

import argparse
import json
import urllib.request

SINGLE = [
    "What's on my calendar next week?",
    "Find emails from sarah@company.com about the budget",
    "Show me PDFs in Drive from last month",
]
MULTI = [
    "Cancel my Turkish Airlines flight",
    "Prepare for tomorrow's client meeting with Acme Corp",
    "Find events next week that conflict with my out-of-office doc",
    "What's on my calendar next week where john@company.com is invited?",
]
HARD = [
    "Move the meeting with John",
    "Next Tuesday",
]


def post(base: str, email: str | None, query: str, conversation_id: str | None = None):
    url = f"{base}/api/v1/query" + (f"?email={email}" if email else "")
    payload = {"query": query}
    if conversation_id:
        payload["conversation_id"] = conversation_id
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def show(title: str, res: dict) -> None:
    print(f"\n{'='*80}\nQ: {title}")
    print(f"  intent   : {res['intent']['intent']}  services={res['intent']['services']}"
          f"  ambiguous={res['intent']['ambiguous']}")
    print(f"  actions  : {res.get('actions_taken')}")
    print(f"  response : {res['response']}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8010")
    ap.add_argument("--email", default=None)
    args = ap.parse_args()

    for q in SINGLE + MULTI + HARD:
        show(q, post(args.base, args.email, q))

    # Conversation context: a follow-up that refers back to the prior turn.
    print(f"\n{'='*80}\n[conversation context]")
    first = post(args.base, args.email, "Find emails about the Q3 proposal")
    show("Find emails about the Q3 proposal", first)
    cid = first["conversation_id"]
    follow = post(args.base, args.email, "Summarize that email about the proposal", cid)
    show("Summarize that email about the proposal (same thread)", follow)


if __name__ == "__main__":
    main()
