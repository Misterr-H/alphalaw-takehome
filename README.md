# AlphaLaw Workspace Orchestrator — Milestone 1

OAuth → Google Workspace (Gmail / Calendar / Drive) → OpenAI embeddings → pgvector.

This is the ingestion spine. Once data is flowing into pgvector, Milestone 2 adds
the orchestration layer (intent → planner DAG → per-service agents → synthesis) at
`POST /api/v1/query`.

## Architecture (M1)

```
GET /auth/google  ──▶ Google consent ──▶ /auth/google/callback
                                              │  (tokens encrypted, stored)
                                              ▼
                                          background sync
                                              │
        ┌─────────────────────────────────────┼─────────────────────────────────┐
        ▼                                      ▼                                  ▼
  Gmail API                             Calendar API                         Drive API
        └──────────────── normalize → OpenAI embeddings → pgvector ──────────────┘
```

Key modules: `app/google/oauth.py` (auth flow), `app/google/client.py` (fetch +
normalize), `app/embeddings.py` (batched embeddings), `app/ingest.py` (sync
pipeline + idempotent upserts), `app/search.py` (vector search + metadata-filter
hook), `app/main.py` (API).

## Prerequisites

- Python 3.11+
- Docker (for Postgres+pgvector and Redis)
- An OpenAI API key
- A **fresh/burner Google account** to seed with test data (bookings, meetings,
  legal docs) — keeps your real inbox out of it and lets you control ground truth.

## Setup

### 1. Google Cloud (the ~15 min only you can do)

1. Create a project at <https://console.cloud.google.com>.
2. **APIs & Services → Enable APIs**: enable **Gmail API**, **Google Calendar API**,
   **Google Drive API**.
3. **OAuth consent screen**: User type **External**, fill the basics, publishing
   status **Testing**, and add your burner account under **Test users**.
   (Testing mode lets you use the restricted Gmail/Drive scopes without Google
   verification. Note: refresh tokens in testing mode expire after 7 days.)
4. **Credentials → Create credentials → OAuth client ID → Web application**.
   Add authorized redirect URI: `http://localhost:8010/auth/google/callback`.
5. Copy the client ID + secret into `.env`.

### 2. Environment

```bash
cp .env.example .env
# generate the token-encryption key:
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# paste it as FERNET_KEY in .env, then add OPENAI_API_KEY + the Google client id/secret
```

### 3. Postgres + pgvector

**Option A — Docker:**
```bash
docker compose up -d                 # Postgres+pgvector (auto-runs the migration) + Redis
```

**Option B — native (macOS, no Docker):**
```bash
brew install postgresql@17 pgvector
brew services start postgresql@17
export PATH="/opt/homebrew/opt/postgresql@17/bin:$PATH"
createuser -s postgres            # matches the postgres:postgres DATABASE_URL (trust auth)
createdb -O postgres orchestrator
psql -h localhost -U postgres -d orchestrator -f migrations/001_init.sql
```
(Redis isn't needed for Milestone 1.)

### 4. Run the app

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --port 8010 --reload
```

## Connect an account & flow data in

1. Open <http://localhost:8010/auth/google> in a browser.
2. Approve consent (click through the "unverified app" warning — it's your own test app).
3. The callback stores encrypted tokens and kicks off a background sync.
4. Check progress:
   ```bash
   curl "http://localhost:8010/sync/status"
   ```
5. Confirm embeddings + vector search work:
   ```bash
   curl "http://localhost:8010/search?service=gmail&q=turkish%20airlines%20booking"
   curl "http://localhost:8010/search?service=gcal&q=meeting%20with%20acme"
   ```
6. Re-sync any time:
   ```bash
   curl -X POST "http://localhost:8010/sync/trigger"
   ```

## Endpoints

| Method | Path                     | Purpose                                    |
|--------|--------------------------|--------------------------------------------|
| GET    | `/health`                | liveness                                   |
| GET    | `/auth/google`           | begin OAuth                                |
| GET    | `/auth/google/callback`  | token exchange + start sync                |
| POST   | `/sync/trigger`          | enqueue a background sync (Celery, falls back to in-process) |
| GET    | `/sync/status`           | last sync time + counts per service        |
| GET    | `/search`                | dev helper: semantic search over a service |
| POST   | `/api/v1/query`          | **M2** orchestrator (see below)            |
| GET    | `/api/v1/observability`  | live Redis cache (keys/TTLs/hit-rate) + Celery queue state |
| POST   | `/api/v1/test/seed`      | seed the test workspace (relative-dated fixtures)          |
| GET    | `/api/v1/test/status`    | test-workspace per-service counts                          |
| GET    | `/api/v1/test/data`      | browse seeded test items (`?service=gmail\|gcal\|gdrive`)   |

**API reference:** import [`docs/AlphaLaw.postman_collection.json`](docs/AlphaLaw.postman_collection.json)
into Postman — every endpoint with example bodies, the propose→confirm write flow (it auto-chains
`conversation_id`), and test-mode variants. FastAPI also serves the live OpenAPI spec at
`/openapi.json` and interactive Swagger UI at `/docs`.

## Web UI (chat + live observability)

Open <http://localhost:8010/> for a single-file React app (no build step — CDN modules):
a chat interface with past-conversation history on the left and a **live orchestration
trace** on the right. It streams over a WebSocket (`/api/v1/query/stream`) and shows, in
real time as each query runs: the model's **thinking**, the classified **intent**, the
**execution DAG** (each node's status + latency), and the **synthesis** tokens as they
generate. This exercises the *WebSocket real-time updates* and *conversation context*
bonus items. Frontend: `app/static/index.html`.

## Milestone 2 — the orchestrator

`POST /api/v1/query` runs the full pipeline:

```
query ─▶ intent classifier (Groq) ─▶ query planner (DAG) ─▶ executor (parallel agents)
        ─▶ Gmail / GCal / Drive agents ─▶ response synthesizer (Groq) ─▶ NL answer
```

- **Intent** (`app/orchestrator/intent.py`): resolves relative dates ("next Tuesday") using
  the current time + `DEFAULT_TIMEZONE`, resolves anaphora ("that email") from the last 5
  turns of the thread, and flags ambiguity ("which John?").
- **Planner** (`planner.py`): deterministic DAG — one parallel `search` node per service,
  plus dependent write nodes (e.g. a cancellation draft that `depends_on` the gmail + gcal
  searches). No LLM hop → lower latency, inspectable plans.
- **Executor** (`executor.py`): runs each dependency-satisfied wave concurrently; a failed
  node degrades to partial results instead of sinking the query.
- **Agents** (`app/agents/`): reads use the pgvector cache + metadata filters; writes
  (draft/send/create/delete/share) are **proposed dry-runs** unless the request sets
  `confirm=true`.
- **Confirmation loop** (`pending.py` + migration `004`): a proposed write is stored as a
  `pending_action`; the next turn's **Confirm** button executes *that exact action*,
  **Discard** / "no" drops it, and a typed "yes" re-surfaces it for the button — so a stray
  affirmation can never fire a real write. The same machine handles generative offers
  ("summarize this doc?" → "yes" fulfils it) and replies to a clarifying question.

**Reasoning LLM:** Groq (`openai/gpt-oss-120b`). Add `GROQ_API_KEY` to `.env`. Embeddings
stay on OpenAI. (We use JSON-object mode + Pydantic validation + retry rather than strict
`json_schema`, which gpt-oss-120b handles unreliably on Groq.)

**Run migrations 002–004** (thread_id for context, latency, and `pending_action` for the
multi-turn confirm loop):
```bash
psql "$DATABASE_URL" -f migrations/002_orchestrator.sql
psql "$DATABASE_URL" -f migrations/003_latency.sql
psql "$DATABASE_URL" -f migrations/004_pending_action.sql
```

**Examples** (reads work on the M1 read-only token):
```bash
curl -sX POST localhost:8010/api/v1/query -H 'content-type: application/json' \
  -d '{"query":"What'\''s on my calendar next week?"}'

curl -sX POST localhost:8010/api/v1/query -H 'content-type: application/json' \
  -d '{"query":"Cancel my Turkish Airlines flight"}'          # multi-service + proposed draft
```
Thread a follow-up by passing the returned `conversation_id`. Run
`python scripts/demo_queries.py` to fire all 10+ sample queries at once.

## Test workspace — run everything without a Google account

A seeded Gmail/Calendar/Drive scenario (`app/testdata.py`) lets you exercise the whole system
— all 10 sample queries, multi-turn context, and **write actions** — with **no OAuth**. Dates
are relative to seed time, so "tomorrow's Acme meeting", "flights next week", and "PDFs from
last month" all resolve. Everything lives under one dedicated **test user** in the same
pgvector tables, and writes are **simulated** into those tables (nothing leaves the machine).

**In the UI** (`http://localhost:8010/`): flip **🧪 Test workspace** in the sidebar → **Seed** →
browse the mock Inbox/Calendar/Drive, then chat against it. A confirmed send/create appears
right in the browser.

**From the CLI** — the unified suite seeds, runs the 10 sample queries (incl. a propose→Confirm
write flow and a context follow-up), and optionally the retrieval eval:
```bash
python scripts/test_suite.py            # seed + all 10 sample queries + write/context demos
python scripts/test_suite.py --eval     # also run Precision@5 / <500ms
```

**Via the API**: `POST /api/v1/test/seed`, then add `?test=true` to `/api/v1/query` (or send
`{"test": true}` on the WebSocket) to run against the test workspace.

## Search eval — Precision@5 + <500ms latency

The Embedding-Quality rubric wants two *measured* retrieval-layer numbers. `scripts/eval_search.py`
seeds a labeled fixture set (six topic clusters of 5 relevant docs each + distractors that share
vocabulary), runs each query through the real `semantic_search` path, and reports both metrics
against target — cold (query embedding uncached) vs warm (Redis hit):

```bash
python scripts/eval_search.py           # needs Postgres + OPENAI_API_KEY (+ Redis for the warm column)
```
```
query                             svc     P@5  hits   cold ms   warm ms
turkish airlines flight booking   gmail  1.00   5/5       ...       ...
Q3 budget emails from sarah       gmail  1.00   5/5       ...       ...
...
mean Precision@5 : 0.9xx   (target > 0.80)
latency warm     : p50 ..ms  p95 ..ms   (target < 500ms)
VERDICT  Precision@5: PASS ✓   <500ms: PASS ✓
```
It creates a throwaway eval user and removes it afterward (`--keep` to retain the fixtures).

**Write actions & re-auth:** M1 granted read-only scopes. To actually create drafts / events
etc. (`confirm=true`), re-run `/auth/google` — `GOOGLE_SCOPES` now also requests
`gmail.compose`, `gmail.send`, `calendar`, and `drive.file`. Without the new grant, write
ops fail soft and return the proposed action.

## Security notes

- OAuth tokens are **Fernet-encrypted at rest** (`app/crypto.py`) — a DB leak does
  not expose usable Google credentials. Production: swap for KMS envelope
  encryption + rotation.
- `OAUTHLIB_INSECURE_TRANSPORT=1` is dev-only (http localhost). Remove for prod (https).

## Delivered in Milestone 2 (core orchestration)

- Intent classification, query-planner **DAG**, per-service agents, response synthesis
  (`POST /api/v1/query`)
- **Hybrid search**: metadata filters (sender, attendee, mime, date ranges) layered on the
  vector search in `app/search.py`
- Conversation **context threading** (last-5 turns per `conversation_id`)
- Graceful **partial-failure** handling across services; degraded-safe write ops
- **Redis cache** (`app/cache.py`): query embeddings + intent classifications, 1h TTL, with
  per-query hit/miss surfaced in the live trace and a lifetime hit-rate in the UI
- **Celery task queue** (`app/celery_app.py`, `app/tasks.py`): background sync off the request
  path, with a Beat schedule for the 15-min pre-computation; `/sync/trigger` enqueues to it

## Redis + Celery (running them)

Redis comes up with `docker compose up -d`. The cache degrades safely if Redis is absent
(queries just run uncached), so this is optional for a basic demo but powers the infra panel.

```bash
# a Celery worker (consumes the sync queue)
celery -A app.celery_app.celery_app worker --loglevel=info
# optional: Beat, for the automatic 15-min sync
celery -A app.celery_app.celery_app beat --loglevel=info
```

Open <http://localhost:8010/> — the right rail shows, live: per-query **cache hit/miss**, the
**stored Redis keys** (with TTLs), the cache **hit-rate**, and the **Celery queue** (workers /
queued / active). The **Sync now** button enqueues a task you can watch move through the queue.

## Still deferred (documented, not built)

- Per-user rate limiting, `user_id` sharding, multi-region (see `docs/DESIGN.md`)
- Full pytest suite (the search eval harness `scripts/eval_search.py` exists; unit tests don't yet)
- Thread-aware **chunking**, temporal decay, PDF/docx content extraction
- OAuth `state` CSRF check
- Async **offload of the `/query` orchestration** itself (the queue currently backs the sync
  role; the request-path offload is designed in `docs/DESIGN.md`)
