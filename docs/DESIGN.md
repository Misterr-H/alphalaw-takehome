# DESIGN.md — Scaling Strategy

> **Interactive version:** run the app and open **`/simulation`** (or
> `app/static/simulation.html` directly — it's a self-contained page, no build step).
> Drag the load from 1k → 1M and the architecture re-tiers itself, the SLO panel tracks
> the brief's targets, and every tier change logs *why* it engaged. This document is the
> written companion: the same decisions, as text.

The brief asks the system to reach 1M users. The honest engineering answer is **not** "build
all of it now" — it's to know the bottleneck that forces each next piece, and the trigger
that tells you to add it. What ships in this repo is **Tier 0 + the seams** (interfaces
where each tier slots in without a rewrite). Everything past Tier 0 is designed here and
made operable in the simulator, not deployed — a take-home can't stand up US/EU/APAC
regions, and pretending otherwise is the wrong signal.

---

## 0. The request path — where each dependency sits (mirrors the simulator's flow)

The most load-bearing design decision, and the thing the simulator's flow panel shows:
**reads never touch Google.**

- A **read** (search) resolves the query-embedding + intent from **Redis**, then searches
  **pgvector** — Google is *not* on the read path.
- **Celery** runs the **15-min sync** off to the side (pull Google deltas → embed → upsert
  pgvector). That background job is what keeps reads Google-free and fresh.
- The **LLM** (Groq) is a side-call the API makes for intent + synthesis, cached in Redis.
- Only a **write** (draft/send/create/share) calls Google live, on the request path.

Three consequences the simulator makes visible — and which the capacity model below obeys:

- **Google quota** scales with **sync + writes**, not read volume. It stays modest in users
  and only pressures the limit under write/sync load — that's the Tier-2 → Tier-3 trigger.
- A **Redis outage** costs **latency + LLM/embedding spend** (every query re-embeds on
  OpenAI and re-classifies on Groq before the search), *not* Google errors — reads still
  serve from pgvector. In the sim, P99 climbs while the Google row stays green.
- A **Google API outage** breaks **writes + freshness** (that service's sync goes stale),
  but reads keep answering from pgvector — graceful partial degradation, not an outage.

---

## 1. Scale tiers — each row names the bottleneck that forces the next

| Tier | Load (peak RPS) | Provisioning | Bottleneck that triggers the **next** tier |
|------|-----------------|--------------|--------------------------------------------|
| **0 · Single node** *(shipped)* | ≤ ~40 RPS (~10k users) | 1 API process, Postgres+pgvector, in-process `BackgroundTasks` sync, no cache | One box saturates; sync blocks request threads; no cache means every query re-embeds (OpenAI) + re-classifies (Groq), inflating latency |
| **1 · Cache + queue** | ≤ ~200 RPS (~100k) | 4× API behind LB, **Redis** (embedding + intent + context cache, 1h TTL), **Celery** workers, 1 read replica | Cache hit ~82% skips the OpenAI embed + Groq classify, but **pgvector read throughput** on a single shard (+replica) becomes the hot path as load grows |
| **2 · Sharded + HNSW** | ≤ ~600 RPS (~500k) | 16× API, **shard by `user_id`** (8 shards), **ivfflat → HNSW**, 24 Celery | **Per-project Google quota (250 units/s)** — consumed by sync + writes — approaches its limit (~89% at the top of this band), and single-region tail latency for distant users; both force geo-distribution |
| **3 · Multi-region** | > 600 RPS (→1M) | 48× API, 16 shards, 48 Celery, **US/EU/APAC**, geo-routing, per-region tokens/caches/sync | — (target: holds all SLOs at 1M, ~58% peak utilization) |

The trigger column is the deliverable. Anyone can list "add Redis, add Celery, shard, go
multi-region"; the judgment is *when* — and just as importantly, **when not to** (see §4).

---

## 2. The five scaling strategies, mapped to triggers

| Strategy (from brief) | Trigger to introduce it | Why it waits until then |
|---|---|---|
| **Caching** (Redis, 1h TTL) | Tier 1, when repeated query-embeddings / intent classifications start dominating LLM+embedding spend | At Tier 0 the working set is tiny; a cache adds a moving part with no payoff |
| **Async processing** (Celery) | Tier 1, when a 2–5s orchestration would otherwise hold an API worker | `BackgroundTasks` is correct and simpler while one box has spare threads |
| **Pre-computation** (15-min background sync) | Tier 1, once freshness-lag SLO can't be met by on-demand sync | Sync fan-out is cheap at low user counts; batch it when it isn't |
| **Sharding** (by `user_id`) | Tier 2, when pgvector p99 climbs under corpus growth | Data is perfectly partitionable by tenant — no cross-user joins — so sharding is a late, clean lever |
| **Multi-region** (US/EU/APAC) | Tier 3, when cross-region RTT or data residency (GDPR) forces it | Highest-cost, highest-complexity lever; see §4 for why it's last |

---

## 3. Built vs. deferred (and why) — the explicit judgment call

| Area | State | Rationale |
|---|---|---|
| Intent → planner DAG → parallel executor → synthesis | **Built** | The assignment's core; where orchestration judgment shows |
| Hybrid search (metadata filters + pgvector) | **Built** | Metadata-first `WHERE` shrinks the candidate set before the vector sort — faster *and* more precise |
| Graceful partial-failure (executor records failed node, survivors answer) | **Built** | The property multi-service orchestration lives or dies on — demoed via the simulator's fault buttons |
| Encrypted-at-rest tokens, token refresh, degraded-safe writes (`confirm`) | **Built** | Security + safety can't be bolted on later |
| Conversation threading (last-5 context), WebSocket live trace | **Built** *(bonus)* | Anaphora resolution + observability |
| **Multi-turn confirmation** (`pending_action`): propose write → Confirm/Discard, generative follow-ups, clarification merge | **Built** | `app/orchestrator/pending.py` + mig `004`; a stray "yes" can never fire a real write |
| **Test workspace** (seeded Gmail/Cal/Drive, `?test=true`, simulated writes) | **Built** *(bonus)* | `app/testdata.py`; runs all 10 sample queries + writes with no Google account |
| **Redis cache** (query embeddings + intent, 1h TTL) | **Built** | `app/cache.py`; hit/miss surfaced live in the UI. The Tier-1 caching lever, real |
| **Celery task queue** (background sync + Beat schedule) | **Built** | `app/celery_app.py` + `app/tasks.py`; `/sync/trigger` enqueues, queue state shown live |
| Async offload of `/query` orchestration | **Deferred, designed** | The queue currently backs the *sync* role; the request-path offload is §2, a Tier-1 next step |
| `user_id` sharding, multi-region | **Deferred, designed** | Tiers 2–3 above; premature at a take-home's scale, but data is already tenant-partitioned so it's a routing change |
| **Search eval harness** (Precision@5 + <500ms latency) | **Built** | `scripts/eval_search.py`; labeled fixtures, measures both retrieval SLOs vs target |
| Full unit-test suite | **Deferred** | The eval harness exists; component unit tests are the next gap |

The seams matter: API handlers are stateless (horizontal scale is config, not a rewrite),
data is partitioned by `user_id` (sharding is mechanical), and sync already runs off the
request path (Celery is a transport swap, not a redesign).

---

## 4. Multi-region — designed, and deliberately *last*

Deploying US/EU/APAC needs real infrastructure a take-home can't provision, so it's
described, not built. More importantly, it *should* be last even in production:

- **Trigger:** only once (a) cross-region RTT pushes p99 past the 2s SLO for distant users,
  or (b) data-residency/GDPR requires EU data to stay in-region. Not before.
- **Cost it imposes:** OAuth tokens, Redis caches, and pgvector shards all replicate
  per region; the 15-min sync fans out regionally; Google's per-project quota is now a
  per-region budget. That complexity is only worth paying against a real global-tail or
  compliance problem.
- **Design when it lands:** geo-routing at the LB (GeoDNS / anycast) → nearest region;
  tenant home-region pinned in a global routing table; async cross-region replication for
  metadata, region-local vector indexes.

Building this early would be the *opposite* of good scaling judgment — cost with no return.

---

## 5. Metrics to monitor — mapped to where they're measured here

| SLO (brief) | Target | Where it surfaces in this design |
|---|---|---|
| P99 latency | < 2 s | Per-node `ms` already recorded in `NodeResult` + full-pipeline `latency_ms` persisted on `conversations`; aggregate at the LB/APM in Tiers 1+ |
| Cache hit rate | > 80 % | Redis instrumentation (Tier 1); the simulator models the 82–88% warm-cache band |
| Google API errors | < 0.1 % | Per-agent try/except already classifies failures; export as a counter. Quota is consumed by **background sync + live writes** (reads serve from pgvector), tracked against 250 units/s per project/region |
| Index freshness | < 15 min lag | `sync_status.last_synced_at` per service today; Celery-driven 15-min sync at Tier 1 keeps the lag bounded |

The simulator drives all four off a single load model (M/M/1 queueing tail for latency,
quota-overflow for errors, worker-backlog for freshness) so you can *watch* an SLO breach
and see which tier resolves it.

---

## 6. What the simulator demonstrates that prose can't

- **Re-tiering under load** — components appear with a `NEW` badge and a logged reason at
  the exact RPS that forces them.
- **The counterfactual** — turn auto-scale *off*, crank the load, and watch a single node
  blow every SLO. The tiers aren't decoration; you can see what they prevent.
- **Fault injection tied to real code** — "Calendar API down" exercises the executor's
  partial-failure path (failed node recorded, survivors still answer, freshness for that
  service degrades) while reads keep serving from pgvector; "Redis outage" shows the cache
  is load-bearing for **latency + LLM cost** (P99 climbs as every query re-embeds and
  re-classifies) while Google stays untouched. Both are the real behaviors, not hand-waving.
