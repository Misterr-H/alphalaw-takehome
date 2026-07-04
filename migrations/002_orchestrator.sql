-- Milestone 2 schema: conversation threading for context tracking ("that email").
-- Purely additive over 001. Run manually:
--   psql "$DATABASE_URL" -f migrations/002_orchestrator.sql
-- (Docker initdb only runs migrations on a *fresh* volume, so apply this by hand
--  against an existing M1 database.)

-- ---------------------------------------------------------------------------
-- Conversation threading
--   001 gave us conversations(id, user_id, query, intent, response, created_at):
--   one row per turn. The API's `conversation_id` is a THREAD id shared across the
--   turns of a dialogue; last-5 context = the 5 most recent rows for that thread.
--   A NULL thread_id means a one-off (single-turn) query.
-- ---------------------------------------------------------------------------
ALTER TABLE conversations
    ADD COLUMN IF NOT EXISTS thread_id UUID;

CREATE INDEX IF NOT EXISTS conversations_thread_idx
    ON conversations (user_id, thread_id, created_at DESC);
