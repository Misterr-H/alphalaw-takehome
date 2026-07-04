-- Milestone 2: multi-turn confirmation loop.
-- A turn that PROPOSES a write (a drafted email, an event change) stores the exact
-- structured action here, so the next turn — "yeah send it" / a Confirm button —
-- can execute *that* action instead of re-planning from scratch. NULL = nothing pending.
--   psql "$DATABASE_URL" -f migrations/004_pending_action.sql

ALTER TABLE conversations
    ADD COLUMN IF NOT EXISTS pending_action JSONB;
