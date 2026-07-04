-- Milestone 2: persist per-query wall-clock so the UI can show "⏱ Xs total" even
-- after a refresh (history is reloaded from this table). Additive over 002.
--   psql "$DATABASE_URL" -f migrations/003_latency.sql

ALTER TABLE conversations
    ADD COLUMN IF NOT EXISTS latency_ms INTEGER;
