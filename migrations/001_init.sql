-- Milestone 1 schema: users + per-service caches with vector embeddings.
-- Runs automatically on first `docker compose up` (mounted into initdb.d),
-- or manually:  psql "$DATABASE_URL" -f migrations/001_init.sql

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pgcrypto;   -- gen_random_uuid()

-- ---------------------------------------------------------------------------
-- Users (OAuth tokens stored ENCRYPTED at rest, never plaintext)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email              VARCHAR(255) UNIQUE NOT NULL,
    access_token_enc   TEXT,
    refresh_token_enc  TEXT,
    token_expiry       TIMESTAMPTZ,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Conversations (for /query + last-5 context in Milestone 2)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS conversations (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID REFERENCES users(id) ON DELETE CASCADE,
    query       TEXT,
    intent      JSONB,
    response    TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Gmail cache
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gmail_cache (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id       UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    email_id      VARCHAR(255) NOT NULL,
    thread_id     VARCHAR(255),
    subject       TEXT,
    sender        TEXT,
    body_preview  TEXT,
    content       TEXT,               -- full-ish text used to build the embedding
    embedding     vector(1536),
    received_at   TIMESTAMPTZ,
    UNIQUE (user_id, email_id)
);

-- ---------------------------------------------------------------------------
-- Google Calendar cache
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gcal_cache (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id       UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    event_id      VARCHAR(255) NOT NULL,
    title         TEXT,
    description   TEXT,
    location      TEXT,
    attendees     TEXT[],             -- array so we can filter "where john is invited"
    content       TEXT,
    embedding     vector(1536),
    start_time    TIMESTAMPTZ,
    end_time      TIMESTAMPTZ,
    UNIQUE (user_id, event_id)
);

-- ---------------------------------------------------------------------------
-- Google Drive cache
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gdrive_cache (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id        UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    file_id        VARCHAR(255) NOT NULL,
    name           TEXT,
    mime_type      TEXT,
    content        TEXT,
    embedding      vector(1536),
    modified_at    TIMESTAMPTZ,
    web_view_link  TEXT,
    UNIQUE (user_id, file_id)
);

-- ---------------------------------------------------------------------------
-- Sync bookkeeping (feeds GET /sync/status)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sync_status (
    user_id         UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    service         VARCHAR(16) NOT NULL,   -- gmail | gcal | gdrive
    last_synced_at  TIMESTAMPTZ,
    item_count      INTEGER DEFAULT 0,
    PRIMARY KEY (user_id, service)
);

-- ---------------------------------------------------------------------------
-- Indexes
--   * ivfflat for approximate cosine search (matches the given schema).
--     HNSW is generally better recall/latency — noted as an upgrade in DESIGN.md.
--   * btree/gin for the metadata-first filters (date, sender, attendee, type).
-- ---------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS gmail_embedding_idx
    ON gmail_cache USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);
CREATE INDEX IF NOT EXISTS gcal_embedding_idx
    ON gcal_cache USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);
CREATE INDEX IF NOT EXISTS gdrive_embedding_idx
    ON gdrive_cache USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);

CREATE INDEX IF NOT EXISTS gmail_received_idx  ON gmail_cache (user_id, received_at DESC);
CREATE INDEX IF NOT EXISTS gmail_sender_idx    ON gmail_cache (user_id, sender);
CREATE INDEX IF NOT EXISTS gcal_start_idx      ON gcal_cache  (user_id, start_time);
CREATE INDEX IF NOT EXISTS gcal_attendees_idx  ON gcal_cache  USING gin (attendees);
CREATE INDEX IF NOT EXISTS gdrive_modified_idx ON gdrive_cache (user_id, modified_at DESC);
CREATE INDEX IF NOT EXISTS gdrive_mime_idx     ON gdrive_cache (user_id, mime_type);
