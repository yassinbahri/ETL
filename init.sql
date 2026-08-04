CREATE TABLE IF NOT EXISTS records (
    id                  BIGINT PRIMARY KEY,
    post_type           TEXT NOT NULL,
    category            INTEGER NOT NULL,
    paid                BOOLEAN NOT NULL,
    impressions         INTEGER NOT NULL,
    reach               INTEGER NOT NULL,
    engaged_users       INTEGER NOT NULL,
    total_interactions  INTEGER NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS errors (
    id                BIGSERIAL PRIMARY KEY,
    dedupe_key        TEXT NOT NULL,
    raw_payload       JSONB NOT NULL,
    reason            TEXT NOT NULL,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (dedupe_key, reason)
);

CREATE TABLE IF NOT EXISTS checkpoint (
    pipeline_name TEXT PRIMARY KEY,
    last_cursor   INTEGER NOT NULL DEFAULT 0,
    status        TEXT NOT NULL DEFAULT 'idle',
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
