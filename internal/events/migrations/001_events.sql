CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT 'local',
    type TEXT NOT NULL,
    data JSONB NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE events
    ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'local';

CREATE INDEX IF NOT EXISTS events_created_at_idx
    ON events (created_at DESC);

CREATE INDEX IF NOT EXISTS events_tenant_created_at_idx
    ON events (tenant_id, created_at DESC);
