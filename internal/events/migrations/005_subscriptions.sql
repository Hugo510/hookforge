ALTER TABLE webhook_destinations ADD COLUMN IF NOT EXISTS event_types JSONB NOT NULL DEFAULT '[]';
CREATE INDEX IF NOT EXISTS webhook_deliveries_tenant_status_idx ON webhook_deliveries (tenant_id, status, created_at, id);
CREATE INDEX IF NOT EXISTS webhook_deliveries_tenant_created_idx ON webhook_deliveries (tenant_id, created_at, id);
