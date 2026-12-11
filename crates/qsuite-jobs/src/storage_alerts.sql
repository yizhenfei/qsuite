ALTER TABLE maintenance_events ADD COLUMN is_storage_alert INTEGER NOT NULL DEFAULT 0
    CHECK(is_storage_alert IN (0, 1));
ALTER TABLE maintenance_events ADD COLUMN updated_at TEXT;
UPDATE maintenance_events SET updated_at = coalesce(resolved_at, created_at);
CREATE UNIQUE INDEX maintenance_storage_alert_pending ON maintenance_events(event_type)
    WHERE is_storage_alert = 1 AND status = 'pending';
