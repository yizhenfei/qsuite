CREATE TABLE IF NOT EXISTS schema_upgrade_audit (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    domain     TEXT NOT NULL,
    record_id  TEXT NOT NULL,
    old_digest TEXT,
    new_digest TEXT,
    audit_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
