CREATE TABLE llm_providers (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    protocol TEXT NOT NULL DEFAULT 'openai_compat',
    endpoint TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
INSERT INTO llm_providers VALUES (
    'deepseek', 'DeepSeek 官方', 'openai_compat', 'https://api.deepseek.com/v1',
    strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now')
);

ALTER TABLE pricing_sources RENAME TO legacy_pricing_sources;
CREATE TABLE pricing_sources (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    url TEXT NOT NULL,
    auto_sync_enabled INTEGER NOT NULL,
    sync_interval_secs INTEGER NOT NULL,
    last_checked_at TEXT,
    last_verified_at TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    provider_id TEXT NOT NULL DEFAULT 'deepseek' REFERENCES llm_providers(id)
);
INSERT INTO pricing_sources SELECT *, 'deepseek' FROM legacy_pricing_sources;
UPDATE sqlite_sequence SET seq = max(seq, coalesce(
    (SELECT seq FROM sqlite_sequence WHERE name = 'legacy_pricing_sources'), 0
)) WHERE name = 'pricing_sources';

CREATE TABLE llm_models (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider_id TEXT NOT NULL REFERENCES llm_providers(id),
    api_model TEXT NOT NULL,
    display_name TEXT NOT NULL,
    supports_temperature INTEGER NOT NULL DEFAULT 1,
    supports_json_object INTEGER NOT NULL DEFAULT 1,
    reasoning_efforts_json TEXT NOT NULL DEFAULT '[]',
    currency TEXT NOT NULL,
    timezone_offset_minutes INTEGER NOT NULL DEFAULT 480,
    tiers_json TEXT NOT NULL,
    pricing_source_id INTEGER REFERENCES pricing_sources(id) ON DELETE SET NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(provider_id, api_model)
);
CREATE INDEX llm_models_provider ON llm_models(provider_id);
CREATE INDEX llm_models_source ON llm_models(pricing_source_id);
INSERT INTO llm_models(provider_id, api_model, display_name, currency, timezone_offset_minutes,
                       tiers_json, pricing_source_id, updated_at)
SELECT 'deepseek', model, model, currency, timezone_offset_minutes, tiers_json, source_id, updated_at
FROM model_pricing ORDER BY rowid;

ALTER TABLE jobs ADD COLUMN model_id INTEGER REFERENCES llm_models(id);
UPDATE jobs SET model_id = (
    SELECT id FROM llm_models WHERE provider_id = 'deepseek' AND api_model = jobs.pricing_model
);
DROP INDEX jobs_pricing;
CREATE INDEX jobs_model ON jobs(model_id, status);
DROP TABLE model_pricing;
DROP TABLE legacy_pricing_sources;
