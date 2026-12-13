ALTER TABLE llm_providers ADD COLUMN sort_order INTEGER NOT NULL DEFAULT 0;
ALTER TABLE llm_models ADD COLUMN sort_order INTEGER NOT NULL DEFAULT 0;
ALTER TABLE llm_models ADD COLUMN default_reasoning_effort TEXT;
ALTER TABLE llm_models ADD COLUMN default_temperature REAL CHECK(default_temperature BETWEEN 0 AND 2);
ALTER TABLE llm_models ADD COLUMN default_max_tokens INTEGER CHECK(default_max_tokens > 0);
ALTER TABLE llm_models ADD COLUMN default_batch_size INTEGER CHECK(default_batch_size BETWEEN 1 AND 128);
ALTER TABLE llm_models ADD COLUMN timeout_secs INTEGER CHECK(timeout_secs > 0);
ALTER TABLE llm_models ADD COLUMN max_retries INTEGER CHECK(max_retries >= 0);

UPDATE llm_providers SET sort_order = 1
WHERE id LIKE '%openrouter%' OR id LIKE '%bedrock%';

UPDATE llm_models SET default_reasoning_effort = 'low'
WHERE EXISTS (SELECT 1 FROM json_each(reasoning_efforts_json) WHERE value = 'low');
