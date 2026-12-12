UPDATE llm_providers
SET name = '智谱官方',
    updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
WHERE name = '智谱 BigModel 官方';

UPDATE llm_models
SET display_name = trim(replace(replace(replace(replace(display_name, '(OpenRouter)', ''), '（OpenRouter）', ''), '(官方)', ''), '（官方）', '')),
    updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
WHERE display_name LIKE '%(OpenRouter)%'
   OR display_name LIKE '%（OpenRouter）%'
   OR display_name LIKE '%(官方)%'
   OR display_name LIKE '%（官方）%';

UPDATE llm_models
SET display_name = CASE lower(display_name)
    WHEN 'deepseek-flash' THEN 'DeepSeek Flash'
    WHEN 'deepseek-v4-pro' THEN 'DeepSeek V4 Pro'
    WHEN 'minimax-m4' THEN 'MiniMax M4'
    ELSE display_name
END,
    updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
WHERE lower(display_name) IN ('deepseek-flash', 'deepseek-v4-pro', 'minimax-m4');
