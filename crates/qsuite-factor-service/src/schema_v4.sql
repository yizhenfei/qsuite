CREATE TABLE mining_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL REFERENCES mining_runs(id),
    round_no INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('system', 'user', 'assistant')),
    content TEXT NOT NULL,
    reasoning_content TEXT,
    parse_error TEXT,
    prompt_tokens INTEGER,
    cached_tokens INTEGER,
    completion_tokens INTEGER,
    llm_ms INTEGER,
    created_at TEXT NOT NULL
);
CREATE INDEX idx_mining_messages_run ON mining_messages(run_id, seq, id);
