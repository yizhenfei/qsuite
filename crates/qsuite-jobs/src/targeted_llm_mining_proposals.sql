CREATE TABLE IF NOT EXISTS llm_mining_proposals (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    mining_arena_id             INTEGER NOT NULL REFERENCES mining_arenas(id),
    status                      TEXT NOT NULL DEFAULT 'pending'
                                    CHECK (status IN ('pending', 'approved', 'rejected', 'cancelled')),
    submitted_by                TEXT,
    submitted_by_subject        TEXT NOT NULL,
    title                       TEXT,
    topic                       TEXT NOT NULL,
    preferred_field_groups_json TEXT,
    guidance_notes              TEXT,
    max_two_sided_turnover      REAL CHECK (max_two_sided_turnover IS NULL OR (max_two_sided_turnover > 0.0 AND max_two_sided_turnover <= 2.0)),
    max_ast_nodes               INTEGER CHECK (max_ast_nodes IS NULL OR max_ast_nodes >= 4),
    max_ast_depth               INTEGER CHECK (max_ast_depth IS NULL OR max_ast_depth >= 2),
    max_candidates              INTEGER NOT NULL CHECK (max_candidates >= 1 AND max_candidates <= 1000),
    max_rounds                  INTEGER CHECK (max_rounds IS NULL OR max_rounds >= 1),
    max_total_cost              TEXT,
    max_total_output_tokens     INTEGER CHECK (max_total_output_tokens IS NULL OR max_total_output_tokens >= 1),
    requested_model_id          INTEGER REFERENCES llm_models(id) ON DELETE SET NULL,
    approved_model_id           INTEGER REFERENCES llm_models(id) ON DELETE SET NULL,
    job_id                      INTEGER REFERENCES jobs(task_id) ON DELETE SET NULL,
    task_id                     TEXT,
    reviewer_subject            TEXT,
    review_note                 TEXT,
    reviewed_at                 TEXT,
    created_at                  TEXT NOT NULL,
    updated_at                  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_llm_mining_proposals_status_created
    ON llm_mining_proposals(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_llm_mining_proposals_submitter
    ON llm_mining_proposals(submitted_by, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_llm_mining_proposals_arena
    ON llm_mining_proposals(mining_arena_id, created_at DESC);
