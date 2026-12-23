CREATE TABLE study_segment_evals_v10_bak AS
SELECT study_id, factor_id, segment_seq, eval_id FROM study_segment_evals;
DROP TABLE study_segment_evals;

CREATE TABLE study_factors_v10 (
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id),
    status      TEXT NOT NULL CHECK (status IN ('draft', 'evaluated', 'accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('mined', 'manual', 'combined', 'seeded')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (study_id, factor_id)
);

INSERT INTO study_factors_v10 SELECT * FROM study_factors;
DROP TABLE study_factors;
ALTER TABLE study_factors_v10 RENAME TO study_factors;

CREATE INDEX idx_study_factors_status ON study_factors(study_id, status);
CREATE INDEX idx_study_factors_factor ON study_factors(factor_id);

CREATE TABLE study_segment_evals (
    study_id    INTEGER NOT NULL,
    factor_id   INTEGER NOT NULL,
    segment_seq INTEGER NOT NULL,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    PRIMARY KEY (study_id, factor_id, segment_seq),
    FOREIGN KEY (study_id, factor_id) REFERENCES study_factors(study_id, factor_id) ON DELETE CASCADE,
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);

INSERT INTO study_segment_evals SELECT study_id, factor_id, segment_seq, eval_id FROM study_segment_evals_v10_bak;
DROP TABLE study_segment_evals_v10_bak;

CREATE TABLE factor_curations (
    factor_id INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
    curation_version INTEGER NOT NULL,
    verdict TEXT NOT NULL CHECK (verdict IN (
        'keep', 'dup_algebraic', 'dup_rank_wrapper', 'dup_near_identical', 'dup_dense_param',
        'low_coverage', 'degenerate_ties', 'untradable_flicker', 'mixed_invalid', 'empirical_deadwood'
    )),
    manual_override TEXT CHECK (manual_override IN ('force_keep', 'force_skip')),
    canonical_hash TEXT NOT NULL,
    rank_equiv_hash TEXT NOT NULL,
    skeleton_hash TEXT NOT NULL,
    canonical_factor_id INTEGER REFERENCES factors(id),
    canonical_corr REAL,
    asset_scope TEXT NOT NULL CHECK (asset_scope IN ('universal','stock_only','etf_only','mixed_invalid')),
    field_groups TEXT NOT NULL DEFAULT '',
    has_outer_ind_neut INTEGER NOT NULL DEFAULT 0 CHECK (has_outer_ind_neut IN (0,1)),
    has_standard_windows INTEGER NOT NULL DEFAULT 1 CHECK (has_standard_windows IN (0,1)),
    ast_nodes INTEGER NOT NULL,
    ast_depth INTEGER NOT NULL,
    warmup_days INTEGER NOT NULL,
    fp_config_hash TEXT,
    evidence_start_date TEXT,
    evidence_end_date TEXT,
    coverage_ratio REAL,
    max_tie_ratio REAL,
    rank_autocorr_1d REAL,
    anchor_max_abs_ic REAL,
    curated_at TEXT NOT NULL,
    CHECK (
        (verdict = 'keep' AND canonical_factor_id = factor_id)
        OR (verdict LIKE 'dup_%' AND canonical_factor_id IS NOT NULL AND canonical_factor_id != factor_id)
        OR (verdict != 'keep' AND verdict NOT LIKE 'dup_%' AND canonical_factor_id IS NULL)
    )
);

CREATE INDEX idx_factor_curations_seed ON factor_curations(verdict, asset_scope);
CREATE INDEX idx_factor_curations_canon_h ON factor_curations(canonical_hash);
CREATE INDEX idx_factor_curations_rank_hash ON factor_curations(rank_equiv_hash);
CREATE INDEX idx_factor_curations_skeleton ON factor_curations(skeleton_hash);
CREATE INDEX idx_factor_curations_canonical ON factor_curations(canonical_factor_id) WHERE canonical_factor_id IS NOT NULL;

CREATE TABLE factor_curation_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mode TEXT NOT NULL CHECK (mode IN ('incremental','full_rebuild')),
    status TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('running','completed','failed')),
    curation_version INTEGER NOT NULL,
    stock_anchor_range TEXT NOT NULL,
    etf_anchor_range TEXT,
    stock_fp_hash TEXT NOT NULL,
    etf_fp_hash TEXT,
    scanned_from_id INTEGER NOT NULL,
    scanned_to_id INTEGER NOT NULL,
    scanned_count INTEGER NOT NULL,
    kept_count INTEGER NOT NULL,
    dup_count INTEGER NOT NULL,
    low_quality_count INTEGER NOT NULL,
    elapsed_ms INTEGER NOT NULL,
    detail_json TEXT NOT NULL,
    error_message TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT
);
