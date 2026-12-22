-- Migration v30: multifactor_rolling_pipeline

ALTER TABLE studies
    ADD COLUMN ignore_discovery_watermark INTEGER NOT NULL DEFAULT 0
        CHECK (ignore_discovery_watermark IN (0, 1));

ALTER TABLE studies
    ADD COLUMN holdout_policy TEXT NOT NULL DEFAULT 'frozen_last_fold'
        CHECK (holdout_policy IN ('frozen_last_fold', 'rolling_continuation'));

CREATE TABLE study_factor_set_slices (
    set_id           INTEGER NOT NULL REFERENCES study_factor_sets(id) ON DELETE CASCADE,
    segment_seq      INTEGER NOT NULL,
    slice_seq        INTEGER NOT NULL,
    window_start     TEXT NOT NULL,
    window_end       TEXT NOT NULL,
    effective_date   TEXT NOT NULL,
    eval_config_hash TEXT NOT NULL,
    factor_ids_json  TEXT NOT NULL,
    replaced_count   INTEGER NOT NULL DEFAULT 0,
    jaccard_prev     REAL,
    created_at       TEXT NOT NULL,
    PRIMARY KEY (set_id, slice_seq),
    UNIQUE (set_id, effective_date)
);

CREATE INDEX idx_study_factor_set_slices_seg
    ON study_factor_set_slices(set_id, segment_seq, slice_seq);

ALTER TABLE study_factor_set_items
    ADD COLUMN active_slices INTEGER NOT NULL DEFAULT 0;

ALTER TABLE study_factor_set_items
    ADD COLUMN total_slices INTEGER NOT NULL DEFAULT 0;

ALTER TABLE factor_combine_specs
    RENAME COLUMN context_factors_json TO extra_factors_json;

CREATE TABLE factor_combine_segment_models (
    factor_id           INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    study_id            INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq         INTEGER NOT NULL,
    input_factors_json  TEXT NOT NULL,
    extra_factors_json  TEXT NOT NULL DEFAULT '[]',
    model_blob_sha256   TEXT NOT NULL,
    folds_json          TEXT NOT NULL,
    oos_predicted_cells INTEGER NOT NULL DEFAULT 0,
    created_at          TEXT NOT NULL,
    PRIMARY KEY (factor_id, study_id, segment_seq),
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);

CREATE INDEX idx_factor_combine_seg_models_blob
    ON factor_combine_segment_models(model_blob_sha256);
