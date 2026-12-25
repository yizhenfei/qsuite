-- Migration v34: factor_gru_segment_models

CREATE TABLE factor_gru_segment_models (
    factor_id           INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    study_id            INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq         INTEGER NOT NULL,
    extra_factors_json  TEXT NOT NULL DEFAULT '[]',
    model_blob_sha256   TEXT NOT NULL,
    folds_json          TEXT NOT NULL,
    oos_predicted_cells INTEGER NOT NULL DEFAULT 0,
    created_at          TEXT NOT NULL,
    PRIMARY KEY (factor_id, study_id, segment_seq),
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);

CREATE INDEX idx_factor_gru_seg_models_blob
    ON factor_gru_segment_models(model_blob_sha256);
