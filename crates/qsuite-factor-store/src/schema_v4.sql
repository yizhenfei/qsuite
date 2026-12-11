ALTER TABLE factors ADD COLUMN kind TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm'));

CREATE TABLE factor_lgbm_specs (
    factor_id               INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
    train_universe          TEXT NOT NULL,
    train_benchmark         TEXT NOT NULL,
    train_min_list_days     INTEGER NOT NULL,
    train_start_date        TEXT NOT NULL,
    train_end_date          TEXT NOT NULL,
    combine_config_json     TEXT NOT NULL,
    input_factors_json      TEXT NOT NULL,
    model_artifacts_json    TEXT NOT NULL,
    folds_json              TEXT NOT NULL,
    feature_importance_json TEXT NOT NULL,
    oos_predicted_cells     INTEGER NOT NULL
);
