-- The original eval hash includes the global snapshot. Only the visible window
-- and its CNE5 inputs participate in reuse.
CREATE TABLE factor_cne5_evals (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    factor_id               INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_config_hash        TEXT NOT NULL CHECK (length(eval_config_hash) = 64 AND eval_config_hash NOT GLOB '*[^0-9a-f]*'),
    window_hash             TEXT NOT NULL CHECK (length(window_hash) = 64 AND window_hash NOT GLOB '*[^0-9a-f]*'),
    cne5_spec_hash          TEXT NOT NULL CHECK (length(cne5_spec_hash) = 64 AND cne5_spec_hash NOT GLOB '*[^0-9a-f]*'),
    cne5_spec_version       TEXT NOT NULL CHECK (length(trim(cne5_spec_version)) > 0),
    data_latest_date        TEXT NOT NULL CHECK (date(data_latest_date, '+0 days') IS data_latest_date),
    start_date              TEXT NOT NULL CHECK (date(start_date, '+0 days') IS start_date),
    end_date                TEXT NOT NULL CHECK (date(end_date, '+0 days') IS end_date),
    universe                TEXT NOT NULL CHECK (length(trim(universe)) > 0 AND universe <> 'all-etf'),
    ret_kind                TEXT NOT NULL CHECK (ret_kind IN ('o2o', 'c2c')),
    valid_days              INTEGER NOT NULL CHECK (valid_days >= 0),
    avg_coverage            REAL NOT NULL CHECK (avg_coverage BETWEEN 0 AND 1),
    r2_total_mean           REAL,
    r2_style_mean           REAL,
    exp_size_mean           REAL, exp_size_tstat      REAL,
    exp_beta_mean           REAL, exp_beta_tstat      REAL,
    exp_momentum_mean       REAL, exp_momentum_tstat  REAL,
    exp_resvol_mean         REAL, exp_resvol_tstat    REAL,
    exp_nlsize_mean         REAL, exp_nlsize_tstat    REAL,
    exp_bp_mean             REAL, exp_bp_tstat        REAL,
    exp_liquidity_mean      REAL, exp_liquidity_tstat REAL,
    exp_ey_mean             REAL, exp_ey_tstat        REAL,
    exp_growth_mean         REAL, exp_growth_tstat    REAL,
    exp_leverage_mean       REAL, exp_leverage_tstat  REAL,
    raw_rank_ic_1d          REAL, pure_rank_ic_1d     REAL, pure_rank_ic_ann_ir_1d  REAL,
    raw_rank_ic_5d          REAL, pure_rank_ic_5d     REAL, pure_rank_ic_ann_ir_5d  REAL,
    raw_rank_ic_10d         REAL, pure_rank_ic_10d    REAL, pure_rank_ic_ann_ir_10d REAL,
    ic_retention_5d         REAL,
    fm_ann_return           REAL,
    fm_ir                   REAL,
    fm_nw_tstat             REAL,
    pure_top5_ann_excess_5d REAL,
    pure_top5_ir_5d         REAL,
    extra_json              TEXT NOT NULL CHECK (json_valid(extra_json) AND json_type(extra_json) = 'object'),
    daily_blob_sha256       TEXT NOT NULL CHECK (length(daily_blob_sha256) = 64 AND daily_blob_sha256 NOT GLOB '*[^0-9a-f]*'),
    evaluated_at            TEXT NOT NULL,
    CHECK (start_date <= end_date AND end_date <= data_latest_date),
    UNIQUE (factor_id, window_hash, cne5_spec_hash)
) STRICT;

CREATE INDEX idx_factor_cne5_factor ON factor_cne5_evals(factor_id, evaluated_at DESC);
CREATE INDEX idx_factor_cne5_pure_ir ON factor_cne5_evals(universe, cne5_spec_hash, pure_rank_ic_ann_ir_5d DESC);
CREATE INDEX idx_factor_cne5_blob ON factor_cne5_evals(daily_blob_sha256) WHERE daily_blob_sha256 IS NOT NULL;
