CREATE TABLE IF NOT EXISTS backtest_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT UNIQUE,
    strategy_name TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    strategy_description TEXT NOT NULL,
    plugin_sha256 TEXT NOT NULL,
    start_date TEXT NOT NULL,
    end_date TEXT NOT NULL,
    data_latest_date TEXT NOT NULL,
    benchmark TEXT,
    initial_cash TEXT NOT NULL,
    final_equity TEXT NOT NULL,
    config_json TEXT NOT NULL,
    params_json TEXT NOT NULL,
    metrics_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS backtest_equity (
    run_id INTEGER NOT NULL REFERENCES backtest_runs(id) ON DELETE CASCADE,
    trade_date TEXT NOT NULL,
    cash TEXT NOT NULL,
    market_value TEXT NOT NULL,
    total_equity TEXT NOT NULL,
    daily_return REAL,
    benchmark_close TEXT,
    benchmark_nav REAL,
    drawdown REAL NOT NULL,
    position_count INTEGER NOT NULL,
    turnover_amount TEXT NOT NULL,
    PRIMARY KEY (run_id, trade_date)
);

CREATE TABLE IF NOT EXISTS backtest_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL REFERENCES backtest_runs(id) ON DELETE CASCADE,
    order_id INTEGER NOT NULL,
    trade_date TEXT NOT NULL,
    security_id TEXT NOT NULL,
    side TEXT NOT NULL,
    qty INTEGER NOT NULL,
    price TEXT NOT NULL,
    amount TEXT NOT NULL,
    commission TEXT NOT NULL,
    stamp_duty TEXT NOT NULL,
    transfer_fee TEXT NOT NULL,
    slippage_cost TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_backtest_trades_run ON backtest_trades(run_id, trade_date);

CREATE TABLE IF NOT EXISTS factors (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT UNIQUE,
    description TEXT,
    expr_toml   TEXT NOT NULL,
    expr_hash   TEXT NOT NULL UNIQUE,
    status      TEXT NOT NULL CHECK (status IN ('draft', 'evaluated', 'accepted', 'rejected')),
    status_note TEXT,
    source      TEXT NOT NULL CHECK (source IN ('manual', 'llm')),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS factor_parents (
    child_id    INTEGER NOT NULL REFERENCES factors(id),
    parent_id   INTEGER NOT NULL REFERENCES factors(id),
    PRIMARY KEY (child_id, parent_id),
    CHECK (parent_id < child_id)
);

CREATE INDEX IF NOT EXISTS idx_factor_parents_parent ON factor_parents(parent_id);

CREATE TABLE IF NOT EXISTS factor_evals (
    id                       INTEGER PRIMARY KEY AUTOINCREMENT,
    factor_id                INTEGER NOT NULL REFERENCES factors(id),
    eval_config_hash         TEXT NOT NULL,
    data_latest_date         TEXT NOT NULL,
    start_date               TEXT NOT NULL,
    end_date                 TEXT NOT NULL,
    trading_days             INTEGER NOT NULL,
    universe                 TEXT NOT NULL,
    benchmark                TEXT NOT NULL DEFAULT '000300.SH',
    min_list_days            INTEGER NOT NULL,
    neutralize               TEXT NOT NULL,
    exec_price               TEXT NOT NULL,
    truncation               REAL NOT NULL,
    decay                    INTEGER NOT NULL,
    booksize                 REAL NOT NULL,
    ic_horizon               INTEGER NOT NULL,
    param_overrides_json     TEXT NOT NULL,
    ic_periods               INTEGER NOT NULL,
    ic_mean                  REAL,
    ic_std                   REAL,
    ic_ir                    REAL,
    ic_ann_ir                REAL,
    ic_t_stat                REAL,
    ic_win_rate              REAL,
    rank_ic_mean             REAL,
    rank_ic_std              REAL,
    rank_ic_ir               REAL,
    rank_ic_ann_ir           REAL,
    rank_ic_t_stat           REAL,
    rank_ic_win_rate         REAL,
    excess_pnl               REAL NOT NULL,
    total_excess_return      REAL NOT NULL,
    ann_excess_return        REAL NOT NULL,
    ann_raw_return           REAL NOT NULL,
    ann_excess_vol           REAL,
    ir                       REAL,
    max_drawdown             REAL NOT NULL,
    max_dd_days              INTEGER NOT NULL,
    calmar                   REAL,
    win_days_ratio           REAL NOT NULL,
    fitness                  REAL,
    avg_long_count           REAL NOT NULL,
    avg_pool_count           REAL NOT NULL,
    one_sided_turnover       REAL,
    two_sided_turnover       REAL,
    margin_bps               REAL,
    limit_up_blocked_count   INTEGER NOT NULL,
    limit_up_blocked_ratio   REAL NOT NULL,
    limit_down_blocked_count INTEGER NOT NULL,
    suspended_blocked_count  INTEGER NOT NULL,
    monotonicity_corr        REAL,
    top_bottom_spread_ann    REAL,
    detail_json              TEXT NOT NULL,
    evaluated_at             TEXT NOT NULL,
    UNIQUE (factor_id, eval_config_hash)
);

CREATE INDEX IF NOT EXISTS idx_factor_evals_factor ON factor_evals(factor_id);
CREATE INDEX IF NOT EXISTS idx_factor_evals_universe_ir ON factor_evals(universe, ir DESC);
CREATE INDEX IF NOT EXISTS idx_factor_evals_universe_fitness ON factor_evals(universe, fitness DESC);
