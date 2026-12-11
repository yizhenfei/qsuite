CREATE TABLE backtest_runs (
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

CREATE TABLE backtest_equity (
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

CREATE TABLE backtest_trades (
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

CREATE INDEX idx_backtest_trades_run ON backtest_trades(run_id, trade_date);
