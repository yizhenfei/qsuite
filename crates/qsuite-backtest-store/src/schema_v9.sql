-- 1. 全局策略库标注所属市场域
ALTER TABLE strategies ADD COLUMN market TEXT NOT NULL DEFAULT 'cn_a'
    CHECK (market IN ('cn_a', 'crypto'));
CREATE INDEX idx_strategies_market ON strategies(market, updated_at DESC);

-- 2. 回测运行主表补充市场、K 线周期、计价币种、杠杆、资金费汇总与强平计数
ALTER TABLE backtest_runs ADD COLUMN market TEXT NOT NULL DEFAULT 'cn_a'
    CHECK (market IN ('cn_a', 'crypto'));
ALTER TABLE backtest_runs ADD COLUMN bar_interval TEXT NOT NULL DEFAULT '1d'
    CHECK (bar_interval IN ('1m', '15m', '1h', '4h', '1d'));
ALTER TABLE backtest_runs ADD COLUMN quote_currency TEXT NOT NULL DEFAULT 'CNY'
    CHECK (quote_currency IN ('CNY', 'USDT'));
ALTER TABLE backtest_runs ADD COLUMN max_leverage TEXT NOT NULL DEFAULT '1';
ALTER TABLE backtest_runs ADD COLUMN total_funding_pnl TEXT NOT NULL DEFAULT '0';
ALTER TABLE backtest_runs ADD COLUMN liquidation_count INTEGER NOT NULL DEFAULT 0;

CREATE INDEX idx_backtest_runs_market ON backtest_runs(market, id DESC);

-- 3. 净值曲线表补充未实现盈亏、保证金占用与累计资金费
ALTER TABLE backtest_equity ADD COLUMN unrealized_pnl TEXT NOT NULL DEFAULT '0';
ALTER TABLE backtest_equity ADD COLUMN margin_used TEXT NOT NULL DEFAULT '0';
ALTER TABLE backtest_equity ADD COLUMN cumulative_funding TEXT NOT NULL DEFAULT '0';

-- 4. 无损重建成交明细表（Migration v9 声明 disable_foreign_keys: true），
-- 将 qty 升级为精确十进制 TEXT 并增加 liquidity_role 与 realized_pnl
CREATE TEMP TABLE saved_trades_seq AS SELECT seq FROM sqlite_sequence WHERE name='backtest_trades';
CREATE TABLE backtest_trades_new (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id         INTEGER NOT NULL REFERENCES backtest_runs(id) ON DELETE CASCADE,
    order_id       INTEGER NOT NULL,
    trade_date     TEXT NOT NULL,
    security_id    TEXT NOT NULL,
    side           TEXT NOT NULL,
    qty            TEXT NOT NULL,
    price          TEXT NOT NULL,
    amount         TEXT NOT NULL,
    commission     TEXT NOT NULL,
    stamp_duty     TEXT NOT NULL,
    transfer_fee   TEXT NOT NULL,
    slippage_cost  TEXT NOT NULL,
    liquidity_role TEXT NOT NULL DEFAULT 'taker' CHECK (liquidity_role IN ('maker', 'taker', 'liquidation')),
    realized_pnl   TEXT
);
INSERT INTO backtest_trades_new (
    id, run_id, order_id, trade_date, security_id, side, qty, price, amount,
    commission, stamp_duty, transfer_fee, slippage_cost, liquidity_role, realized_pnl
)
SELECT id, run_id, order_id, trade_date, security_id, side, CAST(qty AS TEXT), price, amount,
       commission, stamp_duty, transfer_fee, slippage_cost, 'taker', NULL
FROM backtest_trades;
DROP TABLE backtest_trades;
ALTER TABLE backtest_trades_new RENAME TO backtest_trades;
UPDATE sqlite_sequence SET seq=max(seq, coalesce((SELECT seq FROM saved_trades_seq), 0)) WHERE name='backtest_trades';
DROP TABLE saved_trades_seq;
CREATE INDEX idx_backtest_trades_run ON backtest_trades(run_id, trade_date);
