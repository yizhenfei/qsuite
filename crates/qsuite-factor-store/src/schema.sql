-- 1. 因子定义与状态主表
CREATE TABLE factors (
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

-- 2. 因子父子演化关系表（有向无环图 DAG）
CREATE TABLE factor_parents (
    child_id    INTEGER NOT NULL REFERENCES factors(id),
    parent_id   INTEGER NOT NULL REFERENCES factors(id),
    PRIMARY KEY (child_id, parent_id),
    CHECK (parent_id < child_id)
);

CREATE INDEX idx_factor_parents_parent ON factor_parents(parent_id);

-- 3. 因子历次评测成绩表（1 个因子对应多条不同条件下的评测记录）
CREATE TABLE factor_evals (
    id                       INTEGER PRIMARY KEY AUTOINCREMENT,
    factor_id                INTEGER NOT NULL REFERENCES factors(id),
    eval_config_hash         TEXT NOT NULL,
    -- 评测条件与数据快照水位线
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
    -- IC 与 Rank IC 统计指标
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
    -- 多头超额模拟核心指标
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
    -- 持仓覆盖、换手与受限指标
    avg_long_count           REAL NOT NULL,
    avg_pool_count           REAL NOT NULL,
    one_sided_turnover       REAL,
    two_sided_turnover       REAL,
    margin_bps               REAL,
    limit_up_blocked_count   INTEGER NOT NULL,
    limit_up_blocked_ratio   REAL NOT NULL,
    limit_down_blocked_count INTEGER NOT NULL,
    suspended_blocked_count  INTEGER NOT NULL,
    -- 五分组单调性指标（传 --no-quantiles 时为空）
    monotonicity_corr        REAL,
    top_bottom_spread_ann    REAL,
    -- 分年度明细与五组详情 JSON
    detail_json              TEXT NOT NULL,
    evaluated_at             TEXT NOT NULL,
    UNIQUE (factor_id, eval_config_hash)
);

CREATE INDEX idx_factor_evals_factor ON factor_evals(factor_id);
CREATE INDEX idx_factor_evals_universe_ir ON factor_evals(universe, ir DESC);
CREATE INDEX idx_factor_evals_universe_fitness ON factor_evals(universe, fitness DESC);
