use qsuite_backtest_store::{StrategyFactorSlot, StrategyParamSpec};
#[derive(Debug, Clone, serde::Serialize)]
pub struct StrategyTemplate {
    pub key: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub is_default: bool,
    pub source_code: &'static str,
    pub factor_slots: Vec<StrategyFactorSlot>,
    pub param_specs: Vec<StrategyParamSpec>,
}
pub fn builtin_strategy_templates() -> Vec<StrategyTemplate> {
    let slot = |slot: &str, description: &str| StrategyFactorSlot {
        slot: slot.into(),
        description: description.into(),
        required: true,
    };
    let param = |key: &str, value: &str, description: &str| StrategyParamSpec {
        key: key.into(),
        default_value: value.into(),
        description: description.into(),
    };
    vec![
        StrategyTemplate {
            key: "factor_topk_rebalance",
            name: "因子选股定期调仓",
            description: "读取 signal 因子槽位全截面打分，剔除停牌、ST 与一字涨停不可买标的，按周期等权调仓并内置换手缓冲带。",
            is_default: true,
            source_code: include_str!("templates/factor_topk_rebalance.rs"),
            factor_slots: vec![slot(
                "signal",
                "主选股打分信号（公式因子或 LightGBM 组合模型）",
            )],
            param_specs: vec![
                param("top_k", "20", "目标持仓标的数"),
                param(
                    "hold_buffer_k",
                    "30",
                    "存量持仓保留排名缓冲上限（不低于 top_k）",
                ),
                param("rebalance_days", "5", "调仓间隔交易日数"),
                param(
                    "max_total_weight_bps",
                    "9500",
                    "总目标仓位上限（万分比，9500 表示 95%）",
                ),
            ],
        },
        StrategyTemplate {
            key: "dual_factor_filter",
            name: "双槽位过滤选股调仓",
            description: "先按 filter 辅助槽位剔除截面后半区标的，再在通过筛选的池中按 alpha 主槽位排序等权配置。",
            is_default: false,
            source_code: include_str!("templates/dual_factor_filter.rs"),
            factor_slots: vec![
                slot("alpha", "主选股排序信号"),
                slot("filter", "截面准入过滤信号（保留高于分位阈值的标的）"),
            ],
            param_specs: vec![
                param("top_k", "15", "目标持仓标的数"),
                param("keep_top_pct", "50", "filter 槽位保留前百分比（1..=100）"),
                param("rebalance_days", "10", "调仓间隔交易日数"),
                param("max_total_weight_bps", "9500", "总目标仓位上限（万分比）"),
            ],
        },
        StrategyTemplate {
            key: "blank_skeleton",
            name: "空白策略最小骨架",
            description: "不预设因子槽位的最小策略骨架，适合编写纯量价 K 线规则或 ETF 轮动策略。",
            is_default: false,
            source_code: include_str!("templates/blank_skeleton.rs"),
            factor_slots: vec![],
            param_specs: vec![param("rebalance_days", "20", "调仓间隔交易日数")],
        },
    ]
}
