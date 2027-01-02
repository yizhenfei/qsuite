use clap::ValueEnum;
use std::fmt;

macro_rules! cli_enum {
    ($name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
        #[value(rename_all = "snake_case")]
        pub enum $name {
            $(
                #[value(name = $label)]
                $variant,
            )+
        }
        impl $name {
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $label,)+
                }
            }
            #[cfg(test)]
            pub const ALL: &'static [&'static str] = &[$($label,)+];
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}

cli_enum!(MarketArg {
    CnA => "cn_a",
    Crypto => "crypto",
});

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ArenaIcHorizonArg {
    #[value(name = "1d", alias = "1")]
    D1,
    #[value(name = "5d", alias = "5")]
    D5,
}

impl ArenaIcHorizonArg {
    pub const fn as_days(self) -> u32 {
        match self {
            Self::D1 => 1,
            Self::D5 => 5,
        }
    }
}

cli_enum!(Cne5ReturnKindArg {
    O2o => "o2o",
    C2c => "c2c",
});

cli_enum!(FactorKindArg {
    Expr => "expr",
    Lgbm => "lgbm",
    Linear => "linear",
    Gru => "gru",
});

cli_enum!(FactorStatusArg {
    Draft => "draft",
    Evaluated => "evaluated",
    Accepted => "accepted",
    Rejected => "rejected",
});

cli_enum!(FactorSourceArg {
    Manual => "manual",
    Llm => "llm",
    Gru => "gru",
    Gp => "gp",
    Combine => "combine",
});

cli_enum!(FieldGroupArg {
    Ohlcv => "ohlcv",
    Benchmark => "benchmark",
    Industry => "industry",
    CapValuation => "cap_valuation",
    Fundamental => "fundamental",
    FlowMargin => "flow_margin",
    Intraday => "intraday",
    Ownership => "ownership",
    Event => "event",
    Etf => "etf",
    CryptoOrderflow => "crypto_orderflow",
    CryptoPerp => "crypto_perp",
    CryptoSentiment => "crypto_sentiment",
});

// Only study-scoped factors have CNE5 diagnostics. Keep the remaining sort
// keys in sync between the study and arena commands.
macro_rules! factor_sorts {
    ($($common:tt)*) => {
        cli_enum!(ArenaFactorSortArg { $($common)* });
        cli_enum!(FactorSortArg {
            $($common)*
            R2Total => "r2_total",
            R2Style => "r2_style",
            PureRankIcAnnIr5d => "pure_rank_ic_ann_ir_5d",
            IcRetention5d => "ic_retention_5d",
        });
    };
}

factor_sorts! {
    Id => "id",
    Ir => "ir",
    Fitness => "fitness",
    RankIcIr => "rank_ic_ir",
    AnnExcessReturn => "ann_excess_return",
    MaxDrawdown => "max_drawdown",
    TwoSidedTurnover => "two_sided_turnover",
    NetTop5Excess5d => "net_top5_excess_5d",
    NetTop5Excess10d => "net_top5_excess_10d",
    CreatedAt => "created_at",
    UpdatedAt => "updated_at",
    RankIc1d => "rank_ic_1d",
    RankIcIr1d => "rank_ic_ir_1d",
    RankIcIrAnn1d => "rank_ic_ir_ann_1d",
    RankIc5d => "rank_ic_5d",
    RankIcIr5d => "rank_ic_ir_5d",
    RankIcIrAnn5d => "rank_ic_ir_ann_5d",
    RankIc10d => "rank_ic_10d",
    RankIcIr10d => "rank_ic_ir_10d",
    RankIcIrAnn10d => "rank_ic_ir_ann_10d",
    RankIc20d => "rank_ic_20d",
    RankIcIr20d => "rank_ic_ir_20d",
    RankIcIrAnn20d => "rank_ic_ir_ann_20d",
    IcDecay5d => "ic_decay_5d",
    Top5AnnExcess => "top5_ann_excess",
    Top5Ir => "top5_ir",
    Top5OneSidedTurnover => "top5_one_sided_turnover",
    Top5AnnExcess5d => "top5_ann_excess_5d",
    Top5Ir5d => "top5_ir_5d",
    Top5OneSidedTurnover5d => "top5_one_sided_turnover_5d",
    Top5AnnExcess10d => "top5_ann_excess_10d",
    Top5Ir10d => "top5_ir_10d",
    Top5OneSidedTurnover10d => "top5_one_sided_turnover_10d",
    Top5AnnExcess20d => "top5_ann_excess_20d",
    Top5Ir20d => "top5_ir_20d",
    Top5OneSidedTurnover20d => "top5_one_sided_turnover_20d",
    Top10AnnExcess => "top10_ann_excess",
    Top10Ir => "top10_ir",
    Top10OneSidedTurnover => "top10_one_sided_turnover",
    Top10AnnExcess5d => "top10_ann_excess_5d",
    Top10Ir5d => "top10_ir_5d",
    Top10OneSidedTurnover5d => "top10_one_sided_turnover_5d",
    Top10AnnExcess10d => "top10_ann_excess_10d",
    Top10Ir10d => "top10_ir_10d",
    Top10OneSidedTurnover10d => "top10_one_sided_turnover_10d",
    Top10AnnExcess20d => "top10_ann_excess_20d",
    Top10Ir20d => "top10_ir_20d",
    Top10OneSidedTurnover20d => "top10_one_sided_turnover_20d",
    Q1SpreadShare => "q1_spread_share",
    CorrSize => "corr_size",
    CorrLiq => "corr_liq",
    CorrVol => "corr_vol",
    Coverage => "coverage",
    TieRatio => "tie_ratio",
}

cli_enum!(SortOrderArg {
    Asc => "asc",
    Desc => "desc",
});

cli_enum!(NeutralizeArg {
    None => "none",
    Market => "market",
    Sector => "sector",
    Industry => "industry",
    MarketSize => "market_size",
    SectorSize => "sector_size",
    IndustrySize => "industry_size",
});

cli_enum!(ExecPriceArg {
    Open => "open",
    Vwap => "vwap",
});

cli_enum!(PositionModeArg {
    LongShort => "long_short",
    LongOnly => "long_only",
});

cli_enum!(ExportFormatArg {
    Parquet => "parquet",
    Csv => "csv",
});

cli_enum!(ReportFormatArg {
    Table => "table",
    Markdown => "markdown",
    Json => "json",
});

cli_enum!(StudyStatusArg {
    Active => "active",
    Completed => "completed",
    Voided => "voided",
});

cli_enum!(HoldoutPolicyArg {
    FrozenLastFold => "frozen_last_fold",
    RollingContinuation => "rolling_continuation",
});

cli_enum!(ArenaStatusArg {
    Active => "active",
    Archived => "archived",
});

cli_enum!(ArenaFactorStatusArg {
    Accepted => "accepted",
    Rejected => "rejected",
});

cli_enum!(ArenaFactorOriginArg {
    Llm => "llm",
    Gp => "gp",
    Gru => "gru",
    Import => "import",
});

cli_enum!(ArenaRejectionOriginArg {
    Llm => "llm",
    Gp => "gp",
    Import => "import",
});

cli_enum!(ArenaImportOutcomeArg {
    Pending => "pending",
    FirewallBlocked => "firewall_blocked",
    SkippedExisting => "skipped_existing",
    EvalFailed => "eval_failed",
    QualityFailed => "quality_failed",
    TooCorrelated => "too_correlated",
    Accepted => "accepted",
});

cli_enum!(CombineStatusArg {
    Queued => "queued",
    Running => "running",
    Completed => "completed",
    Cancelled => "cancelled",
    Failed => "failed",
    Ended => "ended",
});

cli_enum!(TaskKindArg {
    Mining => "mining",
    Curation => "curation",
    Seed => "seed",
    Combine => "combine",
    Backtest => "backtest",
    FactorSet => "factor_set",
    Gru => "gru",
    Gp => "gp",
    FactorEval => "factor_eval",
    SegmentEval => "segment_eval",
    ArenaImport => "arena_import",
});

cli_enum!(TaskStatusArg {
    Queued => "queued",
    Running => "running",
    Pausing => "pausing",
    Paused => "paused",
    Cancelling => "cancelling",
    Cancelled => "cancelled",
    Completed => "completed",
    Failed => "failed",
});

cli_enum!(BacktestSortArg {
    Cagr => "cagr",
    Sharpe => "sharpe",
    Sortino => "sortino",
    Volatility => "volatility",
    MaxDrawdown => "max_drawdown",
    Calmar => "calmar",
    Turnover => "turnover",
    CostRatio => "cost_ratio",
    Utilization => "utilization",
    CapacityWan => "capacity_wan",
    TradeWinRate => "trade_win_rate",
    TradesPerYear => "trades_per_year",
});

cli_enum!(BacktestExperimentSortArg {
    Created => "created",
    Sharpe => "sharpe",
    Calmar => "calmar",
    Cagr => "cagr",
    Maxdd => "maxdd",
});

cli_enum!(TradeSideArg {
    Buy => "buy",
    Sell => "sell",
});

cli_enum!(ManualFactorSourceArg {
    Manual => "manual",
    Llm => "llm",
});

cli_enum!(GpSeedModeArg {
    Random => "random",
    Hybrid => "hybrid",
    SeedOnly => "seed_only",
});

cli_enum!(LlmProposalStatusArg {
    Pending => "pending",
    Approved => "approved",
    Rejected => "rejected",
    Cancelled => "cancelled",
});

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_enum_all_matches_variants<T: ValueEnum + fmt::Display>(expected: &[&str]) {
        let actual: Vec<String> = T::value_variants()
            .iter()
            .map(|v| {
                let name = v.to_possible_value().unwrap().get_name().to_owned();
                assert_eq!(format!("{v}"), name);
                name
            })
            .collect();
        let expected: Vec<String> = expected.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn all_cli_enums_match_value_variants() {
        assert_enum_all_matches_variants::<MarketArg>(MarketArg::ALL);
        assert_enum_all_matches_variants::<Cne5ReturnKindArg>(Cne5ReturnKindArg::ALL);
        assert_enum_all_matches_variants::<FactorKindArg>(FactorKindArg::ALL);
        assert_enum_all_matches_variants::<FactorStatusArg>(FactorStatusArg::ALL);
        assert_enum_all_matches_variants::<FactorSourceArg>(FactorSourceArg::ALL);
        assert!(FactorSourceArg::ALL.contains(&"gp"));
        assert!(FactorSourceArg::ALL.contains(&"combine"));
        assert_enum_all_matches_variants::<FieldGroupArg>(FieldGroupArg::ALL);
        assert_eq!(FieldGroupArg::ALL.len(), 13);
        assert_enum_all_matches_variants::<FactorSortArg>(FactorSortArg::ALL);
        assert_enum_all_matches_variants::<ArenaFactorSortArg>(ArenaFactorSortArg::ALL);
        assert_enum_all_matches_variants::<SortOrderArg>(SortOrderArg::ALL);
        assert_enum_all_matches_variants::<NeutralizeArg>(NeutralizeArg::ALL);
        assert_enum_all_matches_variants::<ExecPriceArg>(ExecPriceArg::ALL);
        assert_enum_all_matches_variants::<PositionModeArg>(PositionModeArg::ALL);
        assert_enum_all_matches_variants::<ExportFormatArg>(ExportFormatArg::ALL);
        assert_enum_all_matches_variants::<ReportFormatArg>(ReportFormatArg::ALL);
        assert_enum_all_matches_variants::<StudyStatusArg>(StudyStatusArg::ALL);
        assert_enum_all_matches_variants::<HoldoutPolicyArg>(HoldoutPolicyArg::ALL);
        assert_enum_all_matches_variants::<ArenaStatusArg>(ArenaStatusArg::ALL);
        assert_enum_all_matches_variants::<ArenaFactorStatusArg>(ArenaFactorStatusArg::ALL);
        assert_enum_all_matches_variants::<ArenaFactorOriginArg>(ArenaFactorOriginArg::ALL);
        assert_enum_all_matches_variants::<ArenaRejectionOriginArg>(ArenaRejectionOriginArg::ALL);
        assert_enum_all_matches_variants::<ArenaImportOutcomeArg>(ArenaImportOutcomeArg::ALL);
        assert_enum_all_matches_variants::<CombineStatusArg>(CombineStatusArg::ALL);
        assert_enum_all_matches_variants::<TaskKindArg>(TaskKindArg::ALL);
        assert_enum_all_matches_variants::<TaskStatusArg>(TaskStatusArg::ALL);
        assert_enum_all_matches_variants::<BacktestSortArg>(BacktestSortArg::ALL);
        assert_enum_all_matches_variants::<BacktestExperimentSortArg>(
            BacktestExperimentSortArg::ALL,
        );
        assert_enum_all_matches_variants::<TradeSideArg>(TradeSideArg::ALL);
        assert_enum_all_matches_variants::<ManualFactorSourceArg>(ManualFactorSourceArg::ALL);
        assert_enum_all_matches_variants::<GpSeedModeArg>(GpSeedModeArg::ALL);
        assert_enum_all_matches_variants::<LlmProposalStatusArg>(LlmProposalStatusArg::ALL);
        assert!(FactorSortArg::ALL.contains(&"net_top5_excess_5d"));
        assert!(FactorSortArg::ALL.contains(&"net_top5_excess_10d"));
        assert!(FactorSortArg::ALL.contains(&"rank_ic_10d"));
        assert!(FactorSortArg::ALL.contains(&"top5_ir_10d"));
        assert!(FactorSortArg::ALL.contains(&"rank_ic_20d"));
        assert!(FactorSortArg::ALL.contains(&"top5_ir_20d"));
    }
}
