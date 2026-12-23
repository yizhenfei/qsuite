use qsuite_core::MarketDomain;
use std::fmt;

/// Bitmask of market domains supporting a built-in field or operator.
/// Single source of truth for bidirectional static type checking, `/api/capabilities`, and LLM prompts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MarketMask(u8);

impl MarketMask {
    pub const CN_A: Self = Self(1 << 0);
    pub const CRYPTO: Self = Self(1 << 1);
    pub const ALL: Self = Self(Self::CN_A.0 | Self::CRYPTO.0);

    pub const fn supports(self, market: MarketDomain) -> bool {
        match market {
            MarketDomain::CnA => self.0 & Self::CN_A.0 != 0,
            MarketDomain::Crypto => self.0 & Self::CRYPTO.0 != 0,
        }
    }

    pub fn market_names(self) -> Vec<&'static str> {
        let mut out = Vec::with_capacity(2);
        if self.0 & Self::CN_A.0 != 0 {
            out.push(MarketDomain::CnA.as_str());
        }
        if self.0 & Self::CRYPTO.0 != 0 {
            out.push(MarketDomain::Crypto.as_str());
        }
        out
    }
}

/// Canonical IEEE-754 finite `f64` bit pattern with `-0.0` normalized to `+0.0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FloatBits(u64);

impl FloatBits {
    pub fn from_f64(value: f64) -> Option<Self> {
        if !value.is_finite() {
            return None;
        }
        let bits = if value.to_bits() == (-0.0_f64).to_bits() {
            0.0_f64.to_bits()
        } else {
            value.to_bits()
        };
        Some(Self(bits))
    }

    pub const fn to_bits(self) -> u64 {
        self.0
    }

    pub const fn as_f64(self) -> f64 {
        f64::from_bits(self.0)
    }

    pub const fn is_zero(self) -> bool {
        self.0 == 0.0_f64.to_bits()
    }

    pub fn negated(self) -> Self {
        if self.is_zero() {
            self
        } else {
            Self(self.0 ^ (1_u64 << 63))
        }
    }
}

impl fmt::Display for FloatBits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_f64())
    }
}

/// Typed scalar parameter value from `[params]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ParamValue {
    Int(i64),
    Float(FloatBits),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Dataset {
    DailyBasic,
    MarginTrading,
    MoneyFlow,
    FinancialReport,
    Forecast,
    Express,
    ShareFloat,
    HolderTrade,
    Repurchase,
    PledgeStat,
    HolderNumber,
    FundShare,
    IntradayAgg,
    SecurityOwnership,
}

macro_rules! define_builtins {
    ($(($variant:ident, $name:literal $(, $dataset:ident)?)),+ $(,)?) => {
        /// Built-in market and index fields exposed to factor expressions.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub enum BuiltinField { $($variant),+ }

        impl BuiltinField {
            pub const ALL: &[Self] = &[$(Self::$variant),+];

            pub fn from_ident(name: &str) -> Option<Self> {
                match name { $($name => Some(Self::$variant),)+ _ => None }
            }

            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $name),+ }
            }

            pub const fn code(self) -> u8 {
                self as u8
            }

            pub const fn dataset(self) -> Option<Dataset> {
                match self {
                    $(Self::$variant => define_builtins!(@dataset $($dataset)?),)+
                }
            }
        }
    };
    (@dataset) => { None };
    (@dataset $dataset:ident) => { Some(Dataset::$dataset) };
}

define_builtins!(
    (AdjOpen, "open"),
    (AdjHigh, "high"),
    (AdjLow, "low"),
    (AdjClose, "close"),
    (AdjVwap, "vwap"),
    (AdjVolume, "volume"),
    (Amount, "amount"),
    (RawClose, "raw_close"),
    (PreClose, "pre_close"),
    (LimitUp, "limit_up"),
    (LimitDown, "limit_down"),
    (HasPriceLimit, "has_price_limit"),
    (IsSt, "is_st"),
    (ListDays, "list_days"),
    (BenchClose, "bench_close"),
    (BenchAmount, "bench_amount"),
    (Cap, "cap"),
    (CircCap, "circ_cap"),
    (BenchOpen, "bench_open"),
    (TurnoverRate, "turnover_rate", DailyBasic),
    (TurnoverRateF, "turnover_rate_f", DailyBasic),
    (Pe, "pe", DailyBasic),
    (PeTtm, "pe_ttm", DailyBasic),
    (Pb, "pb", DailyBasic),
    (Ps, "ps", DailyBasic),
    (PsTtm, "ps_ttm", DailyBasic),
    (DvRatio, "dv_ratio", DailyBasic),
    (DvTtm, "dv_ttm", DailyBasic),
    (FreeCap, "free_cap", DailyBasic),
    (MarginBalance, "margin_balance", MarginTrading),
    (MarginBuy, "margin_buy", MarginTrading),
    (MarginRepay, "margin_repay", MarginTrading),
    (ShortBalance, "short_balance", MarginTrading),
    (ShortVolume, "short_volume", MarginTrading),
    (ShortSellVolume, "short_sell_volume", MarginTrading),
    (ShortRepayVolume, "short_repay_volume", MarginTrading),
    (MfBuyElgAmount, "mf_buy_elg_amount", MoneyFlow),
    (MfSellElgAmount, "mf_sell_elg_amount", MoneyFlow),
    (MfBuyLgAmount, "mf_buy_lg_amount", MoneyFlow),
    (MfSellLgAmount, "mf_sell_lg_amount", MoneyFlow),
    (MfNetAmount, "mf_net_amount", MoneyFlow),
    (MfMainNetAmount, "mf_main_net_amount", MoneyFlow),
    (MfNetVol, "mf_net_vol", MoneyFlow),
    (MfMainNetVol, "mf_main_net_vol", MoneyFlow),
    (FinTotalAssets, "fin_total_assets", FinancialReport),
    (FinTotalLiab, "fin_total_liab", FinancialReport),
    (FinEquity, "fin_equity", FinancialReport),
    (FinCurAssets, "fin_cur_assets", FinancialReport),
    (FinCurLiab, "fin_cur_liab", FinancialReport),
    (FinMoneyCap, "fin_money_cap", FinancialReport),
    (FinRevenueTtm, "fin_revenue_ttm", FinancialReport),
    (FinNetProfitTtm, "fin_net_profit_ttm", FinancialReport),
    (FinProfitDedtTtm, "fin_profit_dedt_ttm", FinancialReport),
    (FinOcfTtm, "fin_ocf_ttm", FinancialReport),
    (FinRdExpTtm, "fin_rd_exp_ttm", FinancialReport),
    (FinCapexTtm, "fin_capex_ttm", FinancialReport),
    (FinRevenueSq, "fin_revenue_sq", FinancialReport),
    (FinNetProfitSq, "fin_net_profit_sq", FinancialReport),
    (FinOcfSq, "fin_ocf_sq", FinancialReport),
    (FinRevenueYoy, "fin_revenue_yoy", FinancialReport),
    (FinNetProfitYoy, "fin_net_profit_yoy", FinancialReport),
    (FinRoe, "fin_roe", FinancialReport),
    (FinRoeDt, "fin_roe_dt", FinancialReport),
    (FinRoa, "fin_roa", FinancialReport),
    (FinGrossMargin, "fin_gross_margin", FinancialReport),
    (EvtForecastPchg, "evt_forecast_pchg", Forecast),
    (EvtForecastNetProfit, "evt_forecast_net_profit", Forecast),
    (EvtForecastIsLoss, "evt_forecast_is_loss", Forecast),
    (EvtExpressRevenue, "evt_express_revenue", Express),
    (EvtExpressNetProfit, "evt_express_net_profit", Express),
    (EvtExpressRoe, "evt_express_roe", Express),
    (EvtFloatRatio30d, "evt_float_ratio_30d", ShareFloat),
    (EvtFloatRatio90d, "evt_float_ratio_90d", ShareFloat),
    (
        EvtHolderNetRatio60d,
        "evt_holder_net_ratio_60d",
        HolderTrade
    ),
    (
        EvtRepurchaseAmount90d,
        "evt_repurchase_amount_90d",
        Repurchase
    ),
    (EvtPledgeRatio, "evt_pledge_ratio", PledgeStat),
    (EvtHolderNum, "evt_holder_num", HolderNumber),
    (EvtHolderNumChg, "evt_holder_num_chg", HolderNumber),
    (EtfShare, "etf_share", FundShare),
    // Append crypto fields after EtfShare to preserve every existing A-share BuiltinField code & expr_hash.
    // Note: use `ts_ret(close, 1)` instead of a `returns` builtin to avoid colliding with 16 existing WQ101/Alpha191 step names.
    (TakerBuyVol, "taker_buy_vol"),
    (TakerBuyAmount, "taker_buy_amount"),
    (NetTakerVol, "net_taker_vol"),
    (TakerBuyRatio, "taker_buy_ratio"),
    (TradeCount, "trade_count"),
    (MarkClose, "mark_close"),
    (IndexClose, "index_close"),
    (SpotClose, "spot_close"),
    (SpotVolume, "spot_volume"),
    (PerpBasis, "perp_basis"),
    (FundingRate, "funding_rate"),
    (OpenInterest, "open_interest"),
    (OpenInterestValue, "open_interest_value"),
    (TopLsPosRatio, "top_ls_pos_ratio"),
    (TopLsAccRatio, "top_ls_acc_ratio"),
    (GlobalLsAccRatio, "global_ls_acc_ratio"),
    (TakerLsVolRatio, "taker_ls_vol_ratio"),
    // Append intraday-aggregated daily fields after TakerLsVolRatio to preserve every existing BuiltinField code & expr_hash.
    (IdRetFirst30m, "id_ret_first30m", IntradayAgg),
    (IdRetLast30m, "id_ret_last30m", IntradayAgg),
    (IdVolShareFirst30m, "id_vol_share_first30m", IntradayAgg),
    (IdVolShareLast30m, "id_vol_share_last30m", IntradayAgg),
    (IdVol, "id_vol", IntradayAgg),
    (IdSkew, "id_skew", IntradayAgg),
    (IdKurt, "id_kurt", IntradayAgg),
    (IdDownVolShare, "id_down_vol_share", IntradayAgg),
    (IdCorrCloseVol, "id_corr_close_vol", IntradayAgg),
    (IdCorrRetVol, "id_corr_ret_vol", IntradayAgg),
    (IdCorrRetVolLag1, "id_corr_ret_vol_lag1", IntradayAgg),
    (IdSmartVwapRatio, "id_smart_vwap_ratio", IntradayAgg),
    (IdSmartQVwapRatio, "id_smart_q_vwap_ratio", IntradayAgg),
    (IdUpVolShare, "id_up_vol_share", IntradayAgg),
    (IdAmihud, "id_amihud", IntradayAgg),
    (IdPathEfficiency, "id_path_efficiency", IntradayAgg),
    // Append ownership fields after IdPathEfficiency to preserve every existing BuiltinField code & expr_hash.
    (IsSoe, "is_soe", SecurityOwnership),
    (IsCentralSoe, "is_central_soe", SecurityOwnership),
    (IsLocalSoe, "is_local_soe", SecurityOwnership),
    (IsPrivate, "is_private", SecurityOwnership),
    (OwnChangeDays, "own_change_days", SecurityOwnership),
);

macro_rules! define_ops {
    ($(($variant:ident, $func:literal, $arity:literal, $category:literal, $args:literal)),+ $(,)?) => {
        /// Supported pure operators in factor expressions.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Op { Pos, $($variant),+ }

        impl Op {
            pub const ALL_FUNCS: &[Self] = &[$(Self::$variant),+];
            pub const ALL: &[Self] = &[Self::Pos, $(Self::$variant),+];

            pub fn from_func_name(name: &str) -> Option<Self> {
                match name { $($func => Some(Self::$variant),)+ _ => None }
            }

            pub const fn func_name(self) -> &'static str {
                match self { Self::Pos => "pos", $(Self::$variant => $func),+ }
            }

            pub const fn category(self) -> &'static str {
                match self { Self::Pos => "arithmetic", $(Self::$variant => $category),+ }
            }

            pub const fn signature(self) -> &'static str {
                match self { Self::Pos => "pos(x)", $(Self::$variant => concat!($func, "(", $args, ")")),+ }
            }

            pub const fn arity(self) -> usize {
                match self { Self::Pos => 1, $(Self::$variant => $arity),+ }
            }

            pub const fn code(self) -> u8 {
                self as u8
            }

            pub const fn supported_markets(self) -> MarketMask {
                match self {
                    Self::CsRank
                    | Self::CsZscore
                    | Self::CsScale
                    | Self::CsIndNeutralizeSector
                    | Self::CsIndNeutralizeIndustry
                    | Self::CsIndNeutralizeSubindustry => MarketMask::CN_A,
                    _ => MarketMask::ALL,
                }
            }
        }
    };
}

define_ops!(
    (Add, "add", 2, "arithmetic", "a, b"),
    (Sub, "sub", 2, "arithmetic", "a, b"),
    (Mul, "mul", 2, "arithmetic", "a, b"),
    (SafeDiv, "safe_div", 2, "arithmetic", "a, b"),
    (Neg, "neg", 1, "arithmetic", "x"),
    (Abs, "abs", 1, "math", "x"),
    (Max, "max", 2, "math", "a, b"),
    (Min, "min", 2, "math", "a, b"),
    (Clip, "clip", 3, "math", "x, lo, hi"),
    (Sign, "sign", 1, "math", "x"),
    (Log1p, "log1p", 1, "math", "x"),
    (Sqrt, "sqrt", 1, "math", "x"),
    (Power, "power", 2, "math", "base, exponent"),
    (Gt, "gt", 2, "comparison", "a, b"),
    (Ge, "ge", 2, "comparison", "a, b"),
    (Lt, "lt", 2, "comparison", "a, b"),
    (Le, "le", 2, "comparison", "a, b"),
    (And, "and", 2, "logical", "a, b"),
    (Or, "or", 2, "logical", "a, b"),
    (Not, "not", 1, "logical", "x"),
    (Where, "where", 3, "conditional", "cond, a, b"),
    (TsDelay, "ts_delay", 2, "time_series", "x, d"),
    (TsDelta, "ts_delta", 2, "time_series", "x, d"),
    (TsMean, "ts_mean", 2, "time_series", "x, d"),
    (TsStd, "ts_std", 2, "time_series", "x, d"),
    (TsMax, "ts_max", 2, "time_series", "x, d"),
    (TsMin, "ts_min", 2, "time_series", "x, d"),
    (TsDecayLinear, "ts_decay_linear", 2, "time_series", "x, d"),
    (TsRet, "ts_ret", 2, "time_series", "x, d"),
    (TsRank, "ts_rank", 2, "time_series", "x, d"),
    (TsCorr, "ts_corr", 3, "time_series", "x, y, d"),
    (CsRank, "cs_rank", 1, "cross_sectional", "x"),
    (CsZscore, "cs_zscore", 1, "cross_sectional", "x"),
    (CsScale, "cs_scale", 1, "cross_sectional", "x"),
    (TsArgMax, "ts_argmax", 2, "time_series", "x, d"),
    (TsArgMin, "ts_argmin", 2, "time_series", "x, d"),
    (TsProduct, "ts_product", 2, "time_series", "x, d"),
    (
        CsIndNeutralizeSector,
        "cs_ind_neutralize_sector",
        1,
        "cross_sectional",
        "x"
    ),
    (
        CsIndNeutralizeIndustry,
        "cs_ind_neutralize_industry",
        1,
        "cross_sectional",
        "x"
    ),
    (TsSma, "ts_sma", 3, "time_series", "x, n, m"),
    (ToRawNumber, "to_raw_number", 1, "conversion", "x"),
    (TsWma, "ts_wma", 2, "time_series", "x, d"),
    (TsSumacMax, "ts_sumac_max", 2, "time_series", "x, d"),
    (TsSumacMin, "ts_sumac_min", 2, "time_series", "x, d"),
    (
        CsIndNeutralizeSubindustry,
        "cs_ind_neutralize_subindustry",
        1,
        "cross_sectional",
        "x"
    ),
    (
        TsRegBetaIf,
        "ts_regbeta_if",
        4,
        "time_series",
        "y, x, cond, d"
    ),
    (FillNan, "fill_nan", 2, "conditional", "x, fallback"),
);

/// Abstract syntax tree node annotated with byte offset in the step expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expr {
    pub offset: usize,
    pub kind: ExprKind,
}

impl Expr {
    pub const fn int(offset: usize, v: i64) -> Self {
        Self {
            offset,
            kind: ExprKind::IntLit(v),
        }
    }

    pub const fn float(offset: usize, v: FloatBits) -> Self {
        Self {
            offset,
            kind: ExprKind::FloatLit(v),
        }
    }

    pub fn ident(offset: usize, s: String) -> Self {
        Self {
            offset,
            kind: ExprKind::Ident(s),
        }
    }

    pub fn call(offset: usize, op: Op, args: Vec<Self>) -> Self {
        Self {
            offset,
            kind: ExprKind::Call { op, args },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExprKind {
    IntLit(i64),
    FloatLit(FloatBits),
    Ident(String),
    Call { op: Op, args: Vec<Expr> },
}

impl BuiltinField {
    pub const fn supported_markets(self) -> MarketMask {
        use BuiltinField::*;
        match self {
            AdjOpen | AdjHigh | AdjLow | AdjClose | AdjVwap | AdjVolume | Amount => MarketMask::ALL,
            TakerBuyVol | TakerBuyAmount | NetTakerVol | TakerBuyRatio | TradeCount | MarkClose
            | IndexClose | SpotClose | SpotVolume | PerpBasis | FundingRate | OpenInterest
            | OpenInterestValue | TopLsPosRatio | TopLsAccRatio | GlobalLsAccRatio
            | TakerLsVolRatio => MarketMask::CRYPTO,
            _ => MarketMask::CN_A,
        }
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[test]
    fn builtins_have_unique_parseable_metadata() {
        assert_eq!(
            BuiltinField::ALL.len(),
            BuiltinField::OwnChangeDays.code() as usize + 1
        );
        assert_eq!(BuiltinField::EtfShare.code(), 78);
        assert_eq!(BuiltinField::TakerLsVolRatio.code(), 95);
        assert_eq!(BuiltinField::IdRetFirst30m.code(), 96);
        assert_eq!(BuiltinField::IdPathEfficiency.code(), 111);
        assert_eq!(
            BuiltinField::OwnChangeDays.code(),
            BuiltinField::IdPathEfficiency.code() + 5
        );
        assert!(
            BuiltinField::AdjClose
                .supported_markets()
                .supports(MarketDomain::CnA)
        );
        assert!(
            BuiltinField::AdjClose
                .supported_markets()
                .supports(MarketDomain::Crypto)
        );
        assert!(
            BuiltinField::FundingRate
                .supported_markets()
                .supports(MarketDomain::Crypto)
        );
        assert!(
            !BuiltinField::FundingRate
                .supported_markets()
                .supports(MarketDomain::CnA)
        );
        assert!(
            BuiltinField::PeTtm
                .supported_markets()
                .supports(MarketDomain::CnA)
        );
        assert!(
            !BuiltinField::PeTtm
                .supported_markets()
                .supports(MarketDomain::Crypto)
        );
        assert!(
            !Op::CsRank
                .supported_markets()
                .supports(MarketDomain::Crypto)
        );
        assert!(Op::CsRank.supported_markets().supports(MarketDomain::CnA));
        assert!(
            Op::TsMean
                .supported_markets()
                .supports(MarketDomain::Crypto)
        );
        for (code, &field) in BuiltinField::ALL.iter().enumerate() {
            assert_eq!(field.code() as usize, code);
            assert_eq!(BuiltinField::from_ident(field.as_str()), Some(field));
        }
    }

    #[test]
    fn ops_have_unique_metadata_and_callable_names_round_trip() {
        assert_eq!(Op::ALL.len(), Op::FillNan.code() as usize + 1);
        for (code, &op) in Op::ALL.iter().enumerate() {
            assert_eq!(op.code() as usize, code);
            assert!((1..=4).contains(&op.arity()));
            if op == Op::Pos {
                assert_eq!(op.func_name(), "pos");
                assert_eq!(Op::from_func_name("pos"), None);
            } else {
                assert_eq!(Op::from_func_name(op.func_name()), Some(op));
            }
        }
    }
}
