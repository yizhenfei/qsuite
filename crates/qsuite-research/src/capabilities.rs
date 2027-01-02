use qsuite_combine::{
    COMBINE_CONFIG_FIELDS, DEFAULT_POST_NEUTRALIZE_LOOKBACK_DAYS,
    MAX_POST_NEUTRALIZE_LOOKBACK_DAYS, MIN_POST_NEUTRALIZE_LOOKBACK_DAYS, PostNeutralizeControls,
    PostNeutralizeStyle,
};
use qsuite_core::{MarketDomain, cne5::STYLE_NAMES};
use qsuite_factor::{
    BuiltinField, FieldGroup, Op, SYNTAX_OPERATORS, Shape, ValueType, dsl_typing_rules,
};
use qsuite_factor_types::combine::{FEATURE_NEUTRALIZE_VERSION, MIN_FEATURE_NEUTRALIZE_SAMPLES};
use qsuite_factor_types::gp::{
    GP_FIELD_GROUP_CONTRACTS, GP_LEGACY_FIELD_GROUP_ALIASES, GP_SUPPORTED_CANONICAL_FIELD_GROUPS,
    GpFieldGroupContract,
};
use qsuite_store::{CryptoDataStore, DataStore};
use serde::Serialize;

#[derive(Default, Serialize)]
pub struct CryptoDataStoreCapabilities {
    pub available: bool,
    pub error: Option<String>,
    pub schema_version: Option<u32>,
    pub generated_at: Option<String>,
    pub latest_bar_time_ms: Option<i64>,
    pub intervals: Vec<String>,
    pub instruments: Vec<String>,
}

impl CryptoDataStoreCapabilities {
    fn read(store: &CryptoDataStore) -> Self {
        match store.read_manifest() {
            Ok(m) => Self {
                available: true,
                error: None,
                schema_version: Some(m.schema_version),
                generated_at: Some(m.generated_at),
                latest_bar_time_ms: Some(m.cutoff_time_ms),
                intervals: m.intervals,
                instruments: m.symbols,
            },
            Err(error) => Self {
                error: Some(error.to_string()),
                ..Self::default()
            },
        }
    }
}
#[derive(Default, Serialize)]
pub struct DataStoreCapabilities {
    pub available: bool,
    pub error: Option<String>,
    pub schema_version: Option<u32>,
    pub calendar_start_date: Option<String>,
    pub latest_trade_date: Option<String>,
    pub generated_at: Option<String>,
    pub tables: Option<Tables>,
    pub available_index_universes: Vec<String>,
    pub available_etf_count: usize,
    pub available_future_products: Vec<String>,
    pub available_benchmarks: Vec<String>,
}

#[derive(Serialize)]
pub struct Tables {
    pub trading_calendar: bool,
    pub security_info: bool,
    pub security_industry: bool,
    pub security_ownership: bool,
    pub share_capital: bool,
    pub corporate_action: bool,
    pub index_info: bool,
    pub index_daily_bar: bool,
    pub index_constituent: bool,
    pub etf_nav: bool,
    pub daily_basic: bool,
    pub margin_trading: bool,
    pub money_flow: bool,
    pub fund_share: bool,
    pub future_contract: bool,
    pub future_daily_bar: bool,
    pub future_dominant: bool,
    pub pledge_stat: bool,
    pub financial_report: bool,
    pub forecast: bool,
    pub express: bool,
    pub index_weight: bool,
    pub share_float: bool,
    pub holder_trade: bool,
    pub repurchase: bool,
    pub holder_number: bool,
    pub minute_bar: bool,
    pub minute_bar_years: Vec<i32>,
    pub intraday_agg_daily: bool,
    pub intraday_agg_daily_years: Vec<i32>,
    pub cne5_exposure: bool,
    pub cne5_factor_return: bool,
    pub cne5_available: bool,
    pub cne5_exposure_years: Vec<i32>,
    pub daily_bar_years: Vec<i32>,
}

impl DataStoreCapabilities {
    fn read(store: &DataStore) -> Self {
        let manifest = match store.read_manifest() {
            Ok(manifest) => manifest,
            Err(error) => {
                return Self {
                    error: Some(error.to_string()),
                    ..Self::default()
                };
            }
        };
        let tables = &manifest.tables;
        let cne5_available = manifest.cne5_available();
        let mut daily_bar_years = tables
            .daily_bar
            .iter()
            .flat_map(|daily_bar| &daily_bar.partitions)
            .map(|partition| partition.year)
            .collect::<Vec<_>>();
        daily_bar_years.sort_unstable();
        let mut minute_bar_years = tables
            .minute_bar
            .iter()
            .flat_map(|t| &t.partitions)
            .map(|p| p.year)
            .collect::<Vec<_>>();
        minute_bar_years.sort_unstable();
        minute_bar_years.dedup();
        let mut intraday_agg_daily_years = tables
            .intraday_agg_daily
            .iter()
            .flat_map(|t| &t.partitions)
            .map(|p| p.year)
            .collect::<Vec<_>>();
        intraday_agg_daily_years.sort_unstable();

        let index_constituent = tables.index_constituent.is_some();
        let index_daily_bar = tables.index_daily_bar.is_some();
        let mut available_index_universes = Vec::new();
        let mut available_benchmarks = Vec::new();
        let mut available_etf_count = 0usize;
        let mut available_future_products = Vec::new();
        let mut error = None;
        if tables.future_contract.is_some()
            && tables.future_daily_bar.is_some()
            && tables.future_dominant.is_some()
        {
            match store.read_future_contract() {
                Ok(contracts) => {
                    let mut set = std::collections::BTreeSet::new();
                    for c in contracts {
                        set.insert(c.product.to_string());
                    }
                    available_future_products = set.into_iter().collect();
                }
                Err(e) => error = Some(e.to_string()),
            }
        }
        if tables.security_info.is_some() && tables.daily_bar.is_some() {
            match store.read_security_info() {
                Ok(secs) => {
                    available_etf_count = secs
                        .iter()
                        .filter(|s| s.security_type == qsuite_core::SecurityType::Etf)
                        .count();
                }
                Err(e) => error = Some(e.to_string()),
            }
        }
        if tables.security_info.is_some() && index_daily_bar {
            match store.published_index_info(&manifest) {
                Ok(rows) => {
                    for row in rows {
                        if index_constituent && row.universe_start().is_some() {
                            available_index_universes.push(row.index_id.to_string());
                        }
                        if row.daily_start.is_some() && row.daily_end.is_some() {
                            available_benchmarks.push(row.index_id.to_string());
                        }
                    }
                }
                Err(e) => error = Some(e.to_string()),
            }
        }
        available_index_universes.sort_unstable();
        available_benchmarks.sort_unstable();
        Self {
            available: true,
            error,
            schema_version: Some(manifest.schema_version),
            calendar_start_date: Some(manifest.calendar_start_date),
            latest_trade_date: Some(manifest.latest_trade_date),
            generated_at: Some(manifest.generated_at),
            tables: Some(Tables {
                trading_calendar: tables.trading_calendar.is_some(),
                security_info: tables.security_info.is_some(),
                security_industry: tables.security_industry.is_some(),
                security_ownership: tables.security_ownership.is_some(),
                share_capital: tables.share_capital.is_some(),
                corporate_action: tables.corporate_action.is_some(),
                index_info: tables.index_info.is_some(),
                index_daily_bar,
                index_constituent,
                etf_nav: tables.etf_nav.is_some(),
                daily_basic: tables.daily_basic.is_some(),
                margin_trading: tables.margin_trading.is_some(),
                money_flow: tables.money_flow.is_some(),
                fund_share: tables.fund_share.is_some(),
                future_contract: tables.future_contract.is_some(),
                future_daily_bar: tables.future_daily_bar.is_some(),
                future_dominant: tables.future_dominant.is_some(),
                pledge_stat: tables.pledge_stat.is_some(),
                financial_report: tables.financial_report.is_some(),
                forecast: tables.forecast.is_some(),
                express: tables.express.is_some(),
                index_weight: tables.index_weight.is_some(),
                share_float: tables.share_float.is_some(),
                holder_trade: tables.holder_trade.is_some(),
                repurchase: tables.repurchase.is_some(),
                holder_number: tables.holder_number.is_some(),
                minute_bar: tables.minute_bar.is_some(),
                minute_bar_years,
                intraday_agg_daily: tables.intraday_agg_daily.is_some(),
                intraday_agg_daily_years,
                cne5_exposure: tables.cne5_exposure.is_some(),
                cne5_factor_return: tables.cne5_factor_return.is_some(),
                cne5_available,
                cne5_exposure_years: tables
                    .cne5_exposure
                    .iter()
                    .flat_map(|table| table.partitions.iter().map(|p| p.year))
                    .collect(),
                daily_bar_years,
            }),
            available_index_universes,
            available_etf_count,
            available_future_products,
            available_benchmarks,
        }
    }
}

#[derive(Serialize)]
pub struct FactorDslCapabilities {
    pub toml_sections: [&'static str; 2],
    pub output_step: &'static str,
    pub output_requirement: &'static str,
    pub research_modes: Vec<&'static str>,
    pub builtin_fields: Vec<Field>,
    pub operators: Vec<Operator>,
    pub syntax_operators: Vec<SyntaxOperator>,
    pub typing_rules: TypingRules,
}

#[derive(Serialize)]
pub struct Field {
    pub name: &'static str,
    pub shape: &'static str,
    pub value_type: &'static str,
    pub field_group: &'static str,
    pub markets: Vec<&'static str>,
}

#[derive(Serialize)]
pub struct Operator {
    pub name: &'static str,
    pub arity: usize,
    pub category: &'static str,
    pub signature: &'static str,
    pub type_rule: &'static str,
    pub markets: Vec<&'static str>,
}

#[derive(Serialize)]
pub struct SyntaxOperator {
    pub symbol: &'static str,
    pub kind: &'static str,
    pub precedence: u8,
    pub maps_to: &'static str,
    pub type_rule: &'static str,
}

#[derive(Serialize)]
pub struct TypingRules {
    pub shapes: Vec<&'static str>,
    pub value_types: Vec<&'static str>,
    pub rules: &'static [&'static str],
    pub market_constraints: &'static [&'static str],
}

#[derive(Serialize)]
pub struct CombineCapabilities {
    pub model_kinds: Vec<&'static str>,
    pub linear_methods: Vec<&'static str>,
    pub config_fields: &'static [&'static str],
    pub feature_neutralize: FeatureNeutralizeCapabilities,
    pub post_neutralize: PostNeutralizeCapabilities,
    pub fixed_weights: FixedWeightsCapabilities,
}

#[derive(Serialize)]
pub struct FeatureNeutralizeCapabilities {
    pub available: bool,
    pub version: &'static str,
    pub markets: &'static [&'static str],
    pub universes: &'static [&'static str],
    pub modes: &'static [&'static str],
    pub required_fields: &'static [&'static str],
    pub default_enabled: bool,
    pub cne5_only_fields: &'static [&'static str],
    pub controls: &'static [&'static str],
    pub default_controls: &'static str,
    pub cne5_styles: &'static [&'static str],
    pub default_cne5_styles: &'static [&'static str],
    pub cne5_styles_count_range: [usize; 2],
    pub unique_styles: bool,
    pub conflicts: &'static [&'static str],
    pub min_samples: usize,
    pub missing_policy: &'static str,
}

#[derive(Serialize)]
pub struct FixedWeightsCapabilities {
    pub preprocesses: Vec<&'static str>,
    pub missing_policies: Vec<&'static str>,
    pub allowed_input_kinds: Vec<&'static str>,
    pub max_combine_depth: usize,
}

#[derive(Serialize)]
pub struct PostNeutralizeCapabilities {
    pub markets: Vec<&'static str>,
    pub styles: Vec<String>,
    pub controls: Vec<&'static str>,
    pub default_controls_by_style: std::collections::BTreeMap<String, PostNeutralizeControls>,
    pub controls_by_style: std::collections::BTreeMap<String, Vec<&'static str>>,
    pub default_lookback_days: usize,
    pub recommended_lookback_days: [usize; 2],
    pub lookback_days_range: [usize; 2],
    pub strength_range: &'static str,
}

pub fn build_combine_capabilities_for_market(market: Option<MarketDomain>) -> CombineCapabilities {
    let linear_methods = match market {
        Some(MarketDomain::Crypto) => vec!["regularized"],
        Some(MarketDomain::CnA) | None => vec![
            "regularized",
            "equal_rank",
            "winsor_zscore",
            "ic_ir_linear",
            "fixed_weights",
        ],
    };
    let styles = [
        PostNeutralizeStyle::Vol,
        PostNeutralizeStyle::Size,
        PostNeutralizeStyle::VolSize,
    ];
    let controls = vec!["sector_size", "sector", "none"];
    CombineCapabilities {
        model_kinds: vec!["lgbm", "linear"],
        linear_methods,
        config_fields: COMBINE_CONFIG_FIELDS,
        feature_neutralize: FeatureNeutralizeCapabilities {
            available: market != Some(MarketDomain::Crypto),
            version: FEATURE_NEUTRALIZE_VERSION,
            markets: &["cn_a"],
            universes: &["all-stock", "index", "scope_universe"],
            modes: &["sector_size", "cne5"],
            required_fields: &["mode"],
            default_enabled: false,
            cne5_only_fields: &["controls", "cne5_styles"],
            controls: &["sector", "none"],
            default_controls: "sector",
            cne5_styles: &STYLE_NAMES,
            default_cne5_styles: &STYLE_NAMES,
            cne5_styles_count_range: [1, STYLE_NAMES.len()],
            unique_styles: true,
            conflicts: &[
                "all-etf",
                "preprocess=ts_zscore",
                "label_mode=vol_scaled_return",
            ],
            min_samples: MIN_FEATURE_NEUTRALIZE_SAMPLES,
            missing_policy: "Fit each column on its own valid reference rows. Missing inputs, required exposures or unidentified predictions stay missing. Insufficient samples or nonpositive residual degrees of freedom make the whole column missing for that day.",
        },
        post_neutralize: PostNeutralizeCapabilities {
            markets: vec!["cn_a"],
            styles: styles.iter().map(ToString::to_string).collect(),
            default_controls_by_style: styles
                .iter()
                .map(|&s| (s.to_string(), s.default_controls()))
                .collect(),
            controls_by_style: styles
                .iter()
                .map(|&s| {
                    let options = if s.has_size() {
                        vec!["sector", "none"]
                    } else {
                        controls.clone()
                    };
                    (s.to_string(), options)
                })
                .collect(),
            controls,
            default_lookback_days: DEFAULT_POST_NEUTRALIZE_LOOKBACK_DAYS,
            recommended_lookback_days: [20, 60],
            lookback_days_range: [
                MIN_POST_NEUTRALIZE_LOOKBACK_DAYS,
                MAX_POST_NEUTRALIZE_LOOKBACK_DAYS,
            ],
            strength_range: "(0.0, 1.0]",
        },
        fixed_weights: FixedWeightsCapabilities {
            preprocesses: vec!["cs_zscore", "cs_rank"],
            missing_policies: vec!["zero_fill", "renormalize"],
            allowed_input_kinds: vec!["expr", "lgbm", "linear", "gru"],
            max_combine_depth: qsuite_combine::MAX_COMBINE_DEPTH,
        },
    }
}

#[derive(Serialize)]
pub struct GpMiningCapabilities {
    pub style_gate_fields: &'static [&'static str],
    pub markets: Vec<&'static str>,
    pub supported_field_groups: &'static [&'static str],
    pub legacy_field_group_aliases: &'static [&'static str],
    pub field_group_mapping: &'static [GpFieldGroupContract],
}

pub fn build_gp_mining_capabilities() -> GpMiningCapabilities {
    GpMiningCapabilities {
        style_gate_fields: &qsuite_factor_types::gate::StyleGateConfig::FIELDS,
        markets: vec!["cn_a"],
        supported_field_groups: GP_SUPPORTED_CANONICAL_FIELD_GROUPS,
        legacy_field_group_aliases: GP_LEGACY_FIELD_GROUP_ALIASES,
        field_group_mapping: GP_FIELD_GROUP_CONTRACTS,
    }
}

pub fn build_data_store_capabilities(market_dir: &std::path::Path) -> DataStoreCapabilities {
    DataStoreCapabilities::read(&DataStore::new(market_dir))
}
pub fn build_crypto_data_store_capabilities(
    market_dir: &std::path::Path,
) -> CryptoDataStoreCapabilities {
    CryptoDataStoreCapabilities::read(&CryptoDataStore::new(market_dir.join("crypto")))
}
pub fn build_factor_dsl_capabilities() -> FactorDslCapabilities {
    build_factor_dsl_capabilities_for_market(None)
}
pub fn build_factor_dsl_capabilities_for_market(
    market: Option<MarketDomain>,
) -> FactorDslCapabilities {
    let research_modes = match market {
        Some(MarketDomain::CnA) => vec!["cross_sectional"],
        Some(MarketDomain::Crypto) => vec!["time_series_cta"],
        None => vec!["cross_sectional", "time_series_cta"],
    };
    FactorDslCapabilities {
        toml_sections: ["params", "steps"],
        output_step: "output",
        output_requirement: "final step named 'output' must have shape Panel and non-Bool value_type",
        research_modes,
        builtin_fields: BuiltinField::ALL
            .iter()
            .filter(|&&f| market.is_none_or(|m| f.supported_markets().supports(m)))
            .map(|&field| {
                let ty = field.expr_type();
                Field {
                    name: field.as_str(),
                    shape: ty.shape.as_str(),
                    value_type: ty.value_type.as_str(),
                    field_group: FieldGroup::from_builtin_field(field).as_str(),
                    markets: field.supported_markets().market_names(),
                }
            })
            .collect(),
        operators: Op::ALL_FUNCS
            .iter()
            .filter(|&&op| market.is_none_or(|m| op.supported_markets().supports(m)))
            .map(|&op| Operator {
                name: op.func_name(),
                arity: op.arity(),
                category: op.category(),
                signature: op.signature(),
                type_rule: op.type_rule(),
                markets: op.supported_markets().market_names(),
            })
            .collect(),
        syntax_operators: SYNTAX_OPERATORS
            .iter()
            .map(|spec| SyntaxOperator {
                symbol: spec.symbol,
                kind: spec.kind,
                precedence: spec.precedence,
                maps_to: spec.op.func_name(),
                type_rule: spec.op.type_rule(),
            })
            .collect(),
        typing_rules: TypingRules {
            shapes: Shape::ALL.iter().map(|shape| shape.as_str()).collect(),
            value_types: ValueType::ALL
                .iter()
                .map(|value_type| value_type.as_str())
                .collect(),
            rules: dsl_typing_rules(),
            market_constraints: &[
                "cn_a rejects crypto-only builtin fields (funding_rate, mark_close, taker_buy_*, open_interest, etc.)",
                "crypto rejects A-share-only fields (limit_up/down, industry, share capital, st, suspended, etc.) and cross-sectional cs_*/ind_* operators",
            ],
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{
        CALENDAR_START_DATE, Decimal, FutureContract, FutureContractId, FutureDailyBar,
        FutureDominant, FutureProduct, TradeDate, TradingCalendar,
    };
    use std::collections::BTreeMap;

    #[test]
    fn capabilities_reports_futures_tables_and_products() {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let d1: TradeDate = "2024-01-02".parse().unwrap();
        store
            .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d1]).unwrap())
            .unwrap();

        let empty = build_data_store_capabilities(dir.path());
        assert!(empty.available);
        let empty_tables = empty.tables.unwrap();
        assert!(!empty_tables.future_contract);
        assert!(!empty_tables.future_daily_bar);
        assert!(!empty_tables.future_dominant);
        assert!(!empty_tables.minute_bar);
        assert!(empty_tables.minute_bar_years.is_empty());
        assert!(!empty_tables.intraday_agg_daily);
        assert!(!empty_tables.security_ownership);
        assert!(empty_tables.intraday_agg_daily_years.is_empty());
        assert!(empty.available_future_products.is_empty());
        let dsl = build_factor_dsl_capabilities_for_market(Some(MarketDomain::CnA));
        let id_fields: Vec<_> = dsl
            .builtin_fields
            .iter()
            .filter(|f| f.name.starts_with("id_"))
            .collect();
        assert_eq!(id_fields.len(), 16);
        assert!(
            id_fields
                .iter()
                .all(|f| f.shape == "Panel" && f.value_type == "Number" && f.markets == ["cn_a"])
        );

        let make_contract = |code: &str| {
            let contract_id: FutureContractId = code.parse().unwrap();
            let product = contract_id.product();
            FutureContract {
                contract_id,
                product,
                underlying_index: product.underlying_index(),
                name: format!("Test {code}"),
                multiplier: product.default_multiplier(),
                tick_size: product.default_tick_size(),
                list_date: "2023-07-24".parse().unwrap(),
                delist_date: "2024-03-15".parse().unwrap(),
                last_delivery_date: "2024-03-15".parse().unwrap(),
            }
        };
        store
            .publish_future_contract(&[
                make_contract("IF2403.CCFX"),
                make_contract("IM2403.CCFX"),
                make_contract("T2403.CCFX"),
            ])
            .unwrap();
        let p = Decimal::from(3400);
        let mut bars = BTreeMap::new();
        bars.insert(
            2024,
            vec![FutureDailyBar {
                contract_id: "IF2403.CCFX".parse().unwrap(),
                trade_date: d1,
                pre_close: p,
                pre_settle: p,
                open: p,
                high: p,
                low: p,
                close: p,
                settle: p,
                volume: 100,
                amount: Decimal::from(1_000_000),
                open_interest: 500,
                limit_up: Decimal::from(3740),
                limit_down: Decimal::from(3060),
            }],
        );
        store.publish_future_daily_bar(&bars).unwrap();
        store
            .publish_future_dominant(&[FutureDominant {
                product: FutureProduct::If,
                trade_date: d1,
                dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
            }])
            .unwrap();

        let caps = build_data_store_capabilities(dir.path());
        assert!(caps.available);
        assert!(caps.error.is_none());
        let tables = caps.tables.unwrap();
        assert!(tables.future_contract);
        assert!(tables.future_daily_bar);
        assert!(tables.future_dominant);
        assert_eq!(caps.available_future_products, vec!["IF", "IM", "T"]);

        let combine_all = build_combine_capabilities_for_market(None);
        assert_eq!(combine_all.model_kinds, vec!["lgbm", "linear"]);
        assert!(combine_all.linear_methods.contains(&"equal_rank"));
        assert!(combine_all.config_fields.contains(&"post_neutralize"));
        assert_eq!(combine_all.post_neutralize.markets, vec!["cn_a"]);
        assert_eq!(
            combine_all.post_neutralize.styles,
            vec!["vol", "size", "vol_size"]
        );
        assert_eq!(
            combine_all.post_neutralize.controls,
            vec!["sector_size", "sector", "none"]
        );
        assert_eq!(combine_all.post_neutralize.default_lookback_days, 20);
        assert_eq!(
            combine_all.post_neutralize.recommended_lookback_days,
            [20, 60]
        );
        assert_eq!(combine_all.post_neutralize.lookback_days_range, [5, 250]);
        assert_eq!(combine_all.post_neutralize.strength_range, "(0.0, 1.0]");

        let combine_crypto = build_combine_capabilities_for_market(Some(MarketDomain::Crypto));
        assert_eq!(combine_crypto.linear_methods, vec!["regularized"]);
    }
}
