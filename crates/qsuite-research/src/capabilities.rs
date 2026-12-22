use qsuite_core::MarketDomain;
use qsuite_factor::{BuiltinField, Op, SYNTAX_OPERATORS, Shape, ValueType, dsl_typing_rules};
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
    pub available_benchmarks: Vec<String>,
}

#[derive(Serialize)]
pub struct Tables {
    pub trading_calendar: bool,
    pub security_info: bool,
    pub security_industry: bool,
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
    pub pledge_stat: bool,
    pub financial_report: bool,
    pub forecast: bool,
    pub express: bool,
    pub index_weight: bool,
    pub share_float: bool,
    pub holder_trade: bool,
    pub repurchase: bool,
    pub holder_number: bool,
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
        let mut daily_bar_years = tables
            .daily_bar
            .iter()
            .flat_map(|daily_bar| &daily_bar.partitions)
            .map(|partition| partition.year)
            .collect::<Vec<_>>();
        daily_bar_years.sort_unstable();

        let index_constituent = tables.index_constituent.is_some();
        let index_daily_bar = tables.index_daily_bar.is_some();
        let mut available_index_universes = Vec::new();
        let mut available_benchmarks = Vec::new();
        let mut available_etf_count = 0usize;
        let mut error = None;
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
                pledge_stat: tables.pledge_stat.is_some(),
                financial_report: tables.financial_report.is_some(),
                forecast: tables.forecast.is_some(),
                express: tables.express.is_some(),
                index_weight: tables.index_weight.is_some(),
                share_float: tables.share_float.is_some(),
                holder_trade: tables.holder_trade.is_some(),
                repurchase: tables.repurchase.is_some(),
                holder_number: tables.holder_number.is_some(),
                daily_bar_years,
            }),
            available_index_universes,
            available_etf_count,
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
