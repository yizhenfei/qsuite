use qsuite_factor::{BuiltinField, Op, SYNTAX_OPERATORS, Shape, ValueType, dsl_typing_rules};
use qsuite_store::DataStore;
use serde::Serialize;
use std::collections::BTreeSet;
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
        let tables = manifest.tables;
        let mut daily_bar_years = tables
            .daily_bar
            .into_iter()
            .flat_map(|daily_bar| daily_bar.partitions)
            .map(|partition| partition.year)
            .collect::<Vec<_>>();
        daily_bar_years.sort_unstable();

        let index_constituent = tables.index_constituent.is_some();
        let index_daily_bar = tables.index_daily_bar.is_some();
        let mut available_index_universes = Vec::new();
        let mut available_benchmarks = Vec::new();
        if index_constituent && let Ok(rows) = store.read_index_constituent() {
            available_index_universes = rows
                .into_iter()
                .map(|row| row.index_id.to_string())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
        }
        if index_daily_bar && let Ok(rows) = store.read_index_daily_bar() {
            available_benchmarks = rows
                .into_iter()
                .map(|row| row.index_id.to_string())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
        }
        Self {
            available: true,
            error: None,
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
                daily_bar_years,
            }),
            available_index_universes,
            available_benchmarks,
        }
    }
}

#[derive(Serialize)]
pub struct FactorDslCapabilities {
    pub toml_sections: [&'static str; 2],
    pub output_step: &'static str,
    pub output_requirement: &'static str,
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
}

#[derive(Serialize)]
pub struct Operator {
    pub name: &'static str,
    pub arity: usize,
    pub category: &'static str,
    pub signature: &'static str,
    pub type_rule: &'static str,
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
}

pub fn build_data_store_capabilities(market_dir: &std::path::Path) -> DataStoreCapabilities {
    DataStoreCapabilities::read(&DataStore::new(market_dir))
}
pub fn build_factor_dsl_capabilities() -> FactorDslCapabilities {
    FactorDslCapabilities {
        toml_sections: ["params", "steps"],
        output_step: "output",
        output_requirement: "final step named 'output' must have shape Panel and non-Bool value_type",
        builtin_fields: BuiltinField::ALL
            .iter()
            .map(|&field| {
                let ty = field.expr_type();
                Field {
                    name: field.as_str(),
                    shape: ty.shape.as_str(),
                    value_type: ty.value_type.as_str(),
                }
            })
            .collect(),
        operators: Op::ALL_FUNCS
            .iter()
            .map(|&op| Operator {
                name: op.func_name(),
                arity: op.arity(),
                category: op.category(),
                signature: op.signature(),
                type_rule: op.type_rule(),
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
        },
    }
}
