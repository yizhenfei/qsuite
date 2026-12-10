use crate::{
    Cli, DEFAULT_BOOKSIZE, DEFAULT_DECAY, DEFAULT_IC_HORIZON, DEFAULT_MIN_LIST_DAYS,
    DEFAULT_TRUNCATION, DEFAULT_UNIVERSE, report, resolve_db_path,
};
use qsuite_factor::{BuiltinField, Op};
use qsuite_store::DataStore;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
};

#[derive(Serialize)]
struct Capabilities {
    tool: &'static str,
    version: &'static str,
    env: Environment,
    data_store: DataStoreReport,
    factor_dsl: FactorDsl,
    eval_options: EvalOptions,
    commands: [&'static str; 9],
}

#[derive(Serialize)]
struct Environment {
    data_root: EnvPath,
    db_dir: EnvPath,
    db_path: String,
}

#[derive(Serialize)]
struct EnvPath {
    var: &'static str,
    resolved: String,
}

#[derive(Default, Serialize)]
struct DataStoreReport {
    available: bool,
    error: Option<String>,
    schema_version: Option<u32>,
    calendar_start_date: Option<String>,
    latest_trade_date: Option<String>,
    generated_at: Option<String>,
    tables: Option<Tables>,
    available_index_universes: Vec<String>,
    available_benchmarks: Vec<String>,
}

#[derive(Serialize)]
struct Tables {
    trading_calendar: bool,
    security_info: bool,
    security_industry: bool,
    share_capital: bool,
    corporate_action: bool,
    index_daily_bar: bool,
    index_constituent: bool,
    daily_bar_years: Vec<i32>,
}

impl DataStoreReport {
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
struct FactorDsl {
    toml_sections: [&'static str; 2],
    output_step: &'static str,
    output_requirement: &'static str,
    builtin_fields: Vec<Field>,
    operators: Vec<Operator>,
}

#[derive(Serialize)]
struct Field {
    name: &'static str,
    shape: &'static str,
    value_type: &'static str,
}

#[derive(Serialize)]
struct Operator {
    name: &'static str,
    arity: usize,
    category: &'static str,
    signature: &'static str,
}

#[derive(Serialize)]
struct EvalOptions {
    default_universe: &'static str,
    special_universes: [&'static str; 2],
    neutralize_modes: [&'static str; 4],
    exec_price_modes: [&'static str; 2],
    default_min_list_days: i32,
    default_truncation: f64,
    default_decay: usize,
    default_booksize: f64,
    default_ic_horizon: usize,
}

pub(super) fn write(cli: &Cli, out: &mut dyn Write, json: bool) -> io::Result<()> {
    let cap = Capabilities {
        tool: "qfactor",
        version: env!("CARGO_PKG_VERSION"),
        env: Environment {
            data_root: EnvPath {
                var: "QSUITE_DATA_ROOT",
                resolved: cli.data_root.display().to_string(),
            },
            db_dir: EnvPath {
                var: "QSUITE_DB",
                resolved: cli.db.display().to_string(),
            },
            db_path: resolve_db_path(&cli.db).display().to_string(),
        },
        data_store: DataStoreReport::read(&DataStore::new(cli.data_root.clone())),
        factor_dsl: FactorDsl {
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
                })
                .collect(),
        },
        eval_options: EvalOptions {
            default_universe: DEFAULT_UNIVERSE,
            special_universes: ["all-stock", "all-etf"],
            neutralize_modes: ["sector", "industry", "market", "none"],
            exec_price_modes: ["open", "vwap"],
            default_min_list_days: DEFAULT_MIN_LIST_DAYS,
            default_truncation: DEFAULT_TRUNCATION,
            default_decay: DEFAULT_DECAY,
            default_booksize: DEFAULT_BOOKSIZE,
            default_ic_horizon: DEFAULT_IC_HORIZON,
        },
        commands: [
            "check",
            "create",
            "eval",
            "list",
            "show",
            "status",
            "capabilities",
            "dedup",
            "mine",
        ],
    };
    if json {
        report::json(out, &cap)
    } else {
        write_summary(out, &cap)
    }
}

fn write_summary(out: &mut dyn Write, cap: &Capabilities) -> io::Result<()> {
    writeln!(out, "{} {}", cap.tool, cap.version)?;
    for path in [&cap.env.data_root, &cap.env.db_dir] {
        writeln!(out, "{} = {}", path.var, path.resolved)?;
    }
    writeln!(out, "Database path = {}", cap.env.db_path)?;
    if let Some(error) = &cap.data_store.error {
        writeln!(out, "Data store unavailable ({error})")?;
    } else {
        writeln!(out, "Data store available")?;
    }
    if let Some(date) = &cap.data_store.latest_trade_date {
        writeln!(out, "Latest trade date = {date}")?;
    }
    let universes = &cap.data_store.available_index_universes;
    if universes.is_empty() {
        writeln!(out, "Index universes = none")?;
    } else {
        writeln!(out, "Index universes = {}", universes.join(", "))?;
    }

    let fields = &cap.factor_dsl.builtin_fields;
    let names: Vec<_> = fields.iter().map(|field| field.name).collect();
    writeln!(
        out,
        "Builtin fields ({}) = {}",
        fields.len(),
        names.join(", ")
    )?;
    let operators = &cap.factor_dsl.operators;
    let mut categories = BTreeMap::new();
    for op in operators {
        *categories.entry(op.category).or_insert(0) += 1;
    }
    writeln!(out, "Operators ({})", operators.len())?;
    for (category, count) in categories {
        writeln!(out, "  {category} = {count}")?;
    }
    Ok(())
}
