use crate::{
    DEFAULT_BOOKSIZE, DEFAULT_DECAY, DEFAULT_IC_HORIZON, DEFAULT_MIN_LIST_DAYS, DEFAULT_TRUNCATION,
    DEFAULT_UNIVERSE, report,
};
use qsuite_factor::{BuiltinField, Op, SYNTAX_OPERATORS, Shape, ValueType, dsl_typing_rules};
use qsuite_storage::{PathSource, StorageLayout};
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
    commands: [&'static str; 8],
}

#[derive(Serialize)]
struct Environment {
    config_path: Option<String>,
    config_source: Option<PathSource>,
    home_dir: String,
    market_dir: String,
    market_source: PathSource,
    market_read_only: bool,
    db_path: String,
    artifacts_dir: String,
    jobs_dir: String,
    log_dir: String,
    log_source: PathSource,
    cache_dir: String,
    cache_source: PathSource,
    backup_dir: String,
    backup_source: PathSource,
    source: PathSource,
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
    index_info: bool,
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
struct FactorDsl {
    toml_sections: [&'static str; 2],
    output_step: &'static str,
    output_requirement: &'static str,
    builtin_fields: Vec<Field>,
    operators: Vec<Operator>,
    syntax_operators: Vec<SyntaxOperator>,
    typing_rules: TypingRules,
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
    type_rule: &'static str,
}

#[derive(Serialize)]
struct SyntaxOperator {
    symbol: &'static str,
    kind: &'static str,
    precedence: u8,
    maps_to: &'static str,
    type_rule: &'static str,
}

#[derive(Serialize)]
struct TypingRules {
    shapes: Vec<&'static str>,
    value_types: Vec<&'static str>,
    rules: &'static [&'static str],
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
    cli_flags: Vec<CliFlag>,
    preprocessing: EvalPreprocessing,
}

#[derive(Serialize)]
struct CliFlag {
    flag: &'static str,
    default: Option<&'static str>,
    description: &'static str,
}

#[derive(Serialize)]
struct EvalPreprocessing {
    signal_delay: usize,
    default_neutralize: &'static str,
    normalization: &'static str,
    truncation: &'static str,
    ic_winsorize: &'static str,
}

const EVAL_CLI_FLAGS: [CliFlag; 14] = [
    CliFlag {
        flag: "--start",
        default: None,
        description: "Required start date (YYYY-MM-DD).",
    },
    CliFlag {
        flag: "--end",
        default: None,
        description: "End date (YYYY-MM-DD). Uses the latest trade date when omitted.",
    },
    CliFlag {
        flag: "--universe",
        default: Some(DEFAULT_UNIVERSE),
        description: "Index security ID, all-stock, or all-etf.",
    },
    CliFlag {
        flag: "--benchmark",
        default: None,
        description: "Benchmark index ID. Defaults to the universe index or 000300.SH for all-stock and all-etf.",
    },
    CliFlag {
        flag: "--neutralize",
        default: None,
        description: "Neutralization mode (sector, industry, market, or none). Defaults to sector for stocks and indices and market for all-etf.",
    },
    CliFlag {
        flag: "--exec-price",
        default: Some("open"),
        description: "Execution price mode (open or vwap).",
    },
    CliFlag {
        flag: "--truncation",
        default: Some("0.08"),
        description: "Maximum absolute weight per security (0 to 0.5). Set to 0 to disable the cap.",
    },
    CliFlag {
        flag: "--decay",
        default: Some("0"),
        description: "Linear weight decay window in trading days (0 to 60). Values of 0 and 1 disable decay.",
    },
    CliFlag {
        flag: "--min-list-days",
        default: Some("60"),
        description: "Minimum calendar days since listing for a security to be eligible.",
    },
    CliFlag {
        flag: "--booksize",
        default: Some("10000000"),
        description: "Positive portfolio book size used to size positions.",
    },
    CliFlag {
        flag: "--ic-horizon",
        default: Some("1"),
        description: "Forward return horizon in trading days for IC and Rank IC (1 to 60).",
    },
    CliFlag {
        flag: "--param",
        default: None,
        description: "Override a factor parameter as KEY=VALUE. Repeat for multiple parameters.",
    },
    CliFlag {
        flag: "--no-save",
        default: Some("false"),
        description: "Skip saving evaluation results for registered factors to the database.",
    },
    CliFlag {
        flag: "--no-quantiles",
        default: Some("false"),
        description: "Skip quantile analysis.",
    },
];

pub(super) fn write(
    layout: &StorageLayout,
    market: &DataStore,
    out: &mut dyn Write,
    json: bool,
) -> io::Result<()> {
    let cap = Capabilities {
        tool: "qfactor",
        version: env!("CARGO_PKG_VERSION"),
        env: Environment {
            config_path: layout
                .config_path
                .as_ref()
                .map(|path| path.display().to_string()),
            config_source: layout.config_source,
            home_dir: layout.home_dir.display().to_string(),
            market_dir: layout.market_dir.display().to_string(),
            market_source: layout.market_source,
            market_read_only: layout.market_read_only,
            db_path: layout.db_path().display().to_string(),
            artifacts_dir: layout.artifacts_dir().display().to_string(),
            jobs_dir: layout.jobs_dir().display().to_string(),
            log_dir: layout.log_dir.display().to_string(),
            log_source: layout.log_source,
            cache_dir: layout.cache_dir.display().to_string(),
            cache_source: layout.cache_source,
            backup_dir: layout.backup_dir.display().to_string(),
            backup_source: layout.backup_source,
            source: layout.home_source,
        },
        data_store: DataStoreReport::read(market),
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
            cli_flags: EVAL_CLI_FLAGS.into(),
            preprocessing: EvalPreprocessing {
                signal_delay: 1,
                default_neutralize: "sector for stock/index universes; market for all-etf",
                normalization: "cross-sectional L1 normalization (sum(|w|) = 1)",
                truncation: "cap per-security |weight| at truncation limit (default 0.08) and iteratively rebalance",
                ic_winsorize: "cross-sectional 3 * 1.4826 * MAD winsorization for Pearson IC (Rank IC uses raw ranks); excludes limit-up, suspended, and delisted names; requires >= 10 valid names",
            },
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
    writeln!(
        out,
        "Home directory = {} ({})",
        cap.env.home_dir, cap.env.source
    )?;
    writeln!(
        out,
        "Market directory = {} ({})",
        cap.env.market_dir, cap.env.market_source
    )?;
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
    let syntax = &cap.factor_dsl.syntax_operators;
    let infix = syntax.iter().filter(|op| op.kind == "infix").count();
    writeln!(
        out,
        "Syntax operators ({}) = {infix} infix, {} prefix",
        syntax.len(),
        syntax.len() - infix
    )?;
    Ok(())
}
