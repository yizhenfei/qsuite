use std::fs;
use std::io::{self, Write};
use std::path::Path;

use chrono::{DateTime, Utc};
use qsuite_core::{TradeDate, TradingCalendar};
use qsuite_ingest::tushare::{
    DEFAULT_MIN_INTERVAL_MS, DEFAULT_PAGE_LIMIT, FetchOptions, FetchProgress, TushareClient,
};
use qsuite_ingest::{
    AuditLog, RawCache, SINA_CALENDAR_REL, daily_basic, financial, margin, money_flow,
};
use qsuite_storage::config::TushareConfig;
use qsuite_store::{DataStore, Manifest, StoreError, VerifyOptions};

use crate::runner::{RunResult, with_audit};
use crate::{Command, Dataset, resolve_cutoff_date};

const DATASETS: [Dataset; 4] = [
    Dataset::DailyBasic,
    Dataset::Margin,
    Dataset::MoneyFlow,
    Dataset::Financial,
];
const TOKEN_REQUIRED: &str = "set TUSHARE_TOKEN to fetch Tushare data";

#[derive(Clone, Copy)]
enum Operation {
    Fetch,
    Build,
    Sync,
}

impl Operation {
    fn label(self) -> &'static str {
        match self {
            Self::Fetch => "fetch",
            Self::Build => "build",
            Self::Sync => "sync",
        }
    }
}

pub(crate) struct Extension {
    operation: Operation,
    options: FetchOptions,
    only: Option<Dataset>,
    client: Option<TushareClient>,
    configured: bool,
}

pub(crate) fn extension(
    command: &Command,
    config: TushareConfig,
    now: DateTime<Utc>,
) -> Result<Option<Extension>, Box<dyn std::error::Error>> {
    let (operation, only, cutoff, force, allow_coverage_lag) = match command {
        Command::Fetch {
            only,
            cutoff,
            force,
            allow_coverage_lag,
        } => (Operation::Fetch, *only, cutoff, *force, *allow_coverage_lag),
        Command::Build {
            only,
            cutoff,
            force,
            ..
        } => (Operation::Build, *only, cutoff, *force, false),
        Command::Sync {
            only,
            cutoff,
            force,
            allow_coverage_lag,
            ..
        } => (Operation::Sync, *only, cutoff, *force, *allow_coverage_lag),
        _ => return Ok(None),
    };
    if only.is_some_and(|dataset| table_name(dataset).is_none()) {
        return Ok(None);
    }
    let token = config.resolve_token();
    let configured = token.is_some();
    if only.is_none() && !configured {
        return Ok(None);
    }
    let client = match (operation, token) {
        (Operation::Build, _) => None,
        (_, Some(token)) => Some(TushareClient::new(
            token,
            config.min_interval_ms.unwrap_or(DEFAULT_MIN_INTERVAL_MS),
            config.page_limit.unwrap_or(DEFAULT_PAGE_LIMIT),
        )?),
        (_, None) => return Err(TOKEN_REQUIRED.into()),
    };
    let cutoff = resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?;
    Ok(Some(Extension {
        operation,
        options: FetchOptions {
            cutoff,
            force,
            allow_coverage_lag,
        },
        only,
        client,
        configured,
    }))
}

impl Extension {
    pub(crate) fn explicit(&self) -> bool {
        self.only.is_some()
    }

    pub(crate) fn run(
        mut self,
        store: &DataStore,
        out: &mut impl Write,
        live_stderr: bool,
    ) -> RunResult {
        let datasets = self.only.as_slice();
        let datasets = if datasets.is_empty() {
            &DATASETS
        } else {
            datasets
        };
        let cutoff = self.options.cutoff;
        let cache = RawCache::new(store.raw_dir());
        if let Some(dataset) = self.only.filter(|_| !self.configured) {
            let raw = cache.root().join("tushare").join(match dataset {
                Dataset::DailyBasic => "daily_basic",
                Dataset::Margin => "margin_detail",
                Dataset::MoneyFlow => "moneyflow",
                Dataset::Financial => "income_vip",
                _ => unreachable!(),
            });
            let has_cache = if dataset == Dataset::Financial {
                [
                    "income_vip",
                    "balancesheet_vip",
                    "cashflow_vip",
                    "fina_indicator_vip",
                ]
                .into_iter()
                .try_fold(false, |found, api| {
                    if found {
                        Ok(true)
                    } else {
                        has_completed_raw(&raw.with_file_name(api))
                    }
                })?
            } else {
                has_completed_raw(&raw)?
            };
            if !has_cache {
                return Err(
                    format!("no completed {} cache. {TOKEN_REQUIRED}", dataset.as_str()).into(),
                );
            }
        }
        with_audit(
            store,
            self.operation.label(),
            &cutoff.to_string(),
            |audit| {
                let calendar =
                    if self.client.is_some() && datasets.iter().any(|&d| d != Dataset::Financial) {
                        Some(fetch_calendar(store, &cache, cutoff, audit)?)
                    } else {
                        None
                    };
                for &dataset in datasets {
                    if let Some(client) = &mut self.client {
                        let progress = |p: FetchProgress| {
                            let step = if dataset == Dataset::Financial { 5 } else { 50 };
                            if live_stderr
                                && (p.done == 1 || p.done == p.total || p.done.is_multiple_of(step))
                            {
                                eprintln!(
                                    "[fetch] {} {}/{} {} interval_ms={} total_rows={}",
                                    dataset.as_str(),
                                    p.done,
                                    p.total,
                                    p.date,
                                    p.interval_ms,
                                    p.total_rows
                                );
                            }
                        };
                        if dataset == Dataset::Financial {
                            financial::fetch(client, &cache, self.options, progress)?;
                        } else {
                            let calendar =
                                calendar.as_ref().expect("daily fetch requires calendar");
                            match dataset {
                                Dataset::DailyBasic => daily_basic::fetch(
                                    client,
                                    &cache,
                                    calendar,
                                    self.options,
                                    audit,
                                    progress,
                                )?,
                                Dataset::Margin => margin::fetch(
                                    client,
                                    &cache,
                                    calendar,
                                    self.options,
                                    audit,
                                    progress,
                                )?,
                                Dataset::MoneyFlow => money_flow::fetch(
                                    client,
                                    &cache,
                                    calendar,
                                    self.options,
                                    audit,
                                    progress,
                                )?,
                                _ => unreachable!(),
                            }
                        }
                    }
                    if !matches!(self.operation, Operation::Fetch) {
                        let manifest = match dataset {
                            Dataset::DailyBasic => daily_basic::build(store, cutoff, audit)?,
                            Dataset::Margin => margin::build(store, cutoff, audit)?,
                            Dataset::MoneyFlow => money_flow::build(store, cutoff, audit)?,
                            Dataset::Financial => financial::build(store, cutoff, audit)?,
                            _ => unreachable!(),
                        };
                        let rows =
                            row_count(&manifest, dataset).expect("build publishes the dataset");
                        writeln!(out, "[build] {} done (rows={rows})", dataset.as_str())?;
                    }
                }
                if matches!(self.operation, Operation::Sync) {
                    verify(
                        store,
                        datasets,
                        VerifyOptions {
                            allow_coverage_lag: self.options.allow_coverage_lag,
                        },
                        out,
                    )?;
                }
                Ok(())
            },
        )
    }
}

fn has_completed_raw(dir: &Path) -> io::Result<bool> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let kind = entry.file_type()?;
        if (kind.is_file()
            && entry
                .file_name()
                .as_encoded_bytes()
                .ends_with(b".done.json"))
            || (kind.is_dir() && has_completed_raw(&entry.path())?)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn fetch_calendar(
    store: &DataStore,
    cache: &RawCache,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<TradingCalendar, Box<dyn std::error::Error>> {
    if store.manifest_path().is_file() {
        let calendar = store.read_trading_calendar()?;
        if calendar.last() >= cutoff || !cache.data_path(SINA_CALENDAR_REL).is_file() {
            return Ok(calendar);
        }
    }
    Ok(qsuite_ingest::prepare_calendar(store, cutoff, Some(audit))?)
}

pub(crate) fn table_name(dataset: Dataset) -> Option<&'static str> {
    Some(match dataset {
        Dataset::DailyBasic => "daily_basic",
        Dataset::Margin => "margin_trading",
        Dataset::MoneyFlow => "money_flow",
        Dataset::Financial => "financial_report",
        _ => return None,
    })
}

fn row_count(manifest: &Manifest, dataset: Dataset) -> Option<u64> {
    let tables = &manifest.tables;
    let table = match dataset {
        Dataset::DailyBasic => tables.daily_basic.as_ref(),
        Dataset::Margin => tables.margin_trading.as_ref(),
        Dataset::MoneyFlow => tables.money_flow.as_ref(),
        Dataset::Financial => {
            return tables
                .financial_report
                .as_ref()
                .map(|entry| entry.row_count);
        }
        _ => return None,
    }?;
    Some(table.row_count)
}

pub(crate) fn verify(
    store: &DataStore,
    datasets: &[Dataset],
    options: VerifyOptions,
    out: &mut impl Write,
) -> RunResult {
    let manifest = store.read_manifest()?;
    let names: Vec<_> = datasets
        .iter()
        .map(|&dataset| {
            let name = table_name(dataset).expect("Tushare dataset");
            row_count(&manifest, dataset)
                .map(|rows| (name, rows))
                .ok_or_else(|| {
                    StoreError::InvariantViolation(format!("{name} missing from manifest"))
                })
        })
        .collect::<Result<_, _>>()?;
    let report = store.verify_all_report_with_options(options)?;
    let issues: Vec<_> = report
        .issues
        .iter()
        .filter(|issue| {
            matches!(issue.table.as_str(), "trading_calendar" | "security_info")
                || names.iter().any(|(name, _)| *name == issue.table)
        })
        .collect();
    if !issues.is_empty() {
        return Err(StoreError::InvariantViolation(serde_json::to_string(&issues)?).into());
    }
    for (name, rows) in names {
        writeln!(out, "[verify] {name} ok (rows={rows})")?;
    }
    Ok(())
}
