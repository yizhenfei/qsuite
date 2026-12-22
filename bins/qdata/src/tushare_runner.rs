use std::fs;
use std::io::{self, Write};
use std::path::Path;

use chrono::{DateTime, Utc};
use qsuite_core::{TradeDate, TradingCalendar};
use qsuite_ingest::tushare::{
    DEFAULT_MIN_INTERVAL_MS, DEFAULT_PAGE_LIMIT, FetchOptions, FetchProgress, TushareClient,
};
use qsuite_ingest::{
    AuditLog, RawCache, SINA_CALENDAR_REL, daily_basic, events, financial, forecast, fund_share,
    futures, index_weight, margin, money_flow,
};
use qsuite_storage::config::TushareConfig;
use qsuite_store::{DataStore, Manifest, PublishSession, StoreError, VerifyOptions};

use crate::runner::{RunResult, with_audit};
use crate::{Command, Dataset, resolve_cutoff_date};

const DATASETS: [Dataset; 9] = [
    Dataset::DailyBasic,
    Dataset::Margin,
    Dataset::MoneyFlow,
    Dataset::Financial,
    Dataset::Forecast,
    Dataset::IndexWeight,
    Dataset::Events,
    Dataset::FundShare,
    Dataset::Futures,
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
            ..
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
    if only.is_some_and(|dataset| dataset != Dataset::Index && !is_tushare(dataset)) {
        return Ok(None);
    }
    let token = config.resolve_token();
    let configured = token.is_some();
    if (only.is_none() || only == Some(Dataset::Index)) && !configured {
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
    }))
}

impl Extension {
    pub(crate) fn explicit(&self) -> bool {
        self.only.is_some_and(is_tushare)
    }

    pub(crate) fn skip_index_only(&self) -> bool {
        self.only == Some(Dataset::Index)
    }

    pub(crate) fn allow_coverage_lag(&self) -> bool {
        self.options.allow_coverage_lag
    }

    pub(crate) fn fetch_index_daily(
        &mut self,
        store: &DataStore,
        out: &mut impl Write,
    ) -> RunResult {
        if let Some(client) = &mut self.client {
            qsuite_ingest::fetch_tushare_index_daily(
                client,
                &RawCache::new(store.raw_dir()),
                self.options,
                |p| {
                    if p.done == p.total {
                        let _ = writeln!(out, "[fetch] index_daily rows={}", p.total_rows);
                    }
                },
            )?;
        }
        Ok(())
    }

    pub(crate) fn resolve_datasets(
        &self,
        store: &DataStore,
        existing: Option<&Manifest>,
    ) -> Result<Vec<Dataset>, Box<dyn std::error::Error>> {
        if self.skip_index_only() {
            return Ok(Vec::new());
        }
        let cache = RawCache::new(store.raw_dir());
        let raw = cache.root().join("tushare");
        if self.client.is_none() {
            if let Some(dataset) = self.only {
                if !dataset_has_completed_raw(&raw, dataset)? {
                    return Err(format!(
                        "no completed {} cache. {TOKEN_REQUIRED}",
                        dataset.as_str()
                    )
                    .into());
                }
                return Ok(vec![dataset]);
            }
            let mut selected = Vec::new();
            for dataset in DATASETS {
                if dataset_has_completed_raw(&raw, dataset)? {
                    selected.push(dataset);
                } else if existing
                    .and_then(|m| table_counts(m, dataset).ok())
                    .is_some_and(|counts| counts.iter().any(|(_, rows)| *rows > 0))
                {
                    return Err(format!(
                        "no completed {} cache. {TOKEN_REQUIRED}",
                        dataset.as_str()
                    )
                    .into());
                }
            }
            return Ok(selected);
        }
        if let Some(dataset) = self.only {
            Ok(vec![dataset])
        } else {
            Ok(DATASETS.to_vec())
        }
    }

    pub(crate) fn fetch_datasets(
        &mut self,
        store: &DataStore,
        datasets: &[Dataset],
        calendar: Option<&TradingCalendar>,
        audit: &mut AuditLog,
        live_stderr: bool,
    ) -> RunResult {
        let Some(client) = &mut self.client else {
            return Ok(());
        };
        let cache = RawCache::new(store.raw_dir());
        for &dataset in datasets {
            let progress = |p: FetchProgress| {
                let step = if matches!(dataset, Dataset::Financial | Dataset::Forecast) {
                    5
                } else {
                    50
                };
                if live_stderr && (p.done == 1 || p.done == p.total || p.done.is_multiple_of(step))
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
            match dataset {
                Dataset::Financial => financial::fetch(client, &cache, self.options, progress)?,
                Dataset::Forecast => forecast::fetch(client, &cache, self.options, progress)?,
                Dataset::IndexWeight => {
                    index_weight::fetch(client, &cache, self.options, progress)?
                }
                Dataset::Futures => futures::fetch(client, &cache, self.options, progress)?,
                _ => {
                    let calendar = calendar.ok_or("fetch requires calendar")?;
                    match dataset {
                        Dataset::DailyBasic => daily_basic::fetch(
                            client,
                            &cache,
                            calendar,
                            self.options,
                            audit,
                            progress,
                        )?,
                        Dataset::Margin => {
                            margin::fetch(client, &cache, calendar, self.options, audit, progress)?
                        }
                        Dataset::MoneyFlow => money_flow::fetch(
                            client,
                            &cache,
                            calendar,
                            self.options,
                            audit,
                            progress,
                        )?,
                        Dataset::Events => {
                            events::fetch(client, &cache, calendar, self.options, progress)?
                        }
                        Dataset::FundShare => fund_share::fetch(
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
        }
        Ok(())
    }

    pub(crate) fn stage_datasets(
        &self,
        store: &DataStore,
        session: &mut PublishSession<'_>,
        manifest: &mut Manifest,
        datasets: &[Dataset],
        audit: &mut AuditLog,
    ) -> RunResult {
        let cutoff = self.options.cutoff;
        for &dataset in datasets {
            match dataset {
                Dataset::DailyBasic => daily_basic::stage(store, session, manifest, cutoff, audit)?,
                Dataset::Margin => margin::stage(store, session, manifest, cutoff, audit)?,
                Dataset::MoneyFlow => money_flow::stage(store, session, manifest, cutoff, audit)?,
                Dataset::Financial => financial::stage(store, session, manifest, cutoff, audit)?,
                Dataset::Forecast => forecast::stage(store, session, manifest, cutoff, audit)?,
                Dataset::IndexWeight => {
                    index_weight::stage(store, session, manifest, cutoff, audit)?
                }
                Dataset::Events => events::stage(store, session, manifest, cutoff, audit)?,
                Dataset::FundShare => fund_share::stage(store, session, manifest, cutoff, audit)?,
                Dataset::Futures => futures::stage(store, session, manifest, cutoff, audit)?,
                _ => unreachable!(),
            }
        }
        Ok(())
    }

    pub(crate) fn log_staged(
        manifest: &Manifest,
        datasets: &[Dataset],
        out: &mut impl Write,
    ) -> RunResult {
        for &dataset in datasets {
            let rows: u64 = table_counts(manifest, dataset)?
                .into_iter()
                .map(|(_, rows)| rows)
                .sum();
            writeln!(out, "[build] {} done (rows={rows})", dataset.as_str())?;
        }
        Ok(())
    }

    pub(crate) fn verify_datasets(
        &self,
        store: &DataStore,
        datasets: &[Dataset],
        out: &mut impl Write,
    ) -> RunResult {
        if datasets.is_empty() {
            return Ok(());
        }
        verify(
            store,
            datasets,
            VerifyOptions {
                allow_coverage_lag: self.options.allow_coverage_lag,
            },
            out,
        )
    }

    pub(crate) fn run(
        mut self,
        store: &DataStore,
        out: &mut impl Write,
        live_stderr: bool,
    ) -> RunResult {
        if self.only == Some(Dataset::Index) {
            return Ok(());
        }
        let datasets = self.only.as_slice();
        let mut selected = Vec::new();
        let cutoff = self.options.cutoff;
        let cache = RawCache::new(store.raw_dir());
        let raw = cache.root().join("tushare");
        if self.client.is_none() {
            if let Some(dataset) = self.only {
                if !dataset_has_completed_raw(&raw, dataset)? {
                    return Err(format!(
                        "no completed {} cache. {TOKEN_REQUIRED}",
                        dataset.as_str()
                    )
                    .into());
                }
                selected.push(dataset);
            } else {
                let existing = store
                    .manifest_path()
                    .is_file()
                    .then(|| store.read_manifest())
                    .transpose()?;
                for dataset in DATASETS {
                    if dataset_has_completed_raw(&raw, dataset)? {
                        selected.push(dataset);
                    } else if existing
                        .as_ref()
                        .and_then(|m| table_counts(m, dataset).ok())
                        .is_some_and(|counts| counts.iter().any(|(_, rows)| *rows > 0))
                    {
                        return Err(format!(
                            "no completed {} cache. {TOKEN_REQUIRED}",
                            dataset.as_str()
                        )
                        .into());
                    }
                }
            }
        }
        let datasets = if self.client.is_none() {
            selected.as_slice()
        } else if datasets.is_empty() {
            &DATASETS
        } else {
            datasets
        };
        with_audit(
            store,
            self.operation.label(),
            &cutoff.to_string(),
            |audit| {
                let calendar =
                    if self.client.is_some() && datasets.iter().copied().any(needs_calendar) {
                        Some(fetch_calendar(store, &cache, cutoff, audit)?)
                    } else {
                        None
                    };
                for &dataset in datasets {
                    if let Some(client) = &mut self.client {
                        let progress = |p: FetchProgress| {
                            let step = if matches!(dataset, Dataset::Financial | Dataset::Forecast)
                            {
                                5
                            } else {
                                50
                            };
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
                        match dataset {
                            Dataset::Financial => {
                                financial::fetch(client, &cache, self.options, progress)?
                            }
                            Dataset::Forecast => {
                                forecast::fetch(client, &cache, self.options, progress)?
                            }
                            Dataset::IndexWeight => {
                                index_weight::fetch(client, &cache, self.options, progress)?
                            }
                            Dataset::Futures => {
                                futures::fetch(client, &cache, self.options, progress)?
                            }
                            _ => {
                                let calendar = calendar.as_ref().expect("fetch requires calendar");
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
                                    Dataset::Events => events::fetch(
                                        client,
                                        &cache,
                                        calendar,
                                        self.options,
                                        progress,
                                    )?,
                                    Dataset::FundShare => fund_share::fetch(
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
                    }
                    if !matches!(self.operation, Operation::Fetch) {
                        let manifest = match dataset {
                            Dataset::DailyBasic => daily_basic::build(store, cutoff, audit)?,
                            Dataset::Margin => margin::build(store, cutoff, audit)?,
                            Dataset::MoneyFlow => money_flow::build(store, cutoff, audit)?,
                            Dataset::Financial => financial::build(store, cutoff, audit)?,
                            Dataset::Forecast => forecast::build(store, cutoff, audit)?,
                            Dataset::IndexWeight => index_weight::build(store, cutoff, audit)?,
                            Dataset::Events => events::build(store, cutoff, audit)?,
                            Dataset::FundShare => fund_share::build(store, cutoff, audit)?,
                            Dataset::Futures => futures::build(store, cutoff, audit)?,
                            _ => unreachable!(),
                        };
                        let rows: u64 = table_counts(&manifest, dataset)?
                            .into_iter()
                            .map(|(_, rows)| rows)
                            .sum();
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

fn dataset_has_completed_raw(raw: &Path, dataset: Dataset) -> io::Result<bool> {
    for api in raw_endpoints(dataset) {
        if has_completed_raw(&raw.join(api))? {
            return Ok(true);
        }
    }
    Ok(false)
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

pub(crate) fn is_tushare(dataset: Dataset) -> bool {
    DATASETS.contains(&dataset)
}

fn needs_calendar(dataset: Dataset) -> bool {
    matches!(
        dataset,
        Dataset::DailyBasic
            | Dataset::Margin
            | Dataset::MoneyFlow
            | Dataset::Events
            | Dataset::FundShare
    )
}

fn raw_endpoints(dataset: Dataset) -> &'static [&'static str] {
    match dataset {
        Dataset::DailyBasic => &["daily_basic"],
        Dataset::Margin => &["margin_detail"],
        Dataset::MoneyFlow => &["moneyflow"],
        Dataset::Financial => &[
            "income_vip",
            "balancesheet_vip",
            "cashflow_vip",
            "fina_indicator_vip",
        ],
        Dataset::Forecast => &["forecast_vip", "express_vip"],
        Dataset::IndexWeight => &["index_weight"],
        Dataset::Events => &[
            "share_float",
            "stk_holdertrade",
            "repurchase",
            "pledge_stat",
            "stk_holdernumber",
        ],
        Dataset::FundShare => &["fund_share"],
        Dataset::Futures => &["futures"],
        _ => unreachable!(),
    }
}

fn table_counts(
    manifest: &Manifest,
    dataset: Dataset,
) -> Result<Vec<(&'static str, u64)>, StoreError> {
    let tables = &manifest.tables;
    macro_rules! counts {
        ($($table:ident),+ $(,)?) => {
            [$((stringify!($table), tables.$table.as_ref().map(|entry| entry.row_count))),+]
                .into_iter()
                .map(|(name, count)| {
                    count.map(|count| (name, count)).ok_or_else(|| {
                        StoreError::InvariantViolation(format!("{name} missing from manifest"))
                    })
                })
                .collect()
        };
    }
    match dataset {
        Dataset::DailyBasic => counts!(daily_basic),
        Dataset::Margin => counts!(margin_trading),
        Dataset::MoneyFlow => counts!(money_flow),
        Dataset::Financial => counts!(financial_report),
        Dataset::Forecast => counts!(forecast, express),
        Dataset::IndexWeight => counts!(index_weight),
        Dataset::Events => counts!(
            share_float,
            holder_trade,
            repurchase,
            pledge_stat,
            holder_number
        ),
        Dataset::FundShare => counts!(fund_share),
        Dataset::Futures => counts!(future_contract, future_daily_bar, future_dominant),
        _ => unreachable!(),
    }
}

pub(crate) fn verify(
    store: &DataStore,
    datasets: &[Dataset],
    options: VerifyOptions,
    out: &mut impl Write,
) -> RunResult {
    let manifest = store.read_manifest()?;
    let mut names = Vec::new();
    for &dataset in datasets {
        names.extend(table_counts(&manifest, dataset)?);
    }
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
