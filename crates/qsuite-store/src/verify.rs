use crate::*;
use crate::{
    dataset_codec::{PartitionedDataset, SecurityReferences, validate_partitioned_refs},
    phase2::Phase2Table,
    store::{read_dataset_partition, verify_file_integrity},
};
use parquet::{
    arrow::{ArrowSchemaConverter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
};
use qsuite_core::index_registry::{
    CSI300_INDEX_ID, IndexDailySource, broad_index_spec, has_index_constituent_sources,
};
use qsuite_core::*;
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Display,
    path::Path,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableSummary {
    pub name: String,
    pub row_count: u64,
    pub byte_size: u64,
    pub partitions: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VerifyIssue {
    pub rule: String,
    pub table: String,
    pub key: String,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VerifyReport {
    #[serde(serialize_with = "serialize_date")]
    pub latest_trade_date: TradeDate,
    pub tables: Vec<TableSummary>,
    pub issues: Vec<VerifyIssue>,
}

fn serialize_date<S: serde::Serializer>(
    date: &TradeDate,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(date)
}

pub(crate) fn check_physical_layout(path: &Path) -> Result<(), StoreError> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path)?)?;
    let expected = ArrowSchemaConverter::new().convert(reader.schema())?;
    if expected.columns() != reader.parquet_schema().columns() {
        return Err(StoreError::InvariantViolation(
            "physical Parquet columns differ from declared schema".into(),
        ));
    }
    for group in reader.metadata().row_groups() {
        for column in group.columns() {
            if !matches!(column.compression(), Compression::ZSTD(_)) {
                return Err(StoreError::InvariantViolation(format!(
                    "expected ZSTD compression for {}, found {:?}",
                    column.column_path(),
                    column.compression()
                )));
            }
        }
    }
    Ok(())
}

impl VerifyReport {
    pub fn into_checked(self) -> Result<Self, StoreError> {
        if self.issues.is_empty() {
            Ok(self)
        } else {
            Err(StoreError::InvariantViolation(serde_json::to_string(
                &self,
            )?))
        }
    }

    fn issue(&mut self, table: &str, key: impl Display, rule: &str, detail: impl Display) {
        self.issues.push(VerifyIssue {
            table: table.into(),
            key: key.to_string(),
            rule: rule.into(),
            detail: detail.to_string(),
        });
    }

    pub(crate) fn check(&mut self, table: &str, key: &str, result: Result<(), StoreError>) {
        if let Err(e) = result {
            self.issue(table, key, "validation", e);
        }
    }

    pub(crate) fn read<T>(
        &mut self,
        root: &Path,
        name: &str,
        entry: Option<&TableEntry>,
        required: bool,
        decode: impl FnOnce(&Path) -> Result<T, StoreError>,
        len: impl FnOnce(&T) -> usize,
    ) -> Option<T> {
        self.tables.push(TableSummary {
            name: name.into(),
            row_count: entry.map_or(0, |e| e.row_count),
            byte_size: entry.map_or(0, |e| e.byte_size),
            partitions: usize::from(entry.is_some()),
        });
        let Some(entry) = entry else {
            if required {
                self.issue(
                    name,
                    "manifest",
                    "missing_table",
                    "required table is absent",
                );
            }
            return None;
        };
        let path = root.join(&entry.path);
        match check_physical_layout(&path).and_then(|()| decode(&path)) {
            Ok(data) => {
                let count = len(&data) as u64;
                if count != entry.row_count {
                    self.issue(
                        name,
                        &entry.path,
                        "row_count",
                        format_args!("expected {}, found {count}", entry.row_count),
                    );
                }
                Some(data)
            }
            Err(e) => {
                self.issue(name, &entry.path, "parquet", e);
                None
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct VerifyOptions {
    pub allow_coverage_lag: bool,
}

impl DataStore {
    pub fn verify_all(&self) -> Result<VerifyReport, StoreError> {
        self.verify_all_with_options(VerifyOptions::default())
    }

    pub fn verify_all_with_options(
        &self,
        options: VerifyOptions,
    ) -> Result<VerifyReport, StoreError> {
        self.verify_all_report_with_options(options)?.into_checked()
    }

    pub fn verify_all_report(&self) -> Result<VerifyReport, StoreError> {
        self.verify_all_report_with_options(VerifyOptions::default())
    }

    pub fn verify_all_report_with_options(
        &self,
        options: VerifyOptions,
    ) -> Result<VerifyReport, StoreError> {
        self.inspect_snapshot_with_options(&self.verify_manifest_files()?, options)
    }

    pub fn inspect_snapshot(&self, manifest: &Manifest) -> Result<VerifyReport, StoreError> {
        self.inspect_snapshot_with_options(manifest, VerifyOptions::default())
    }

    pub fn verify_minute_bar(&self, options: VerifyOptions) -> Result<VerifyReport, StoreError> {
        let manifest = self.read_manifest()?;
        let table = manifest.tables.minute_bar.as_ref().ok_or_else(|| {
            StoreError::InvariantViolation("minute_bar missing from manifest".into())
        })?;
        for part in &table.partitions {
            verify_file_integrity(self.root(), &part.path, part.byte_size, &part.sha256)?;
        }
        let latest = manifest.latest_trade_date()?;
        let cal = self.read_calendar_from_manifest(&manifest)?;
        let secs = SecurityReferences::new(&self.read_security_from_manifest(&manifest)?);
        let mut report = VerifyReport {
            latest_trade_date: latest,
            tables: vec![TableSummary {
                name: MINUTE_BAR_TABLE_STEM.into(),
                row_count: table.row_count,
                byte_size: table.partitions.iter().map(|p| p.byte_size).sum(),
                partitions: table.partitions.len(),
            }],
            issues: Vec::new(),
        };
        report.check(
            MINUTE_BAR_TABLE_STEM,
            "partitions",
            crate::minute_bar::validate_minute_bar_snapshot(
                self.root(),
                table,
                Some((&cal, &secs)),
                latest,
                options,
            ),
        );
        report.into_checked()
    }

    pub fn verify_intraday_agg_daily(
        &self,
        options: VerifyOptions,
    ) -> Result<VerifyReport, StoreError> {
        let manifest = self.read_manifest()?;
        let table = manifest.tables.intraday_agg_daily.as_ref().ok_or_else(|| {
            StoreError::InvariantViolation("intraday_agg_daily missing from manifest".into())
        })?;
        for part in &table.partitions {
            verify_file_integrity(self.root(), &part.path, part.byte_size, &part.sha256)?;
        }
        let latest = manifest.latest_trade_date()?;
        let cal = self.read_calendar_from_manifest(&manifest)?;
        let secs = SecurityReferences::new(&self.read_security_from_manifest(&manifest)?);
        let mut report = VerifyReport {
            latest_trade_date: latest,
            tables: Vec::new(),
            issues: Vec::new(),
        };
        verify_partitioned_dataset::<IntradayAggDaily>(
            self.root(),
            table,
            Some((&cal, &secs)),
            options,
            &mut report,
        );
        report.into_checked()
    }

    pub(crate) fn inspect_snapshot_with_options(
        &self,
        manifest: &Manifest,
        options: VerifyOptions,
    ) -> Result<VerifyReport, StoreError> {
        let latest = manifest.latest_trade_date()?;
        let mut report = VerifyReport {
            latest_trade_date: latest,
            tables: vec![],
            issues: vec![],
        };
        let t = &manifest.tables;
        let root = self.root();
        // A source-only publish can leave the previous pair in the snapshot
        // for the next incremental build. Never consume it as current data.
        if t.cne5_exposure.is_some() || t.cne5_factor_return.is_some() {
            let stale = t.cne5_exposure.is_some()
                && t.cne5_factor_return.is_some()
                && t.cne5_source.as_ref().is_some_and(|source| {
                    manifest
                        .cne5_source_hash()
                        .is_ok_and(|d| d != source.snapshot_digest)
                });
            if !stale {
                match self.inspect_cne5(manifest) {
                    Ok(tables) => report.tables.extend(tables),
                    Err(error) => report.issue("cne5", "snapshot", "validation", error),
                }
            }
        }
        let cal = report.read(
            root,
            "trading_calendar",
            t.trading_calendar.as_ref(),
            true,
            read_trading_calendar_parquet,
            TradingCalendar::len,
        );
        if let Some(c) = &cal
            && c.last() != latest
        {
            report.issue("trading_calendar", c.last(), "latest_trade_date", latest);
        }
        let securities = report.read(
            root,
            "security_info",
            t.security_info.as_ref(),
            true,
            read_security_info_parquet,
            Vec::len,
        );
        let industry = report.read(
            root,
            "security_industry",
            t.security_industry.as_ref(),
            true,
            read_security_industry_parquet,
            Vec::len,
        );
        if let (Some(rows), Some(s)) = (&industry, &securities) {
            report.check(
                "security_industry",
                "references",
                validate_security_industry_against_refs(rows, s),
            );
        }
        if let Some(entry) = &t.security_ownership {
            let ownership = report.read(
                root,
                SECURITY_OWNERSHIP_TABLE_STEM,
                Some(entry),
                false,
                read_security_ownership_parquet,
                Vec::len,
            );
            if let (Some(rows), Some(s)) = (&ownership, &securities) {
                report.check(
                    SECURITY_OWNERSHIP_TABLE_STEM,
                    "references",
                    validate_security_ownership_against_refs(rows, s, Some(latest)),
                );
            }
        }
        if let Some(entry) = &t.share_capital {
            let shares = report.read(
                root,
                SHARE_CAPITAL_TABLE_STEM,
                Some(entry),
                false,
                read_share_capital_parquet,
                Vec::len,
            );
            if let (Some(rows), Some(s)) = (&shares, &securities) {
                report.check(
                    SHARE_CAPITAL_TABLE_STEM,
                    "references",
                    validate_share_capital_against_refs(rows, s, latest),
                );
            }
        }
        if let Some(entry) = &t.etf_nav {
            let nav = report.read(
                root,
                ETF_NAV_TABLE_STEM,
                Some(entry),
                false,
                read_etf_nav_parquet,
                Vec::len,
            );
            if let (Some(rows), Some(c), Some(s)) = (&nav, &cal, &securities) {
                report.check(
                    ETF_NAV_TABLE_STEM,
                    "references",
                    validate_etf_nav_against_refs(rows, c, s),
                );
            }
        }
        let intraday_securities = securities
            .as_deref()
            .filter(|_| {
                t.has_tushare_tables() || t.minute_bar.is_some() || t.intraday_agg_daily.is_some()
            })
            .map(SecurityReferences::new);
        let daily_refs = cal.as_ref().zip(intraday_securities.as_ref());
        if let Some(table) = &t.daily_basic {
            verify_partitioned_dataset::<DailyBasic>(root, table, daily_refs, options, &mut report);
        }
        if let Some(table) = &t.margin_trading {
            verify_partitioned_dataset::<MarginTrading>(
                root,
                table,
                daily_refs,
                options,
                &mut report,
            );
        }
        if let Some(table) = &t.money_flow {
            verify_partitioned_dataset::<MoneyFlow>(root, table, daily_refs, options, &mut report);
        }
        if let Some(table) = &t.intraday_agg_daily {
            verify_partitioned_dataset::<IntradayAggDaily>(
                root,
                table,
                daily_refs,
                options,
                &mut report,
            );
        }
        if let Some(table) = &t.minute_bar {
            report.tables.push(TableSummary {
                name: MINUTE_BAR_TABLE_STEM.into(),
                row_count: table.row_count,
                byte_size: table.partitions.iter().map(|p| p.byte_size).sum(),
                partitions: table.partitions.len(),
            });
            report.check(
                MINUTE_BAR_TABLE_STEM,
                "partitions",
                crate::minute_bar::validate_minute_bar_snapshot(
                    root,
                    table,
                    daily_refs,
                    report.latest_trade_date,
                    options,
                ),
            );
        }
        let tushare_securities = intraday_securities.as_ref();
        if let Some(entry) = &t.financial_report {
            let financial = report.read(
                root,
                FINANCIAL_REPORT_TABLE_STEM,
                Some(entry),
                false,
                read_financial_report_parquet,
                Vec::len,
            );
            if let (Some(rows), Some(refs)) = (&financial, tushare_securities) {
                report.check(
                    FINANCIAL_REPORT_TABLE_STEM,
                    "references",
                    validate_financial_refs(rows, refs, latest),
                );
            }
        }
        let (phase2, weights) = inspect_phase2(root, t, daily_refs, latest, options);
        report.tables.extend(phase2.tables);
        report.issues.extend(phase2.issues);

        crate::futures::verify_futures(root, t, cal.as_ref(), latest, options, &mut report);

        let index_required = t.index_daily_bar.is_some()
            || securities.iter().flatten().any(|s| {
                s.security_type == SecurityType::Index
                    && s.list_date <= latest
                    && broad_index_spec(s.security_id)
                        .is_none_or(|spec| spec.daily_source != IndexDailySource::Tushare)
            });
        let bars = report.read(
            root,
            "index_daily_bar",
            t.index_daily_bar.as_ref(),
            index_required,
            read_index_daily_bar_parquet,
            Vec::len,
        );
        let constituents_required = securities.iter().flatten().any(|s| {
            s.security_type == SecurityType::Index
                && s.list_date <= latest
                && (has_index_constituent_sources(s.security_id)
                    || broad_index_spec(s.security_id).is_none())
        });
        let members = report.read(
            root,
            "index_constituent",
            t.index_constituent.as_ref(),
            constituents_required,
            read_index_constituent_parquet,
            Vec::len,
        );
        let actions = report.read(
            root,
            "corporate_action",
            t.corporate_action.as_ref(),
            true,
            read_corporate_action_parquet,
            Vec::len,
        );
        if let (Some(c), Some(s)) = (&cal, &securities) {
            if let Some(entry) = &t.index_info
                && let Some(info) = report.read(
                    root,
                    INDEX_INFO_TABLE_STEM,
                    Some(entry),
                    false,
                    read_index_info_parquet,
                    Vec::len,
                )
            {
                let actual = members.as_deref().unwrap_or_default();
                if info != index_metadata(s, bars.as_deref().unwrap_or_default(), actual) {
                    report.issue(
                        INDEX_INFO_TABLE_STEM,
                        "coverage",
                        "references",
                        "metadata differs from snapshot",
                    );
                }
                if derive_members(c, s, actual, &weights) != actual {
                    report.issue(
                        INDEX_CONSTITUENT_TABLE_STEM,
                        "derived",
                        "references",
                        "derived intervals differ from snapshot",
                    );
                }
            }
            if let Some(rows) = bars {
                report.check(
                    "index_daily_bar",
                    "references",
                    validate_index_daily_bars_against_refs(&rows, c, s),
                );
            }
            if let Some(rows) = members {
                verify_constituent_counts(c, s, &rows, &mut report)?;
                report.check(
                    "index_constituent",
                    "references",
                    validate_index_constituents_against_refs(&rows, c, s),
                );
            }
            if let Some(rows) = &actions {
                report.check(
                    "corporate_action",
                    "references",
                    validate_corporate_actions_against_refs(rows, c, s),
                );
            }
        }
        let daily = t.daily_bar.as_ref();
        report.tables.push(TableSummary {
            name: "daily_bar".into(),
            row_count: daily.map_or(0, |d| d.row_count),
            byte_size: daily
                .into_iter()
                .flat_map(|d| &d.partitions)
                .map(|p| p.byte_size)
                .sum(),
            partitions: daily.map_or(0, |d| d.partitions.len()),
        });
        match crate::store::daily_manifest(manifest) {
            Err(e) => report.issue("daily_bar", "manifest", "partition_metadata", e),
            Ok(daily) => verify_partitions(
                root,
                daily,
                cal.as_ref(),
                securities.as_deref(),
                actions,
                &mut report,
            )?,
        }
        Ok(report)
    }
}

pub(crate) fn inspect_phase2(
    root: &Path,
    tables: &ManifestTables,
    refs: Option<(&TradingCalendar, &SecurityReferences)>,
    latest: TradeDate,
    options: VerifyOptions,
) -> (VerifyReport, Vec<IndexWeight>) {
    let mut report = VerifyReport {
        latest_trade_date: latest,
        tables: vec![],
        issues: vec![],
    };
    verify_phase2_table::<Forecast>(root, tables.forecast.as_ref(), refs, &mut report);
    verify_phase2_table::<Express>(root, tables.express.as_ref(), refs, &mut report);
    let weights =
        verify_phase2_table::<IndexWeight>(root, tables.index_weight.as_ref(), refs, &mut report);
    verify_phase2_table::<ShareFloat>(root, tables.share_float.as_ref(), refs, &mut report);
    verify_phase2_table::<HolderTrade>(root, tables.holder_trade.as_ref(), refs, &mut report);
    verify_phase2_table::<Repurchase>(root, tables.repurchase.as_ref(), refs, &mut report);
    verify_phase2_table::<HolderNumber>(root, tables.holder_number.as_ref(), refs, &mut report);
    if let Some(table) = &tables.pledge_stat {
        verify_partitioned_dataset::<PledgeStat>(root, table, refs, options, &mut report);
    }
    if let Some(table) = &tables.fund_share {
        verify_partitioned_dataset::<FundShare>(root, table, refs, options, &mut report);
    }
    (report, weights)
}

fn verify_phase2_table<T: Phase2Table>(
    root: &Path,
    entry: Option<&TableEntry>,
    refs: Option<(&TradingCalendar, &SecurityReferences)>,
    report: &mut VerifyReport,
) -> Vec<T> {
    let Some(entry) = entry else {
        return Vec::new();
    };
    let rows = report.read(root, T::NAME, Some(entry), false, T::read, Vec::len);
    if let (Some(rows), Some((calendar, securities))) = (&rows, refs) {
        report.check(
            T::NAME,
            "references",
            T::validate_refs(rows, calendar, securities, report.latest_trade_date),
        );
    }
    rows.unwrap_or_default()
}

fn verify_partitioned_dataset<T: PartitionedDataset>(
    root: &Path,
    table: &PartitionedTableManifest,
    refs: Option<(&TradingCalendar, &SecurityReferences)>,
    options: VerifyOptions,
    report: &mut VerifyReport,
) {
    report.tables.push(TableSummary {
        name: T::NAME.into(),
        row_count: table.row_count,
        byte_size: table.partitions.iter().map(|p| p.byte_size).sum(),
        partitions: table.partitions.len(),
    });
    report.check(
        T::NAME,
        "partitions",
        validate_partitioned_snapshot::<T>(root, table, refs, report.latest_trade_date, options),
    );
}

pub(crate) fn validate_partitioned_snapshot<T: PartitionedDataset>(
    root: &Path,
    table: &PartitionedTableManifest,
    refs: Option<(&TradingCalendar, &SecurityReferences)>,
    snapshot_latest: TradeDate,
    options: VerifyOptions,
) -> Result<(), StoreError> {
    table.validate_partitions(T::NAME)?;
    let mut latest = None;
    let mut covered = HashSet::new();
    let coverage_start = T::START_DATE.filter(|_| !options.allow_coverage_lag);
    for part in &table.partitions {
        check_physical_layout(&root.join(&part.path))?;
        let rows = read_dataset_partition::<T>(root, part)?;
        if let Some((calendar, securities)) = refs {
            validate_partitioned_refs(&rows, calendar, securities, snapshot_latest)?;
        }
        let dates = rows.iter().map(|row| row.key().1);
        if coverage_start.is_some() {
            covered.extend(dates.clone());
        }
        latest = latest.max(dates.max());
    }
    table.validate_latest(T::NAME, latest)?;
    if let (Some((year, month, day)), Some((calendar, _))) = (coverage_start, refs) {
        let start = TradeDate::from_ymd(year, month, day)?;
        validate_daily_date_coverage::<T>(calendar, start, &covered, latest)?;
    }
    Ok(())
}

fn validate_daily_date_coverage<T: PartitionedDataset>(
    calendar: &TradingCalendar,
    start: TradeDate,
    covered: &HashSet<TradeDate>,
    latest: Option<TradeDate>,
) -> Result<(), StoreError> {
    let expected: Vec<TradeDate> = calendar
        .dates()
        .iter()
        .copied()
        .filter(|&date| date >= start)
        .collect();
    if expected.is_empty() {
        return Ok(());
    }
    let Some(latest) = latest else {
        if expected.len() > T::MAX_LAG_TRADE_DAYS {
            return Err(StoreError::InvariantViolation(format!(
                "{} has no rows for {} expected trading dates starting at {}",
                T::NAME,
                expected.len(),
                expected[0],
            )));
        }
        return Ok(());
    };
    let tail_lag = expected.iter().filter(|&&date| date > latest).count();
    if tail_lag > T::MAX_LAG_TRADE_DAYS {
        return Err(StoreError::InvariantViolation(format!(
            "{} latest_trade_date {latest} lags calendar by {tail_lag} trading days (max allowed {})",
            T::NAME,
            T::MAX_LAG_TRADE_DAYS,
        )));
    }
    let mut missing_count = 0usize;
    let mut first_missing = None;
    for date in expected.into_iter().filter(|&date| date <= latest) {
        if !covered.contains(&date) {
            if first_missing.is_none() {
                first_missing = Some(date);
            }
            missing_count += 1;
        }
    }
    if let Some(first) = first_missing {
        return Err(StoreError::InvariantViolation(format!(
            "{} is missing {missing_count} trading date(s) within coverage window (first missing: {first})",
            T::NAME,
        )));
    }
    Ok(())
}

fn verify_constituent_counts(
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
    members: &[IndexConstituent],
    report: &mut VerifyReport,
) -> Result<(), StoreError> {
    let index: SecurityId = CSI300_INDEX_ID.parse()?;
    let mut changes = HashMap::<TradeDate, i64>::new();
    let mut first = None;
    for r in members.iter().filter(|r| r.index_id == index) {
        first = Some(first.map_or(r.in_date, |d: TradeDate| d.min(r.in_date)));
        *changes.entry(r.in_date).or_default() += 1;
        if let Some(end) = r.out_date {
            *changes.entry(end).or_default() -= 1;
        }
    }
    let Some(first) = first else { return Ok(()) };
    let stocks = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .count();
    let mut count = 0;
    for date in calendar.dates().iter().filter(|d| **d >= first) {
        count += changes.get(date).copied().unwrap_or(0);
        if let Some(sources) = match (stocks, date.to_ymd()) {
            (300.., (2009, 12, 29..=31)) => Some(
                "https://fund.sohu.com/20091222/n269111352.shtml https://www.szse.cn/disclosure/notice/general/t20100106_500337.html",
            ),
            (300.., (2015, 5, 20)) => Some(
                "https://finance.people.com.cn/stock/n/2015/0520/c67815-27028827.html https://ycgr.fcsc.com/forum/post/p.5.117831680159482",
            ),
            _ => None,
        } {
            if count != 298 {
                report.issue(
                    "index_constituent",
                    format_args!("{index} {date}"),
                    "constituent_count",
                    format_args!("expected exactly 298 active constituents, found {count}; sources: {sources}"),
                );
            }
            continue;
        }
        if count > 300 || (stocks >= 300 && count < 299) {
            report.issue(
                "index_constituent",
                format_args!("{index} {date}"),
                "constituent_count",
                format_args!("expected 299..=300 active constituents, found {count}"),
            );
        }
    }
    Ok(())
}

struct History<'a> {
    sec: &'a SecurityInfo,
    remaining: &'a [TradeDate],
    previous: Option<Decimal>,
    previous_unreadable: bool,
    factor: Decimal,
}

impl History<'_> {
    fn missing(&mut self, count: usize, report: &mut VerifyReport) {
        if count == 0 {
            return;
        }
        let (missing, rest) = self.remaining.split_at(count);
        report.issue(
            "daily_bar",
            format_args!("{} {}", self.sec.security_id, missing[0]),
            "missing_bar",
            format_args!(
                "{count} missing trading days through {}",
                missing[count - 1]
            ),
        );
        self.remaining = rest;
    }
}

fn verify_partitions(
    root: &Path,
    daily: &DailyBarManifest,
    calendar: Option<&TradingCalendar>,
    securities: Option<&[SecurityInfo]>,
    actions: Option<Vec<CorporateAction>>,
    report: &mut VerifyReport,
) -> Result<(), StoreError> {
    let dates = calendar.map_or(&[][..], TradingCalendar::dates);
    let mut histories = BTreeMap::new();
    for sec in securities
        .into_iter()
        .flatten()
        .filter(|s| s.security_type != SecurityType::Index)
    {
        let start = dates.partition_point(|d| *d < sec.list_date);
        let end = dates.partition_point(|d| sec.delist_date.is_none_or(|end| *d < end));
        histories.insert(
            sec.security_id,
            History {
                sec,
                remaining: &dates[start..end],
                previous: None,
                previous_unreadable: false,
                factor: Decimal::ONE,
            },
        );
    }
    let actions_readable = actions.is_some();
    let mut actions: BTreeMap<_, _> = actions
        .into_iter()
        .flatten()
        .map(|a| ((a.security_id, a.ex_date), a))
        .collect();
    let reverse_start = TradeDate::from_ymd(1996, 12, 16)?;
    for p in &daily.partitions {
        let path = root.join(&p.path);
        let rows = match check_physical_layout(&path).and_then(|()| read_daily_bar_parquet(&path)) {
            Ok(rows) => rows,
            Err(e) => {
                report.issue("daily_bar", &p.path, "parquet", e);
                // File-level failure leaves this year's coverage and final close unknown.
                for h in histories.values_mut() {
                    h.missing(h.remaining.partition_point(|d| d.year() < p.year), report);
                    let count = h.remaining.partition_point(|d| d.year() == p.year);
                    if count > 0 {
                        h.remaining = &h.remaining[count..];
                        h.previous = None;
                        h.previous_unreadable = true;
                    }
                }
                actions.retain(|(id, d), a| {
                    if d.year() != p.year {
                        return true;
                    }
                    if let Some(h) = histories.get_mut(id) {
                        h.factor = a.cum_adj_factor;
                    }
                    false
                });
                continue;
            }
        };
        if rows.len() as u64 != p.row_count {
            report.issue(
                "daily_bar",
                &p.path,
                "row_count",
                format_args!("expected {}, found {}", p.row_count, rows.len()),
            );
        }
        for b in rows {
            let id = b.security_id;
            let date = b.trade_date;
            let key = format_args!("{id} {date}");
            if date.year() != p.year {
                report.issue("daily_bar", key, "partition_year", &p.path);
            }
            if calendar.is_none() || securities.is_none() {
                continue;
            }
            let Some(h) = histories.get_mut(&id) else {
                report.issue(
                    "daily_bar",
                    key,
                    "security_type",
                    "expected a listed stock or ETF",
                );
                continue;
            };
            if h.remaining.first().is_some_and(|first| *first < date) {
                h.missing(h.remaining.partition_point(|d| *d < date), report);
            }
            if h.remaining.first() == Some(&date) {
                h.remaining = &h.remaining[1..];
            } else {
                report.issue(
                    "daily_bar",
                    key,
                    "unexpected_bar",
                    "outside listed trading days",
                );
            }
            let tick = h.sec.tick_size.expect("validated tradable security");
            if let Err(e) = crate::market::validate_tick_alignment(&b, tick) {
                report.issue("daily_bar", key, "tick_alignment", e);
            }
            if b.trade_status == TradeStatus::Trading && b.volume > 0 && !vwap_in_range(&b, tick)? {
                report.issue(
                    "daily_bar",
                    key,
                    "vwap_range",
                    format_args!(
                        "amount {} inconsistent with volume {} and [{}, {}]",
                        b.amount, b.volume, b.low, b.high
                    ),
                );
            }
            if b.has_price_limit {
                if date < reverse_start {
                    report.issue(
                        "daily_bar",
                        key,
                        "price_limit_rule",
                        "price limit enabled before 1996-12-16",
                    );
                } else if !limits_match(&b, h.sec, tick)? {
                    report.issue(
                        "daily_bar",
                        key,
                        "price_limit_rule",
                        format_args!(
                            "limits [{}, {}] do not match regime for pre_close {}",
                            b.limit_down, b.limit_up, b.pre_close
                        ),
                    );
                }
            }
            if let Some(reset) = ExchangeReferencePriceReset::for_day(id, date) {
                let has_action = actions.remove(&(id, date)).is_some();
                if actions_readable
                    && !h.previous_unreadable
                    && let Err(e) = reset.check(h.previous, b.pre_close, b.trade_status, has_action)
                {
                    report.issue("daily_bar", key, ExchangeReferencePriceReset::RULE, e);
                }
                h.previous = Some(b.close);
                h.previous_unreadable = false;
                continue;
            }
            match (actions.remove(&(id, date)), h.previous) {
                (Some(a), Some(prev)) => {
                    if b.trade_status == TradeStatus::Trading
                        && a.check_reference_price(prev, b.pre_close, h.sec.security_type, tick)
                            .is_none()
                    {
                        report.issue(
                            "corporate_action",
                            key,
                            "reference_price",
                            format_args!(
                                "pre_close {} inconsistent with {} action (prev {prev})",
                                b.pre_close, a.action_kind
                            ),
                        );
                    }
                    match a.next_cum_adj_factor(h.factor, prev, b.pre_close) {
                        Ok(expected) => {
                            if a.cum_adj_factor != expected {
                                report.issue(
                                    "corporate_action",
                                    key,
                                    "cum_adj_factor",
                                    format_args!("expected {expected}, found {}", a.cum_adj_factor),
                                );
                            }
                            h.factor = expected;
                        }
                        Err(e) => report.issue("corporate_action", key, "cum_adj_factor", e),
                    }
                }
                (Some(a), None) if h.previous_unreadable => h.factor = a.cum_adj_factor,
                (Some(_), None) => report.issue(
                    "corporate_action",
                    key,
                    "previous_bar",
                    "missing preceding daily bar",
                ),
                (None, Some(prev))
                    if actions_readable
                        && date >= reverse_start
                        && b.trade_status == TradeStatus::Trading
                        && (b.pre_close - prev).abs() >= tick =>
                {
                    report.issue(
                        "daily_bar",
                        key,
                        "unregistered_gap",
                        format_args!("previous close {prev}, pre_close {}", b.pre_close),
                    )
                }
                _ => {}
            }
            h.previous = Some(b.close);
            h.previous_unreadable = false;
        }
    }
    for mut h in histories.into_values() {
        h.missing(h.remaining.len(), report);
    }
    if calendar.is_none() || securities.is_none() {
        return Ok(());
    }
    for ((id, date), _) in actions {
        report.issue(
            "corporate_action",
            format_args!("{id} {date}"),
            "missing_bar",
            "missing ex-date daily bar",
        );
    }
    Ok(())
}

fn vwap_in_range(b: &DailyBar, tick: Decimal) -> Result<bool, StoreError> {
    let ymd = b.trade_date.to_ymd();
    let (low_mul, high_mul) = if ymd < (1995, 1, 1) {
        (980, 1020)
    } else {
        (995, 1005)
    };
    let amount = i128::from(to_scaled_i64(b.amount, PRICE_SCALE)?) * 1000;
    let low = i128::from(to_scaled_i64(b.low, PRICE_SCALE)?) * low_mul;
    let high = i128::from(to_scaled_i64(b.high, PRICE_SCALE)?) * high_mul;
    let tick = i128::from(to_scaled_i64(tick, PRICE_SCALE)?) * 1000;
    let amt_tol = if ymd < (1995, 1, 1) {
        10_000_000_000_i128
    } else {
        10_000_000_i128
    };
    let vol_tol = if ymd < (1996, 12, 16) && b.volume % 100 == 0 {
        50_i128
    } else if ymd < (1995, 1, 1) && b.volume % 10 == 0 {
        5_i128
    } else {
        0_i128
    };
    let lo_amt = (amount - amt_tol).max(0);
    let hi_amt = amount + amt_tol;
    let hi_vol = i128::from(b.volume) + vol_tol;
    let lo_vol = (i128::from(b.volume) - vol_tol).max(1);
    let floor_lo = lo_amt.div_euclid(hi_vol);
    let ceil_hi = hi_amt.div_euclid(lo_vol) + i128::from(hi_amt.rem_euclid(lo_vol) != 0);
    Ok(ceil_hi >= (low - tick).max(0) && floor_lo <= high + tick)
}

fn limits_match(b: &DailyBar, sec: &SecurityInfo, tick: Decimal) -> Result<bool, StoreError> {
    let date = b.trade_date.to_ymd();
    let percentages: &[i64] = match sec.board {
        Board::Star => &[20],
        Board::ChiNext if date >= (2020, 8, 24) => &[20],
        Board::Main | Board::ChiNext if b.risk_status == RiskStatus::St && date < (2026, 7, 6) => {
            &[5]
        }
        Board::Main | Board::ChiNext
            if b.risk_status == RiskStatus::Normal && date >= (2007, 1, 8) =>
        {
            &[10, 5]
        }
        Board::Main | Board::ChiNext => &[10],
        Board::Etf => &[10, 20],
        Board::Index => &[],
    };
    for &pct in percentages {
        let pct = Decimal::new(pct, 2);
        let up = round_to_tick_half_up(b.pre_close * (Decimal::ONE + pct), tick)?.normalize();
        let down = round_to_tick_half_up(b.pre_close * (Decimal::ONE - pct), tick)?.normalize();
        if (b.limit_up == up && b.limit_down == down)
            || (sec.exchange == Exchange::Szse
                && date < (2002, 1, 1)
                && b.limit_up >= up
                && b.limit_up <= up * Decimal::new(102, 2)
                && b.limit_down <= down
                && b.limit_down >= down * Decimal::new(98, 2))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csi300_historical_gaps_require_exactly_298_members() {
        let dates = [
            "2006-04-21",
            "2009-12-28",
            "2009-12-29",
            "2009-12-30",
            "2009-12-31",
            "2010-01-04",
            "2015-05-19",
            "2015-05-20",
            "2015-05-21",
            "2015-05-22",
        ];
        let index = "000300.SH".parse().unwrap();
        for (position, day) in dates.into_iter().enumerate() {
            let date: TradeDate = day.parse().unwrap();
            let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, date]).unwrap();
            let securities: Vec<_> = (600000..600301)
                .map(|code| {
                    SecurityInfo::stock(
                        format!("{code}.SH").parse().unwrap(),
                        Board::Main,
                        "fixture",
                        CALENDAR_START_DATE,
                        None,
                    )
                    .unwrap()
                })
                .collect();
            for (stock_count, count) in [
                (301, 297),
                (300, 298),
                (301, 299),
                (301, 300),
                (301, 301),
                (299, 297),
            ] {
                let members: Vec<_> = securities[..count]
                    .iter()
                    .map(|sec| IndexConstituent::new(index, sec.security_id, date, None).unwrap())
                    .collect();
                let mut report = VerifyReport {
                    latest_trade_date: date,
                    tables: Vec::new(),
                    issues: Vec::new(),
                };
                verify_constituent_counts(
                    &calendar,
                    &securities[..stock_count],
                    &members,
                    &mut report,
                )
                .unwrap();
                let expected = if stock_count < 300 {
                    true
                } else if matches!(position, 2..=4 | 7) {
                    count == 298
                } else {
                    (299..=300).contains(&count)
                };
                assert_eq!(
                    report.issues.is_empty(),
                    expected,
                    "{day}, {count}: {report:?}"
                );
            }
        }
    }

    #[test]
    fn vwap_tolerates_integer_yuan_rounding() {
        let price = Decimal::new(949, 3);
        let mut bar = DailyBar {
            security_id: "510300.SH".parse().unwrap(),
            trade_date: "2025-06-02".parse().unwrap(),
            pre_close: price,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: 100,
            amount: 94.into(),
            trade_status: TradeStatus::Trading,
            risk_status: RiskStatus::Normal,
            has_price_limit: false,
            limit_up: Decimal::ZERO,
            limit_down: Decimal::ZERO,
        };
        assert!(vwap_in_range(&bar, Decimal::new(1, 3)).unwrap());
        bar.low = Decimal::new(591, 2);
        bar.high = bar.low;
        bar.volume = 221_100;
        bar.amount = 1_242_582.into();
        assert!(!vwap_in_range(&bar, Decimal::new(1, 2)).unwrap());
    }
    #[test]
    fn vwap_uses_historical_reporting_precision() {
        let price = Decimal::from(10);
        let tick = Decimal::new(1, 2);
        let mut bar = DailyBar {
            security_id: "600601.SH".parse().unwrap(),
            trade_date: "1994-12-30".parse().unwrap(),
            pre_close: price,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: 1000,
            amount: 8700.into(),
            trade_status: TradeStatus::Trading,
            risk_status: RiskStatus::Normal,
            has_price_limit: false,
            limit_up: Decimal::ZERO,
            limit_down: Decimal::ZERO,
        };
        assert!(vwap_in_range(&bar, tick).unwrap());
        bar.volume = 1001;
        assert!(!vwap_in_range(&bar, tick).unwrap());

        bar.volume = 110;
        bar.amount = 50.into();
        assert!(vwap_in_range(&bar, tick).unwrap());
        bar.volume = 111;
        assert!(!vwap_in_range(&bar, tick).unwrap());

        bar.volume = 1000;
        bar.amount = 8700.into();
        bar.trade_date = "1995-01-03".parse().unwrap();
        assert!(!vwap_in_range(&bar, tick).unwrap());

        bar.amount = 9600.into();
        bar.trade_date = "1996-12-13".parse().unwrap();
        assert!(vwap_in_range(&bar, tick).unwrap());
        bar.trade_date = "1996-12-16".parse().unwrap();
        assert!(!vwap_in_range(&bar, tick).unwrap());

        bar.amount = 9939.into();
        assert!(vwap_in_range(&bar, tick).unwrap());
        bar.amount = 9938.into();
        assert!(!vwap_in_range(&bar, tick).unwrap());

        bar.volume = 100_001;
        for date in ["1992-05-27", "1993-09-09"] {
            bar.trade_date = date.parse().unwrap();
            for (amount, in_range) in [
                (978_009, false),
                (978_010, true),
                (1_022_010, true),
                (1_022_011, false),
            ] {
                bar.amount = amount.into();
                assert_eq!(
                    vwap_in_range(&bar, tick).unwrap(),
                    in_range,
                    "{date} {amount}"
                );
            }
        }

        bar.trade_date = "1995-01-03".parse().unwrap();
        for (amount, in_range) in [
            (994_008, false),
            (994_009, true),
            (1_006_011, true),
            (1_006_012, false),
        ] {
            bar.amount = amount.into();
            assert_eq!(vwap_in_range(&bar, tick).unwrap(), in_range, "{amount}");
        }
    }
}
