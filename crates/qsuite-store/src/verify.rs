use crate::*;
use parquet::{
    arrow::{ArrowSchemaConverter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
};
use qsuite_core::*;
use serde::Serialize;
use std::{collections::BTreeMap, fmt::Display, path::Path};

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

fn check_physical_layout(path: &Path) -> Result<(), StoreError> {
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
    pub(crate) fn into_checked(self) -> Result<Self, StoreError> {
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

    fn check(&mut self, table: &str, key: &str, result: Result<(), StoreError>) {
        if let Err(e) = result {
            self.issue(table, key, "validation", e);
        }
    }

    fn read<T>(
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

impl DataStore {
    pub fn verify_all(&self) -> Result<VerifyReport, StoreError> {
        self.verify_all_report()?.into_checked()
    }

    pub fn verify_all_report(&self) -> Result<VerifyReport, StoreError> {
        self.inspect_snapshot(&self.verify_manifest_files()?)
    }

    pub(crate) fn inspect_snapshot(&self, manifest: &Manifest) -> Result<VerifyReport, StoreError> {
        let latest = manifest.latest_trade_date()?;
        let mut report = VerifyReport {
            latest_trade_date: latest,
            tables: vec![],
            issues: vec![],
        };
        let t = &manifest.tables;
        let root = self.root();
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
        let index_required = t.index_daily_bar.is_some()
            || t.index_constituent.is_some()
            || securities
                .iter()
                .flatten()
                .any(|s| s.security_type == SecurityType::Index && s.list_date <= latest);
        let bars = report.read(
            root,
            "index_daily_bar",
            t.index_daily_bar.as_ref(),
            index_required,
            read_index_daily_bar_parquet,
            Vec::len,
        );
        let members = report.read(
            root,
            "index_constituent",
            t.index_constituent.as_ref(),
            index_required,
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
            if let Some(rows) = bars {
                report.check(
                    "index_daily_bar",
                    "references",
                    validate_index_daily_bars_against_refs(&rows, c, s),
                );
            }
            if let Some(rows) = members {
                report.check(
                    "index_constituent",
                    "references",
                    validate_index_constituents_against_refs(&rows, c, s),
                );
                for r in rows {
                    if let Some(end) = r.out_date
                        && !c.contains(end)
                    {
                        report.issue(
                            "index_constituent",
                            format_args!("{} {} {end}", r.index_id, r.security_id),
                            "out_date",
                            "outside trading calendar",
                        );
                    }
                }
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
            match (actions.remove(&(id, date)), h.previous) {
                (Some(a), Some(prev)) => {
                    if b.trade_status == TradeStatus::Trading {
                        let (low, high) = reference_range(&a, prev, h.sec.security_type, tick);
                        if b.pre_close < low || b.pre_close > high {
                            report.issue(
                                "corporate_action",
                                key,
                                "reference_price",
                                format_args!("{} outside [{low}, {high}]", b.pre_close),
                            );
                        }
                    }
                    match mul_div_round_half_up(h.factor, prev, b.pre_close, ADJ_FACTOR_SCALE) {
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

fn reference_range(
    a: &CorporateAction,
    previous: Decimal,
    kind: SecurityType,
    tick: Decimal,
) -> (Decimal, Decimal) {
    let cash = a.cash_dividend_per_unit;
    let multiplier = a.share_multiplier;
    let full = (previous - cash) / multiplier;
    let alpha = Decimal::new(90, 2);
    let denominator = Decimal::ONE + (multiplier - Decimal::ONE) * alpha;
    let reduced = if kind == SecurityType::Stock && denominator > Decimal::ZERO {
        (previous - cash * alpha) / denominator
    } else {
        full
    };
    let tolerance = if a.ex_date.year() < 1995 {
        Decimal::new(5, 2)
    } else {
        tick
    };
    (full.min(reduced) - tolerance, full.max(reduced) + tolerance)
}
