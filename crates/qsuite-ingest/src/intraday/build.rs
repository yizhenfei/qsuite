use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use qsuite_core::{
    Exchange, INTRADAY_AGG_START_DATE, IntradayAggDaily, MINUTE_BAR_START_DATE, MinuteBar,
    SecurityId, TradeDate,
};
use qsuite_store::{
    DataStore, MinuteBarParquetWriter, MonthPartition, StoreError, read_minute_bar_parquet,
};

use crate::intraday::aggregate::aggregate_day;
use crate::intraday::sources::{
    BAOSTOCK_5M_RAW_SUBDIR, CRYUSHIO_RAW_SUBDIR, EASTMONEY_RAW_SUBDIR, IntradayFetchOptions,
    IntradaySource, NEIGEZHU_RAW_SUBDIR, cryushio_min_date, eligible_stocks, neigezhu_max_date,
    parse_cryushio_parquet, parse_neigezhu_parquet, read_local_override_for_month,
};
use crate::{AuditLog, IngestError};

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct MinuteBarBuildReport {
    pub partitions_written: usize,
    pub partitions_reused: usize,
    pub total_rows: u64,
    pub latest_trade_date: Option<TradeDate>,
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct IntradayAggBuildReport {
    pub years_written: usize,
    pub years_reused: usize,
    pub total_rows: u64,
    pub latest_trade_date: Option<TradeDate>,
}

fn month_range(start: TradeDate, end: TradeDate) -> Vec<(i32, u8)> {
    let mut out = Vec::new();
    let mut y = start.year();
    let mut m = start.month();
    while (y, m) <= (end.year(), end.month()) {
        out.push((y, m));
        if m == 12 {
            y += 1;
            m = 1;
        } else {
            m += 1;
        }
    }
    out
}

fn day_parquet_files_for_month(
    dir: &Path,
    year: i32,
    month: u8,
) -> Result<Vec<std::path::PathBuf>, IngestError> {
    let year_dir = dir.join(format!("{year:04}"));
    if !year_dir.is_dir() {
        return Ok(Vec::new());
    }
    let prefix = format!("{year:04}-{month:02}-");
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(&year_dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(&prefix) && name.ends_with(".parquet") {
            paths.push(entry.path());
        }
    }
    paths.sort();
    Ok(paths)
}

fn insert_if_higher_priority(
    days: &mut BTreeMap<(SecurityId, TradeDate), (IntradaySource, Vec<MinuteBar>)>,
    source: IntradaySource,
    bars: Vec<MinuteBar>,
    cutoff_date: TradeDate,
    calendar_set: &BTreeSet<TradeDate>,
    eligible_set: &BTreeSet<SecurityId>,
) {
    let mut grouped: BTreeMap<(SecurityId, TradeDate), Vec<MinuteBar>> = BTreeMap::new();
    for bar in bars {
        if bar.trade_date > cutoff_date
            || !calendar_set.contains(&bar.trade_date)
            || !eligible_set.contains(&bar.security_id)
        {
            continue;
        }
        grouped
            .entry((bar.security_id, bar.trade_date))
            .or_default()
            .push(bar);
    }
    for (key, mut day_bars) in grouped {
        let replace = match days.get(&key) {
            None => true,
            Some((existing, _)) => source < *existing,
        };
        if replace {
            day_bars.sort_by_key(|b| b.bar_time);
            day_bars.dedup_by_key(|b| b.bar_time);
            days.insert(key, (source, day_bars));
        }
    }
}

/// Builds and atomically publishes canonical fixed-point `minute_bar` monthly Parquet partitions
/// purely offline from `<data_root>/raw/intraday/` (and optional local override directories).
///
/// Priority per `(security_id, trade_date)` is strictly:
/// `local_1m > neigezhu_1m (<=2026-08-06) > cryushio_1m (>=2026-08-07) > eastmoney_1m > local_5m > baostock_5m`.
pub fn build_minute_bar(
    store: &DataStore,
    options: &IntradayFetchOptions,
    cutoff_date: TradeDate,
    force: bool,
    _audit: &mut AuditLog,
) -> Result<MinuteBarBuildReport, IngestError> {
    let calendar = store.read_trading_calendar()?;
    let securities = store.read_security_info()?;
    let manifest_prev = store.read_manifest()?;
    let start_date = TradeDate::from_ymd(
        MINUTE_BAR_START_DATE.0,
        MINUTE_BAR_START_DATE.1,
        MINUTE_BAR_START_DATE.2,
    )?;
    let effective_cutoff = cutoff_date.min(calendar.last());
    if effective_cutoff < start_date {
        return Ok(MinuteBarBuildReport::default());
    }

    let cal_set: BTreeSet<TradeDate> = calendar
        .dates()
        .iter()
        .copied()
        .filter(|&d| d >= start_date && d <= effective_cutoff)
        .collect();
    let stocks = eligible_stocks(&securities, effective_cutoff);
    let eligible_set: BTreeSet<SecurityId> = stocks.iter().map(|s| s.security_id).collect();
    let has_local_overrides = options.local_1m_dir.is_some() || options.local_5m_dir.is_some();

    let prev_table = manifest_prev.tables.minute_bar.as_ref();
    let prev_latest: Option<TradeDate> = prev_table
        .and_then(|t| t.latest_trade_date.as_deref())
        .and_then(|s| s.parse().ok());
    let prev_parts: BTreeMap<(i32, u8), MonthPartition> = prev_table
        .into_iter()
        .flat_map(|t| t.partitions.iter().cloned())
        .map(|p| ((p.year, p.month), p))
        .collect();

    let raw_root = store.raw_dir();
    let nz_root = raw_root.join(NEIGEZHU_RAW_SUBDIR);
    let cy_root = raw_root.join(CRYUSHIO_RAW_SUBDIR);
    let em_root = raw_root.join(EASTMONEY_RAW_SUBDIR);
    let bs_root = raw_root.join(BAOSTOCK_5M_RAW_SUBDIR);
    let nz_max = neigezhu_max_date();
    let cy_min = cryushio_min_date();

    let target_months = month_range(start_date, effective_cutoff);
    let mut report = MinuteBarBuildReport::default();
    let mut final_partitions: BTreeMap<(i32, u8), MonthPartition> = BTreeMap::new();
    let mut build_months = Vec::new();

    for (year, month) in target_months {
        let can_reuse = !force
            && !has_local_overrides
            && prev_latest.is_some_and(|l| (year, month) < (l.year(), l.month()))
            && prev_parts.contains_key(&(year, month));
        if can_reuse {
            let p = prev_parts[&(year, month)].clone();
            if p.row_count > 0 {
                final_partitions.insert((year, month), p);
                report.partitions_reused += 1;
                continue;
            }
        }
        build_months.push((year, month));
    }

    // Separate pure-neigezhu months (single-pass streaming across stocks, O(1) RAM) from
    // overlap/tail months that resolve priority across multiple raw sources.
    let mut stream_nz_months = BTreeSet::new();
    let mut multi_source_months = Vec::new();
    for &(year, month) in &build_months {
        let cy_part = cy_root.join(format!("year={year:04}/month={month:02}/part-0.parquet"));
        let has_em = !day_parquet_files_for_month(&em_root, year, month)?.is_empty();
        let has_bs = !day_parquet_files_for_month(&bs_root, year, month)?.is_empty();
        let is_pure_nz = !has_local_overrides
            && (year, month) < (cy_min.year(), cy_min.month())
            && !cy_part.is_file()
            && !has_em
            && !has_bs;
        if is_pure_nz {
            stream_nz_months.insert((year, month));
        } else {
            multi_source_months.push((year, month));
        }
    }

    let mut session = store.begin_publish()?;
    let mut next_manifest = store.read_manifest()?;

    // A. Pure neigezhu months: stream in ascending SecurityId order into per-month temp writers.
    if !stream_nz_months.is_empty() {
        let scratch = store
            .root()
            .join(".staging")
            .join(format!("minute_bar_nz.{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch)?;
        let mut writers: BTreeMap<(i32, u8), (std::path::PathBuf, MinuteBarParquetWriter)> =
            BTreeMap::new();
        let stream_res: Result<(), IngestError> = (|| {
            for s in &stocks {
                if s.list_date > nz_max {
                    continue;
                }
                let ex = match s.exchange {
                    Exchange::Sse => "SH",
                    Exchange::Szse => "SZ",
                    Exchange::Cffex | Exchange::Csi => continue,
                };
                let nz_file = nz_root
                    .join(ex)
                    .join(format!("{}.parquet", s.security_id.code()));
                if !nz_file.is_file() {
                    continue;
                }
                let bars = parse_neigezhu_parquet(&nz_file, s.security_id, effective_cutoff)?;
                let mut by_month: BTreeMap<(i32, u8), Vec<MinuteBar>> = BTreeMap::new();
                for bar in bars {
                    let ym = (bar.trade_date.year(), bar.trade_date.month());
                    if stream_nz_months.contains(&ym) && cal_set.contains(&bar.trade_date) {
                        by_month.entry(ym).or_default().push(bar);
                    }
                }
                for (ym, chunk) in by_month {
                    let entry = match writers.entry(ym) {
                        std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                        std::collections::btree_map::Entry::Vacant(e) => {
                            let p = scratch.join(format!("{:04}-{:02}.parquet", ym.0, ym.1));
                            let w = MinuteBarParquetWriter::create(&p)?;
                            e.insert((p, w))
                        }
                    };
                    entry.1.write_chunk(&chunk)?;
                }
            }
            for ((year, month), (tmp_path, writer)) in writers {
                let (rows, latest) = writer.finish()?;
                if rows == 0 {
                    continue;
                }
                let part =
                    DataStore::stage_minute_bar_partition(&mut session, year, month, |dest| {
                        std::fs::copy(&tmp_path, dest)?;
                        Ok(rows)
                    })?;
                report.latest_trade_date = report.latest_trade_date.max(latest);
                final_partitions.insert((year, month), part);
                report.partitions_written += 1;
            }
            Ok(())
        })();
        let _ = std::fs::remove_dir_all(&scratch);
        stream_res?;
    }

    // B. Multi-source / tail months: strict per-(security_id, trade_date) priority resolution.
    for (year, month) in multi_source_months {
        let mut days: BTreeMap<(SecurityId, TradeDate), (IntradaySource, Vec<MinuteBar>)> =
            BTreeMap::new();

        if let Some(dir) = &options.local_1m_dir {
            let rows = read_local_override_for_month(dir, 1, year, month, &eligible_set)?;
            insert_if_higher_priority(
                &mut days,
                IntradaySource::Local1m,
                rows,
                effective_cutoff,
                &cal_set,
                &eligible_set,
            );
        }

        if (year, month) <= (nz_max.year(), nz_max.month()) {
            for s in &stocks {
                if s.list_date > nz_max {
                    continue;
                }
                let ex = match s.exchange {
                    Exchange::Sse => "SH",
                    Exchange::Szse => "SZ",
                    Exchange::Cffex | Exchange::Csi => continue,
                };
                let nz_file = nz_root
                    .join(ex)
                    .join(format!("{}.parquet", s.security_id.code()));
                if !nz_file.is_file() {
                    continue;
                }
                let rows = parse_neigezhu_parquet(&nz_file, s.security_id, effective_cutoff)?
                    .into_iter()
                    .filter(|b| b.trade_date.year() == year && b.trade_date.month() == month)
                    .collect();
                insert_if_higher_priority(
                    &mut days,
                    IntradaySource::Neigezhu1m,
                    rows,
                    effective_cutoff,
                    &cal_set,
                    &eligible_set,
                );
            }
        }

        let cy_file = cy_root.join(format!("year={year:04}/month={month:02}/part-0.parquet"));
        if cy_file.is_file() {
            let rows = parse_cryushio_parquet(&cy_file, &eligible_set, cy_min, effective_cutoff)?;
            insert_if_higher_priority(
                &mut days,
                IntradaySource::Cryushio1m,
                rows,
                effective_cutoff,
                &cal_set,
                &eligible_set,
            );
        }

        for em_file in day_parquet_files_for_month(&em_root, year, month)? {
            let rows = read_minute_bar_parquet(&em_file)?;
            insert_if_higher_priority(
                &mut days,
                IntradaySource::Eastmoney1m,
                rows,
                effective_cutoff,
                &cal_set,
                &eligible_set,
            );
        }

        if let Some(dir) = &options.local_5m_dir {
            let rows = read_local_override_for_month(dir, 5, year, month, &eligible_set)?;
            insert_if_higher_priority(
                &mut days,
                IntradaySource::Local5m,
                rows,
                effective_cutoff,
                &cal_set,
                &eligible_set,
            );
        }

        for bs_file in day_parquet_files_for_month(&bs_root, year, month)? {
            let rows = read_minute_bar_parquet(&bs_file)?;
            insert_if_higher_priority(
                &mut days,
                IntradaySource::Baostock5m,
                rows,
                effective_cutoff,
                &cal_set,
                &eligible_set,
            );
        }

        if days.is_empty() {
            continue;
        }
        let mut month_latest = None;
        let part = DataStore::stage_minute_bar_partition(&mut session, year, month, |dest| {
            let mut writer = MinuteBarParquetWriter::create(dest)?;
            for (_, (_, bars)) in days {
                writer.write_chunk(&bars)?;
            }
            let (rows, latest) = writer.finish()?;
            month_latest = latest;
            Ok(rows)
        })?;
        report.latest_trade_date = report.latest_trade_date.max(month_latest);
        final_partitions.insert((year, month), part);
        report.partitions_written += 1;
    }

    let partitions: Vec<MonthPartition> = final_partitions.into_values().collect();
    let total_rows = partitions.iter().map(|p| p.row_count).sum();
    let latest_trade_date = report.latest_trade_date.or(prev_latest);
    report.total_rows = total_rows;
    report.latest_trade_date = latest_trade_date;
    DataStore::set_minute_bar_manifest(&mut next_manifest, partitions, latest_trade_date)?;
    next_manifest.generated_at = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    session.commit(next_manifest)?;
    Ok(report)
}

/// Pure offline derivation of `intraday_agg_daily` year partitions from published `minute_bar`.
pub fn build_intraday_agg_daily(
    store: &DataStore,
    cutoff_date: TradeDate,
    force: bool,
    _audit: &mut AuditLog,
) -> Result<IntradayAggBuildReport, IngestError> {
    let manifest = store.read_manifest()?;
    let minute_table = manifest.tables.minute_bar.as_ref().ok_or_else(|| {
        StoreError::InvariantViolation(
            "minute_bar missing from manifest; run `qdata build --only minute-bar` first".into(),
        )
    })?;
    let calendar = store.read_trading_calendar()?;
    let securities = store.read_security_info()?;
    let start_date = TradeDate::from_ymd(
        INTRADAY_AGG_START_DATE.0,
        INTRADAY_AGG_START_DATE.1,
        INTRADAY_AGG_START_DATE.2,
    )?;
    let effective_cutoff = cutoff_date.min(calendar.last());
    let years: BTreeSet<i32> = minute_table
        .partitions
        .iter()
        .map(|p| p.year)
        .filter(|&y| y >= start_date.year() && y <= effective_cutoff.year())
        .collect();

    let prev_table = manifest.tables.intraday_agg_daily.as_ref();
    let prev_latest: Option<TradeDate> = prev_table
        .and_then(|t| t.latest_trade_date.as_deref())
        .and_then(|s| s.parse().ok());

    let mut report = IntradayAggBuildReport::default();
    let mut rows_by_year: BTreeMap<i32, Vec<IntradayAggDaily>> = BTreeMap::new();
    for year in years {
        let reuse = !force
            && prev_latest.is_some_and(|l| year < l.year())
            && prev_table.is_some_and(|t| t.partitions.iter().any(|p| p.year == year));
        if reuse {
            let existing = store.read_intraday_agg_daily_year(year)?;
            report.years_reused += 1;
            report.total_rows += existing.len() as u64;
            if let Some(last) = existing.iter().map(|r| r.trade_date).max() {
                report.latest_trade_date = report.latest_trade_date.max(Some(last));
            }
            rows_by_year.insert(year, existing);
            continue;
        }
        let mut year_rows = Vec::new();
        store.visit_minute_bar_days_in_year(year, |_sec, date, bars| {
            if date >= start_date
                && date <= effective_cutoff
                && let Some(agg) = aggregate_day(bars)
            {
                year_rows.push(agg);
            }
            Ok(())
        })?;
        year_rows.sort_by_key(|r| (r.security_id, r.trade_date));
        if !year_rows.is_empty() {
            report.total_rows += year_rows.len() as u64;
            if let Some(last) = year_rows.iter().map(|r| r.trade_date).max() {
                report.latest_trade_date = report.latest_trade_date.max(Some(last));
            }
            rows_by_year.insert(year, year_rows);
            report.years_written += 1;
        }
    }

    let mut session = store.begin_publish()?;
    let mut next_manifest = store.read_manifest()?;
    DataStore::stage_intraday_agg_daily(
        &mut session,
        &mut next_manifest,
        &calendar,
        &securities,
        &rows_by_year,
    )?;
    next_manifest.generated_at = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    session.commit(next_manifest)?;
    Ok(report)
}
