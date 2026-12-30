//! Offline, single-manifest publication of the two CNE5 tables.
mod dependencies;
mod source;

use chrono::Utc;
use qsuite_core::{
    TradeDate,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind},
};
use qsuite_risk_cne5::{
    precompute::{Builder, Day, Events},
    signal_hash::day_digest,
};
use qsuite_store::{
    DataStore, Manifest, PartitionedTableManifest, PublishSession, YearPartition,
    read_cne5_factor_return_parquet,
};
use std::{collections::BTreeMap, error::Error, io::Write};

use crate::runner::RunResult;

pub(crate) fn verify(store: &DataStore, out: &mut impl Write) -> RunResult {
    let (_, store) = store.open_snapshot(None)?;
    let tables = store.verify_cne5()?;
    let m = store.read_manifest()?;
    let returns = store.read_cne5_factor_return()?;
    for part in &m.tables.cne5_exposure.as_ref().unwrap().partitions {
        let mut rows = store.read_cne5_exposure_year(part.year)?;
        rows.sort_by_key(|r| r.trade_date);
        for group in rows.chunk_by(|a, b| a.trade_date == b.trade_date) {
            let date = group[0].trade_date;
            let start = returns.partition_point(|r| r.trade_date < date);
            let end = returns.partition_point(|r| r.trade_date <= date);
            if m.tables.cne5_digests[&date] != day_digest(group, &returns[start..end]) {
                return Err(format!("CNE5 day digest mismatch {date}").into());
            }
        }
    }
    for table in tables {
        writeln!(
            out,
            "command=verify dataset={} rows={} partitions={}",
            table.name, table.row_count, table.partitions
        )?;
    }
    Ok(())
}

#[derive(Default)]
struct Output {
    rows: Vec<Cne5ExposureRow>,
    parts: Vec<YearPartition>,
    returns: Vec<Cne5FactorReturnRow>,
    digests: BTreeMap<TradeDate, [String; 3]>,
    skipped: BTreeMap<(Cne5ReturnKind, &'static str), Vec<TradeDate>>,
    clipped: usize,
    max_error: f64,
}

impl Output {
    fn resume(
        m: &Manifest,
        session: &PublishSession<'_>,
        from: i32,
    ) -> Result<Self, Box<dyn Error>> {
        let mut result = Self::default();
        let t = &m.tables;
        if let (Some(table), Some(entry)) = (&t.cne5_exposure, &t.cne5_factor_return) {
            for part in table.partitions.iter().filter(|p| p.year < from) {
                session.resolve_staged_or_stored_path(&part.path, part.byte_size, &part.sha256)?;
                result.parts.push(part.clone());
            }
            if !result.parts.is_empty() {
                let path = session.resolve_staged_or_stored_path(
                    &entry.path,
                    entry.byte_size,
                    &entry.sha256,
                )?;
                result.returns = read_cne5_factor_return_parquet(&path)?;
                result.returns.retain(|r| r.trade_date.year() < from);
                result.digests.extend(
                    t.cne5_digests
                        .iter()
                        .filter(|(d, _)| d.year() < from)
                        .map(|(&d, h)| (d, h.clone())),
                );
            }
        }
        Ok(result)
    }

    fn consume(
        &mut self,
        day: Day,
        session: &mut PublishSession<'_>,
        out: &mut impl Write,
    ) -> RunResult {
        if self
            .rows
            .first()
            .is_some_and(|r| r.trade_date.year() != day.date.year())
        {
            self.flush(session, out)?;
        }
        if day.rows.is_empty() {
            return Ok(());
        }
        self.clipped += day.clipped;
        self.max_error = self.max_error.max(day.max_quantization_error);
        for (kind, why) in day.skipped {
            self.skipped.entry((kind, why)).or_default().push(day.date);
        }
        self.digests
            .insert(day.date, day_digest(&day.rows, &day.returns));
        self.rows.extend(day.rows);
        self.returns.extend(day.returns);
        Ok(())
    }

    fn flush(&mut self, session: &mut PublishSession<'_>, out: &mut impl Write) -> RunResult {
        if let Some(row) = self.rows.first() {
            let year = row.trade_date.year();
            self.rows
                .sort_unstable_by_key(|r| (r.security_id, r.trade_date));
            self.parts.push(session.stage_cne5_year(year, &self.rows)?);
            writeln!(
                out,
                "cne5 year={year} rows={} clipped={} max_quantization_error={:.6e}",
                self.rows.len(),
                self.clipped,
                self.max_error
            )?;
            for ((kind, why), days) in &self.skipped {
                writeln!(
                    out,
                    "{}",
                    serde_json::json!({"dataset":"cne5","year":year,"ret_kind":kind,"skip_reason":why,"days":days,"count":days.len()})
                )?;
            }
            self.rows.clear();
            self.skipped.clear();
            self.clipped = 0;
            self.max_error = 0.;
        }
        Ok(())
    }
}

pub(crate) fn build(
    store: &DataStore,
    cutoff: TradeDate,
    force: bool,
    out: &mut impl Write,
) -> RunResult {
    let mut session = store.begin_publish()?;
    let (_, snapshot) = store.open_snapshot(None)?;
    let mut m = snapshot.read_manifest()?;
    m.cne5_source_hash()?;
    let calendar = snapshot.read_trading_calendar()?;
    let events = Events {
        securities: snapshot.read_security_info()?,
        shares: snapshot.read_share_capital()?,
        industries: snapshot.read_security_industry()?,
        actions: snapshot.read_corporate_action()?,
        reports: snapshot.read_financial_report()?,
    };
    let mut source = source::inputs(&m, &events, calendar.dates())?;
    let bars = &m.tables.daily_bar.as_ref().unwrap().partitions;
    let basic = &m.tables.daily_basic.as_ref().unwrap().partitions;
    let first = bars
        .first()
        .ok_or("CNE5 requires daily_bar partitions")?
        .year
        .max(
            basic
                .first()
                .ok_or("CNE5 requires daily_basic partitions")?
                .year,
        );
    let stop = calendar.dates().partition_point(|&d| d <= cutoff);
    let dates = &calendar.dates()[..stop];
    let included = &dates[dates.partition_point(|d| d.year() < first)..];
    if included.is_empty() {
        return Err("no CNE5 trading dates through cutoff".into());
    }

    // Unchanged annual partitions retain their cross-year input digest. A
    // revision on either of the first two sessions also dirties the prior year.
    for group in calendar.dates().chunk_by(|a, b| a.year() == b.year()) {
        let year = group[0].year();
        if year < first {
            continue;
        }
        let prior = m
            .tables
            .cne5_source
            .as_ref()
            .filter(|s| !force && s.years.get(&year) == source.years.get(&year));
        let hash = if let Some(d) = prior.and_then(|s| s.openings.get(&year)) {
            d.clone()
        } else {
            source::opening_digest(
                &source.openings[&year],
                &snapshot.read_daily_bar_year(year)?,
                group[group.len().min(2) - 1],
            )
        };
        source.openings.insert(year, hash);
    }
    let force = force || m.tables.cne5_input_digests.is_empty();
    let from = source::first_year(&m, included, &source, force);
    let input_source = m.cne5_input_source();
    let input_from = if m.tables.cne5_input_source.as_ref() == Some(&input_source) {
        from
    } else {
        first
    };
    let events_by_date = dependencies::build(&snapshot, &m, &events, included, input_from)?;
    let mut inputs = std::mem::take(&mut m.tables.cne5_input_digests);
    inputs.retain(|date, _| date.year() < from);
    for (date, hash) in events_by_date {
        inputs.entry(date).or_default()[0] = hash;
    }
    let mut output = if force {
        Output::default()
    } else {
        Output::resume(&m, &session, from)?
    };
    let reused = output.parts.len();
    let start = dates.partition_point(|d| d.year() < from);
    let mut model = Builder::new(dates[start], events);
    for sessions in dates[start.saturating_sub(525)..].chunk_by(|a, b| a.year() == b.year()) {
        let year = sessions[0].year();
        let mut bars = snapshot.read_daily_bar_year(year)?;
        let mut basic = snapshot.read_daily_basic_year(year)?;
        // Source tables are security-major. Stable grouping preserves the
        // canonical security order within each day, including during pre-roll.
        bars.sort_by_key(|b| b.trade_date);
        basic.sort_by_key(|b| b.trade_date);
        for &date in sessions {
            let prices = &bars[bars.partition_point(|r| r.trade_date < date)
                ..bars.partition_point(|r| r.trade_date <= date)];
            let fundamentals = &basic[basic.partition_point(|r| r.trade_date < date)
                ..basic.partition_point(|r| r.trade_date <= date)];
            if year >= from {
                inputs.entry(date).or_default()[1] = dependencies::daily(prices, fundamentals);
            }
            if let Some(day) = model.observe(date, prices, fundamentals)? {
                output.consume(day, &mut session, out)?;
            }
        }
    }
    while let Some(day) = model.settle() {
        output.consume(day, &mut session, out)?;
    }
    output.flush(&mut session, out)?;
    let latest = output
        .digests
        .keys()
        .next_back()
        .ok_or("no CNE5 stock exposures through cutoff")?;
    let row_count = output.parts.iter().map(|p| p.row_count).sum();
    m.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count,
        partitions: output.parts,
        latest_trade_date: Some(latest.to_string()),
    });
    m.tables.cne5_factor_return = Some(session.stage_cne5_returns(&output.returns)?);
    m.tables.cne5_source = Some(source);
    m.tables.cne5_digests = output.digests;
    m.tables.cne5_input_digests = inputs;
    m.tables.cne5_input_source = Some(input_source);
    m.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    session.commit(m)?;
    writeln!(
        out,
        "command=build dataset=cne5 rows={row_count} factor_returns={} reused={reused}",
        output.returns.len()
    )?;
    Ok(())
}
