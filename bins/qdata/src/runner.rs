use std::cell::LazyCell;
use std::error::Error;
use std::fmt;
use std::io::{self, Write};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use qsuite_core::{TradeDate, TradingCalendar};
use qsuite_ingest::{
    AuditEvent, AuditLog, CalendarFetchReport, HttpClient, HttpConfig, RawCache, SOHU_HOST,
    SOHU_MIN_INTERVAL_MS, TENCENT_HOST, TENCENT_MIN_INTERVAL_MS, build_calendar,
    fetch_calendar_raw_with_progress,
};
use qsuite_store::{DataStore, Manifest};

use crate::{Cli, Command, CutoffArgs, Dataset, resolve_cutoff_date, status::status};

type RunResult = Result<(), Box<dyn Error>>;

pub fn default_http_client() -> HttpClient {
    HttpClient::new(HttpConfig::default())
        .with_domain_interval(SOHU_HOST, Duration::from_millis(SOHU_MIN_INTERVAL_MS))
        .with_domain_interval(TENCENT_HOST, Duration::from_millis(TENCENT_MIN_INTERVAL_MS))
}

pub fn run_live<W: Write>(cli: Cli, now_utc: DateTime<Utc>, out: &mut W) -> Result<(), String> {
    let client = LazyCell::new(default_http_client);
    dispatch(cli, now_utc, || &client, out).map_err(|e| e.to_string())
}

pub fn run_with_client<W: Write>(
    cli: Cli,
    now_utc: DateTime<Utc>,
    client: &HttpClient,
    out: &mut W,
) -> Result<(), String> {
    dispatch(cli, now_utc, || client, out).map_err(|e| e.to_string())
}

fn log_progress(out: &mut impl Write, args: fmt::Arguments<'_>) -> io::Result<()> {
    out.write_fmt(args)?;
    out.write_all(b"\n")?;
    out.flush()
}

fn check_dataset(only: Option<Dataset>) -> Result<(), String> {
    match only {
        None | Some(Dataset::Calendar) => Ok(()),
        Some(ds) => Err(format!(
            "dataset '{}' is not yet implemented in N1.5",
            ds.as_str()
        )),
    }
}

fn with_audit(
    store: &DataStore,
    command: &str,
    cutoff_date: &str,
    run: impl FnOnce(&mut AuditLog) -> RunResult,
) -> RunResult {
    store.ensure_layout()?;
    let mut audit = AuditLog::create(&store.logs_dir(), command)?;
    audit.record(AuditEvent::RunStarted {
        command: command.into(),
        cutoff_date: cutoff_date.into(),
    })?;
    let start = Instant::now();
    let result = run(&mut audit);
    audit.record(AuditEvent::RunFinished {
        command: command.into(),
        elapsed_ms: start.elapsed().as_millis() as u64,
        ok: result.is_ok(),
    })?;
    result
}

fn stage_fetch(
    client: &HttpClient,
    store: &DataStore,
    cutoff: TradeDate,
    force: bool,
    out: &mut impl Write,
) -> Result<CalendarFetchReport, Box<dyn Error>> {
    log_progress(out, format_args!("[fetch] calendar cutoff={cutoff}"))?;
    let report = fetch_calendar_raw_with_progress(
        client,
        &RawCache::new(store.raw_dir()),
        cutoff,
        force,
        |ev| {
            if !ev.skipped_frozen {
                let _ = log_progress(
                    out,
                    format_args!("[fetch] [{}/{}] {}", ev.index, ev.total, ev.rel_path),
                );
            }
        },
    )?;
    log_progress(
        out,
        format_args!(
            "[fetch] calendar done (fetched={}, skipped_frozen={})",
            report.fetched, report.skipped_frozen
        ),
    )?;
    Ok(report)
}

fn stage_build(
    store: &DataStore,
    cutoff: TradeDate,
    audit: &mut AuditLog,
    out: &mut impl Write,
) -> Result<(TradingCalendar, Manifest), Box<dyn Error>> {
    log_progress(out, format_args!("[build] calendar cutoff={cutoff}"))?;
    let (cal, manifest) = build_calendar(store, cutoff, Some(audit))?;
    log_progress(
        out,
        format_args!(
            "[build] calendar done (rows={}, latest_trade_date={})",
            cal.len(),
            manifest.latest_trade_date
        ),
    )?;
    Ok((cal, manifest))
}

fn stage_verify(
    store: &DataStore,
    out: &mut impl Write,
) -> Result<TradingCalendar, Box<dyn Error>> {
    log_progress(out, format_args!("[verify] calendar"))?;
    let cal = store.verify_trading_calendar()?;
    log_progress(
        out,
        format_args!(
            "[verify] calendar ok (rows={}, {}..={})",
            cal.len(),
            cal.first(),
            cal.last()
        ),
    )?;
    Ok(cal)
}

fn dispatch<'a>(
    cli: Cli,
    now: DateTime<Utc>,
    client: impl FnOnce() -> &'a HttpClient,
    out: &mut impl Write,
) -> RunResult {
    let store = DataStore::new(cli.data_root);
    let resolve = |only, args: CutoffArgs| {
        check_dataset(only)?;
        resolve_cutoff_date(now, args.include_today, args.until)
    };
    match cli.command {
        Command::Fetch {
            only,
            cutoff,
            force,
        } => {
            let date = resolve(only, cutoff)?;
            with_audit(&store, "fetch", &date.to_string(), |_| {
                let r = stage_fetch(client(), &store, date, force, out)?;
                writeln!(
                    out,
                    "command=fetch cutoff={date} fetched={} skipped_frozen={}",
                    r.fetched, r.skipped_frozen
                )?;
                Ok(())
            })
        }
        Command::Build {
            only,
            cutoff,
            force: _,
        } => {
            let date = resolve(only, cutoff)?;
            with_audit(&store, "build", &date.to_string(), |audit| {
                let (cal, manifest) = stage_build(&store, date, audit, out)?;
                writeln!(
                    out,
                    "command=build latest_trade_date={} rows={} manifest={}",
                    manifest.latest_trade_date,
                    cal.len(),
                    store.manifest_path().display()
                )?;
                Ok(())
            })
        }
        Command::Verify { only } => {
            check_dataset(only)?;
            let label = store
                .read_manifest()
                .map(|m| m.latest_trade_date)
                .unwrap_or_default();
            with_audit(&store, "verify", &label, |_| {
                let cal = stage_verify(&store, out)?;
                writeln!(
                    out,
                    "command=verify rows={} start={} latest={}",
                    cal.len(),
                    cal.first(),
                    cal.last()
                )?;
                Ok(())
            })
        }
        Command::Sync {
            only,
            cutoff,
            force,
        } => {
            let date = resolve(only, cutoff)?;
            with_audit(&store, "sync", &date.to_string(), |audit| {
                let r = stage_fetch(client(), &store, date, force, out)?;
                stage_build(&store, date, audit, out)?;
                let cal = stage_verify(&store, out)?;
                writeln!(
                    out,
                    "command=sync fetched={} skipped_frozen={} rows={} latest_trade_date={}",
                    r.fetched,
                    r.skipped_frozen,
                    cal.len(),
                    cal.last()
                )?;
                Ok(())
            })
        }
        Command::Status => status(&store, out),
        Command::Gc { min_age_secs } => {
            let r = store.gc(Duration::from_secs(min_age_secs))?;
            writeln!(
                out,
                "command=gc removed_files={} reclaimed_bytes={}",
                r.removed_files, r.reclaimed_bytes
            )?;
            Ok(())
        }
    }
}
