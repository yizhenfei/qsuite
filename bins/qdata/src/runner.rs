use std::cell::LazyCell;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::io::{self, IsTerminal, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use chrono::{DateTime, Utc};
use qsuite_core::{SecurityId, SecurityInfo, SecurityType, TradeDate, TradingCalendar};
use qsuite_ingest::crypto::{
    BINANCE_FAPI_HOST, BINANCE_MIN_INTERVAL_MS, BINANCE_SPOT_API_HOST, BINANCE_VISION_HOST,
};
use qsuite_ingest::etf_nav::{build_etf_nav, fetch_etf_nav_raw, prepare_etf_nav};
use qsuite_ingest::index::*;
use qsuite_ingest::industry::*;
use qsuite_ingest::market::*;
use qsuite_ingest::security::*;
use qsuite_ingest::share_capital::{
    build_share_capital, fetch_share_capital_raw, prepare_share_capital,
};
use qsuite_ingest::{
    AuditEvent, AuditLog, CalendarFetchReport, DownloadProgress, HttpClient, HttpConfig, RawCache,
    SOHU_HOST, SOHU_MIN_INTERVAL_MS, TENCENT_HOST, TENCENT_MIN_INTERVAL_MS, build_calendar,
    fetch_calendar_raw_with_progress,
};
use qsuite_storage::config;
use qsuite_store::{DataStore, Manifest, VerifyOptions};

use crate::{Cli, CliMarket, Command, CutoffArgs, Dataset, resolve_cutoff_date, status::status};

pub(crate) type RunResult = Result<(), Box<dyn Error>>;

pub fn default_http_client() -> HttpClient {
    HttpClient::new(HttpConfig::default())
        .with_domain_interval(
            CSINDEX_OSS_HOST,
            Duration::from_millis(CSINDEX_MIN_INTERVAL_MS),
        )
        .with_domain_interval(CSINDEX_HOST, Duration::from_millis(CSINDEX_MIN_INTERVAL_MS))
        .with_domain_interval(SOHU_HOST, Duration::from_millis(SOHU_MIN_INTERVAL_MS))
        .with_domain_interval(TENCENT_HOST, Duration::from_millis(TENCENT_MIN_INTERVAL_MS))
        .with_domain_interval(YUNHQ_HOST, Duration::from_millis(YUNHQ_MIN_INTERVAL_MS))
        .with_domain_interval(JQKA_HOST, Duration::from_millis(JQKA_MIN_INTERVAL_MS))
        .with_domain_interval(EM_WEB_HOST, Duration::from_millis(EM_WEB_MIN_INTERVAL_MS))
        .with_domain_interval(
            EM_FUND_F10_HOST,
            Duration::from_millis(EM_FUND_F10_MIN_INTERVAL_MS),
        )
        .with_domain_interval("api.fund.eastmoney.com", Duration::from_millis(100))
        .with_domain_interval(EM_FUND_HOST, Duration::from_millis(100))
        .with_domain_interval(SSE_HOST, Duration::from_millis(SSE_MIN_INTERVAL_MS))
        .with_domain_interval(SZSE_HOST, Duration::from_millis(SZSE_MIN_INTERVAL_MS))
        .with_domain_interval(SW_HOST, Duration::from_millis(SW_MIN_INTERVAL_MS))
        .with_domain_interval(EM_DC_HOST, Duration::from_millis(EM_DC_MIN_INTERVAL_MS))
        .with_domain_interval(SINA_VIP_HOST, Duration::from_millis(SINA_MIN_INTERVAL_MS))
        .with_domain_interval(
            SINA_KLC_HOST,
            Duration::from_millis(SINA_KLC_MIN_INTERVAL_MS),
        )
        .with_domain_interval(SINA_FUND_HOST, Duration::from_millis(SINA_MIN_INTERVAL_MS))
        .with_domain_interval(
            BINANCE_VISION_HOST,
            Duration::from_millis(BINANCE_MIN_INTERVAL_MS),
        )
        .with_domain_interval(
            BINANCE_SPOT_API_HOST,
            Duration::from_millis(BINANCE_MIN_INTERVAL_MS),
        )
        .with_domain_interval(
            BINANCE_FAPI_HOST,
            Duration::from_millis(BINANCE_MIN_INTERVAL_MS),
        )
        .with_domain_interval(
            qsuite_ingest::intraday::EASTMONEY_TRENDS_HOST,
            Duration::from_millis(qsuite_storage::config::DEFAULT_EASTMONEY_MIN_INTERVAL_MS),
        )
}

pub fn run_live<W: Write>(cli: Cli, now_utc: DateTime<Utc>, out: &mut W) -> Result<(), String> {
    let client = LazyCell::new(default_http_client);
    dispatch(
        cli,
        now_utc,
        || &client,
        &mut default_baostock_transport,
        out,
        true,
    )
    .map_err(|e| e.to_string())
}

pub fn format_bytes(bytes: u64) -> String {
    let (unit, divisor, precision, scale) = match bytes {
        0..1024 => return format!("{bytes} B"),
        1024..1_048_576 => ("KiB", 1_u128 << 10, 1, 10),
        1_048_576..1_073_741_824 => ("MiB", 1 << 20, 2, 100),
        _ => ("GiB", 1 << 30, 2, 100),
    };
    let rounded = (u128::from(bytes) * scale + divisor / 2) / divisor;
    format!("{}.{:0precision$} {unit}", rounded / scale, rounded % scale)
}

pub fn format_download_line(progress: DownloadProgress<'_>, session_bytes: u64) -> String {
    let total = match progress.total {
        Some(t) if t > 0 && progress.downloaded <= t => {
            let pct = u128::from(progress.downloaded) * 100 / u128::from(t);
            format!("{} ({pct}%)", format_bytes(t))
        }
        _ => "?".into(),
    };
    format!(
        "[download] {} / {total}  {}/s  session={}",
        format_bytes(progress.downloaded),
        format_bytes(progress.bytes_per_sec),
        format_bytes(session_bytes)
    )
}

const CLEAR_LINE: &str = "\r\x1b[2K";

#[derive(Default)]
struct TtyState {
    line_active: bool,
    session_bytes: u64,
}

impl TtyState {
    fn clear(&mut self, out: &mut impl Write) -> io::Result<()> {
        if self.line_active {
            out.write_all(CLEAR_LINE.as_bytes())?;
            out.flush()?;
            self.line_active = false;
        }
        Ok(())
    }

    fn update(&mut self, p: DownloadProgress<'_>, out: &mut impl Write) -> io::Result<()> {
        let bytes = self.session_bytes.saturating_add(p.downloaded);
        if p.finished {
            self.session_bytes = bytes;
            return self.clear(out);
        }
        self.line_active = true;
        write!(out, "{CLEAR_LINE}{}", format_download_line(p, bytes))?;
        out.flush()
    }
}

struct ClearBeforeWrite {
    stdout: io::Stdout,
    state: Arc<Mutex<TtyState>>,
}

impl Write for ClearBeforeWrite {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut state = self.state.lock().unwrap();
        let mut out = self.stdout.lock();
        state.clear(&mut out)?;
        out.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stdout.flush()
    }
}

pub fn run_live_tty(cli: Cli, now_utc: DateTime<Utc>) -> Result<(), String> {
    let stdout = io::stdout();
    if !stdout.is_terminal() {
        return run_live(cli, now_utc, &mut stdout.lock());
    }
    let state = Arc::new(Mutex::new(TtyState::default()));
    let mut writer = ClearBeforeWrite {
        stdout,
        state: state.clone(),
    };
    let client = LazyCell::new(|| {
        default_http_client().with_download_progress(Arc::new(move |p| {
            let _ = state.lock().unwrap().update(p, &mut io::stdout().lock());
        }))
    });
    let result = dispatch(
        cli,
        now_utc,
        || &client,
        &mut default_baostock_transport,
        &mut writer,
        true,
    )
    .map_err(|e| e.to_string());
    let cleanup = writer
        .state
        .lock()
        .unwrap()
        .clear(&mut writer.stdout.lock());
    result.and(cleanup.map_err(|e| e.to_string()))
}

pub fn run_with_client<W: Write>(
    cli: Cli,
    now_utc: DateTime<Utc>,
    client: &HttpClient,
    out: &mut W,
) -> Result<(), String> {
    run_with_transports(cli, now_utc, client, &mut default_baostock_transport, out)
}

pub fn run_with_transports<W: Write>(
    cli: Cli,
    now_utc: DateTime<Utc>,
    client: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    out: &mut W,
) -> Result<(), String> {
    dispatch(cli, now_utc, || client, factory, out, false).map_err(|e| e.to_string())
}

fn log_progress(out: &mut (impl Write + ?Sized), args: fmt::Arguments<'_>) -> io::Result<()> {
    out.write_fmt(args)?;
    out.write_all(b"\n")?;
    out.flush()
}

pub(crate) fn with_audit(
    store: &DataStore,
    command: &str,
    cutoff_date: &str,
    run: impl FnOnce(&mut AuditLog) -> RunResult,
) -> RunResult {
    store.ensure_layout()?;
    audit_run(&store.logs_dir(), command, cutoff_date, run)
}

fn audit_run(
    logs_dir: &Path,
    command: &str,
    cutoff_date: &str,
    run: impl FnOnce(&mut AuditLog) -> RunResult,
) -> RunResult {
    let mut audit = AuditLog::create(logs_dir, command)?;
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
        error: result.as_ref().err().map(ToString::to_string),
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

enum VerifyProgress<'a> {
    None,
    SameAsOut,
    Other(&'a mut dyn Write),
}

impl VerifyProgress<'_> {
    fn writer<'b>(&'b mut self, out: &'b mut dyn Write) -> Option<&'b mut dyn Write> {
        match self {
            Self::None => None,
            Self::SameAsOut => Some(out),
            Self::Other(w) => Some(*w),
        }
    }
}

fn full_verify(
    store: &DataStore,
    audit: Option<&mut AuditLog>,
    options: VerifyOptions,
    out: &mut impl Write,
    mut progress: VerifyProgress<'_>,
) -> RunResult {
    if let (Ok(m), Some(p)) = (store.read_manifest(), progress.writer(out)) {
        let parts = m
            .tables
            .daily_bar
            .as_ref()
            .map_or(0, |d| d.partitions.len());
        log_progress(
            p,
            format_args!(
                "[verify] snapshot start (latest_trade_date={}, partitions={parts})",
                m.latest_trade_date
            ),
        )?;
    }
    let result = std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel();
        scope.spawn(move || {
            let _ = tx.send(store.verify_all_with_options(options));
        });
        let started = Instant::now();
        loop {
            match rx.recv_timeout(Duration::from_secs(2)) {
                Ok(res) => break res,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if let Some(p) = progress.writer(out) {
                        let _ = log_progress(
                            p,
                            format_args!(
                                "[verify] snapshot checking tables and cross-table invariants... ({}s)",
                                started.elapsed().as_secs()
                            ),
                        );
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    unreachable!("verify worker panicked")
                }
            }
        }
    });
    if let (Ok(report), Some(p)) = (&result, progress.writer(out)) {
        for table in &report.tables {
            log_progress(
                p,
                format_args!(
                    "[verify] snapshot table {} ok (rows={}, partitions={}, size={})",
                    table.name,
                    table.row_count,
                    table.partitions,
                    format_bytes(table.byte_size),
                ),
            )?;
        }
    }
    let mut record = match &result {
        Ok(report) => serde_json::to_value(report)?,
        Err(error) => {
            let details = match error {
                qsuite_store::StoreError::InvariantViolation(message) => {
                    serde_json::from_str(message).ok()
                }
                _ => None,
            };
            details.unwrap_or_else(|| serde_json::json!({
                "issues": [{"rule":"snapshot", "table":"manifest", "key":"manifest.json", "detail":error.to_string()}]
            }))
        }
    };
    record["ok"] = serde_json::Value::Bool(result.is_ok());
    writeln!(out, "{record}")?;
    out.flush()?;
    if let Some(audit) = audit {
        audit.record(AuditEvent::SnapshotVerified { report: record })?;
    }
    result?;
    Ok(())
}

fn security_fetch(
    client: &HttpClient,
    store: &DataStore,
    cutoff: TradeDate,
    force: bool,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[fetch] security cutoff={cutoff}"))?;
    let cache = RawCache::new(store.raw_dir());
    let report = fetch_security_raw_with_progress(client, &cache, cutoff, force, |p| {
        if !p.skipped {
            let _ = log_progress(
                out,
                format_args!("[fetch] {} [{}/{}] {}", p.stage, p.index, p.total, p.detail),
            );
        }
    })?;
    let fetched = report.pages_fetched + report.profiles_fetched + report.delisted_etfs_fetched;
    let skipped = report.datasets_skipped + report.profiles_skipped + report.delisted_etfs_skipped;
    let summary = format_args!("[fetch] security done (fetched={fetched}, skipped={skipped})");
    log_progress(out, summary)?;
    Ok(())
}
fn security_build(
    store: &DataStore,
    cutoff: TradeDate,
    audit: &mut AuditLog,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[build] security cutoff={cutoff}"))?;
    let (rows, _) = build_security_info(store, cutoff, Some(audit))?;
    log_progress(
        out,
        format_args!("[build] security done (rows={})", rows.len()),
    )?;
    Ok(())
}
fn security_verify(store: &DataStore, out: &mut impl Write) -> RunResult {
    log_progress(out, format_args!("[verify] security"))?;
    let rows = store.verify_security_info()?;
    log_progress(
        out,
        format_args!("[verify] security ok (rows={})", rows.len()),
    )?;
    Ok(())
}

fn listed_indices(
    store: &DataStore,
    date: TradeDate,
) -> Result<Vec<(SecurityId, TradeDate)>, Box<dyn Error>> {
    let has_table = match store.read_manifest() {
        Ok(m) => m.tables.security_info.is_some(),
        Err(qsuite_store::StoreError::ManifestNotFound(_)) => false,
        Err(e) => return Err(e.into()),
    };
    let mut indices: BTreeMap<_, _> = broad_based_indices(date)?
        .into_iter()
        .map(|s| (s.security_id, s.list_date))
        .collect();
    if has_table {
        indices.extend(
            store
                .read_security_info()?
                .into_iter()
                .filter(|s| s.security_type == SecurityType::Index && s.list_date <= date)
                .map(|s| (s.security_id, s.list_date)),
        );
    }
    Ok(indices.into_iter().collect())
}
fn index_fetch(
    http: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    store: &DataStore,
    date: TradeDate,
    force: bool,
    out: &mut impl Write,
) -> RunResult {
    fetch_indices(
        http,
        factory,
        &RawCache::new(store.raw_dir()),
        listed_indices(store, date)?,
        date,
        force,
        out,
    )
}
fn fetch_indices(
    http: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    cache: &RawCache,
    indices: Vec<(SecurityId, TradeDate)>,
    date: TradeDate,
    force: bool,
    out: &mut impl Write,
) -> RunResult {
    for (id, list) in indices {
        if broad_index_spec(id).is_some_and(|spec| spec.daily_source == IndexDailySource::Tushare) {
            continue;
        }
        let mut progress = |p: IndexDailyBarFetchProgress<'_>| {
            if !p.skipped {
                let _ = log_progress(
                    out,
                    format_args!(
                        "[fetch] index {id} [{} / {}] {}",
                        p.index, p.total, p.rel_path
                    ),
                );
            }
        };
        fetch_index_daily_bar_raw_with_progress(http, cache, id, list, date, force, &mut progress)?;
        if has_index_constituent_sources(id) || broad_index_spec(id).is_none() {
            fetch_index_constituent_raw_with_progress(
                http,
                factory,
                cache,
                id,
                list,
                date,
                force,
                &mut progress,
            )?;
        }
    }
    writeln!(out, "[fetch] index done")?;
    Ok(())
}
fn index_constituent_count(manifest: &Manifest) -> u64 {
    manifest
        .tables
        .index_constituent
        .as_ref()
        .map_or(0, |entry| entry.row_count)
}

fn index_build(
    store: &DataStore,
    date: TradeDate,
    audit: &mut AuditLog,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[build] index cutoff={date}"))?;
    let previous = store.read_manifest()?;
    let calendar = store.read_trading_calendar()?;
    let mut securities = store.read_security_info()?;
    let listings: Vec<_> = broad_based_indices(date)?
        .into_iter()
        .filter(|index| {
            !securities
                .iter()
                .any(|s| s.security_id == index.security_id)
        })
        .collect();
    securities.extend_from_slice(&listings);
    securities.sort_by_key(|s| s.security_id);
    let bars =
        prepare_index_daily_bars_with_refs(store, date, &calendar, &securities, Some(audit))?;
    let members =
        prepare_index_constituents_with_refs(store, date, &calendar, &securities, Some(audit))?;
    let manifest = store.publish_index_snapshot(Some(&previous), &listings, &bars, &members)?;
    log_progress(
        out,
        format_args!(
            "[build] index done (bars={}, constituents={})",
            bars.len(),
            index_constituent_count(&manifest)
        ),
    )?;
    Ok(())
}
fn index_verify(store: &DataStore, out: &mut impl Write) -> RunResult {
    log_progress(out, format_args!("[verify] index"))?;
    let bars = store.verify_index_daily_bar()?;
    store.verify_index_info()?;
    let manifest = store.read_manifest()?;
    let latest = manifest.latest_trade_date()?;
    let constituents = if manifest.tables.index_constituent.is_some()
        || store.read_security_info()?.iter().any(|s| {
            s.security_type == SecurityType::Index
                && s.list_date <= latest
                && (has_index_constituent_sources(s.security_id)
                    || broad_index_spec(s.security_id).is_none())
        }) {
        store.verify_index_constituent()?.len()
    } else {
        0
    };
    log_progress(
        out,
        format_args!(
            "[verify] index ok (bars={}, constituents={constituents})",
            bars.len(),
        ),
    )?;
    Ok(())
}

// Cached requests never invoke transport methods.
struct CachedBao;
impl BaoStockTransport for CachedBao {
    fn query_hs300(
        &mut self,
        _: TradeDate,
    ) -> Result<BaoStockSnapshot, qsuite_ingest::IngestError> {
        Err(qsuite_ingest::IngestError::Parse {
            source: "market".into(),
            detail: "unexpected snapshot request".into(),
        })
    }
}
fn market_fetch(
    http: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    store: &DataStore,
    date: TradeDate,
    force: bool,
    out: &mut impl Write,
) -> RunResult {
    let cache = RawCache::new(store.raw_dir());
    let seeds = build_security_seeds_from_raw(cache.root(), date)?;
    log_progress(
        out,
        format_args!("[fetch] market cutoff={date} securities={}", seeds.len()),
    )?;
    let mut config = BatchConfig::default();
    if http.config().min_domain_interval.is_zero() {
        config.source_intervals.clear();
    }
    let host = qsuite_ingest::BAOSTOCK_HOST;
    let limit = config.source_limits.get(host).copied().unwrap_or(1);
    let total_seeds = seeds.len();
    let target = if limit == 0 || total_seeds == 0 {
        0
    } else {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let checked = AtomicUsize::new(0);
        let needed = AtomicUsize::new(0);
        let next = AtomicUsize::new(0);
        let workers = total_seeds.min(8);
        let (tx, rx) = std::sync::mpsc::channel::<usize>();
        std::thread::scope(|scope| {
            let (needed_r, checked_r, next_r, cache_r, seeds_r) =
                (&needed, &checked, &next, &cache, seeds.as_slice());
            for _ in 0..workers {
                let tx = tx.clone();
                scope.spawn(move || {
                    while needed_r.load(Ordering::Relaxed) < limit {
                        let i = next_r.fetch_add(1, Ordering::Relaxed);
                        if i >= total_seeds {
                            break;
                        }
                        if market_needs_baostock(cache_r, &seeds_r[i..=i], date, force) {
                            needed_r.fetch_add(1, Ordering::Relaxed);
                        }
                        let done = checked_r.fetch_add(1, Ordering::Relaxed) + 1;
                        if done.is_multiple_of(2000) {
                            let _ = tx.send(done);
                        }
                    }
                });
            }
            drop(tx);
            for done in rx {
                let _ = log_progress(
                    out,
                    format_args!("[fetch] market checking cached daily_bar [{done}/{total_seeds}]"),
                );
            }
        });
        needed.load(Ordering::Relaxed).min(limit)
    };
    let mut clients: Vec<Box<dyn BaoStockTransport>> = Vec::new();
    if target > 0 {
        log_progress(out, format_args!("[fetch] market connecting baostock"))?;
        clients.push(factory()?);
        for _ in 1..target {
            let Ok(client) = factory() else { break };
            clients.push(client);
        }
        log_progress(
            out,
            format_args!(
                "[fetch] market baostock pool ready (connections={}/{target})",
                clients.len()
            ),
        )?;
    } else {
        clients.push(Box::new(CachedBao));
    }
    config.source_limits.insert(host.into(), clients.len());
    let ctx = MarketFetchContext {
        http,
        baostock: qsuite_ingest::BaoStockPool::owned(clients),
        cache: &cache,
        cutoff_date: date,
        force,
        config: &config,
        cancel_flag: Default::default(),
    };
    let (ctx_ref, seeds_ref) = (&ctx, seeds.as_slice());
    for stage in ["daily_bar", "corporate_action", "risk_history"] {
        log_progress(out, format_args!("[fetch] market {stage} start"))?;
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        let tx = Mutex::new(tx);
        let outcome = std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                let report = |p: BatchProgress<'_>| {
                    let line = match p.status {
                        BatchProgressStatus::Fetched => Some(format!(
                            "[fetch] market {stage} [{}/{}] (ok={}, skip={}, fail={}) {}",
                            p.done, p.total, p.succeeded, p.skipped, p.failed, p.key
                        )),
                        BatchProgressStatus::Failed(detail) => Some(format!(
                            "[fetch] market {stage} FAIL [{}/{}] {}: {detail}",
                            p.done, p.total, p.key
                        )),
                        BatchProgressStatus::Skipped
                            if p.skipped.is_multiple_of(2000) || p.done == p.total =>
                        {
                            Some(format!(
                                "[fetch] market {stage} cached [{}/{}] (ok={}, skip={}, fail={})",
                                p.done, p.total, p.succeeded, p.skipped, p.failed
                            ))
                        }
                        BatchProgressStatus::Skipped => None,
                    };
                    if let Some(line) = line {
                        let _ = tx.lock().unwrap().send(line);
                    }
                };
                match stage {
                    "daily_bar" => {
                        fetch_market_daily_bar_raw_with_progress(ctx_ref, seeds_ref, report)
                    }
                    "corporate_action" => {
                        fetch_market_corporate_action_raw_with_progress(ctx_ref, seeds_ref, report)
                    }
                    _ => fetch_market_risk_history_raw_with_progress(
                        ctx_ref,
                        seeds_ref,
                        &Default::default(),
                        report,
                    ),
                }
            });
            for line in rx {
                let _ = log_progress(out, format_args!("{line}"));
            }
            worker.join().unwrap()
        });
        let summary = format!(
            "[fetch] market {stage} (succeeded={}, skipped={}, failed={}, cancelled={})",
            outcome.succeeded,
            outcome.skipped,
            outcome.failed.len(),
            outcome.cancelled
        );
        log_progress(out, format_args!("{summary}"))?;
        if outcome.cancelled || !outcome.failed.is_empty() {
            return Err(format!("{summary} {:?}", outcome.failed).into());
        }
    }
    Ok(())
}
fn log_market_build_progress(out: &mut impl Write, ev: MarketBuildProgress) {
    match ev {
        MarketBuildProgress::FrozenPartition { year, frozen: true } => {
            let _ = log_progress(
                out,
                format_args!("[build] market frozen partition year={year}"),
            );
        }
        MarketBuildProgress::FrozenPartition { frozen: false, .. } => {}
        MarketBuildProgress::Reconciled {
            done,
            total,
            security_id,
            bars,
            actions,
        } if done == 1 || done.is_multiple_of(200) || done == total => {
            let _ = log_progress(
                out,
                format_args!(
                    "[build] market reconcile [{done}/{total}] {security_id} (bars={bars}, actions={actions})"
                ),
            );
        }
        MarketBuildProgress::Reconciled { .. } => {}
        MarketBuildProgress::Sorting {
            partitions,
            actions,
        } => {
            let _ = log_progress(
                out,
                format_args!("[build] market sorting (partitions={partitions}, actions={actions})"),
            );
        }
    }
}
fn load_market_patches(patch_dir: Option<&Path>) -> Result<MarketPatchSet, Box<dyn Error>> {
    match patch_dir {
        Some(dir) => Ok(MarketPatchSet::load_from_dir(dir)?),
        None => Ok(MarketPatchSet::embedded()?),
    }
}

fn market_build(
    store: &DataStore,
    date: TradeDate,
    force: bool,
    patches: &MarketPatchSet,
    audit: &mut AuditLog,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[build] market cutoff={date}"))?;
    let out_ref = std::cell::RefCell::new(&mut *out);
    let (actions, _, manifest) = build_market_tables_with_patches(
        store,
        date,
        force,
        patches,
        Some(audit),
        |ev| log_market_build_progress(&mut *out_ref.borrow_mut(), ev),
        |detail| {
            let _ = log_progress(
                &mut *out_ref.borrow_mut(),
                format_args!("[build] market staging {detail}"),
            );
        },
    )?;
    log_progress(
        out,
        format_args!(
            "[build] market done (actions={}, partitions={})",
            actions.len(),
            manifest.tables.daily_bar.as_ref().unwrap().partitions.len()
        ),
    )?;
    Ok(())
}
fn market_verify(store: &DataStore, out: &mut impl Write) -> RunResult {
    log_progress(out, format_args!("[verify] market corporate_action"))?;
    let actions = store.verify_corporate_action()?;
    let bars = store.verify_daily_bar_with_progress(|idx, total, year, rows| {
        let _ = log_progress(
            out,
            format_args!("[verify] market daily_bar [{idx}/{total}] year={year} (rows={rows})"),
        );
    })?;
    log_progress(
        out,
        format_args!(
            "[verify] market ok (actions={}, bars={})",
            actions.len(),
            bars.len()
        ),
    )?;
    Ok(())
}

fn industry_fetch_with_securities(
    http: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    store: &DataStore,
    securities: &[qsuite_core::SecurityInfo],
    date: TradeDate,
    force: bool,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[fetch] industry cutoff={date}"))?;
    fetch_industry_raw_with_progress(
        http,
        factory,
        &RawCache::new(store.raw_dir()),
        securities,
        date,
        force,
        |p| {
            if !p.skipped {
                let _ = log_progress(
                    out,
                    format_args!("[fetch] industry {} [{}] {}", p.stage, p.index, p.rel_path),
                );
            }
        },
    )?;
    log_progress(out, format_args!("[fetch] industry done"))?;
    Ok(())
}
fn industry_fetch(
    http: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    store: &DataStore,
    date: TradeDate,
    force: bool,
    out: &mut impl Write,
) -> RunResult {
    let securities = match store.read_manifest() {
        Ok(m) if m.tables.security_info.is_some() => store.read_security_info()?,
        Ok(_) | Err(qsuite_store::StoreError::ManifestNotFound(_)) => {
            prepare_security_info_from_raw(&store.raw_dir(), date, None)?
        }
        Err(e) => return Err(e.into()),
    };
    industry_fetch_with_securities(http, factory, store, &securities, date, force, out)
}
fn industry_build(
    store: &DataStore,
    date: TradeDate,
    audit: &mut AuditLog,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[build] industry cutoff={date}"))?;
    let securities = store.read_security_info()?;
    let rows = prepare_security_industry(
        &RawCache::new(store.raw_dir()),
        &securities,
        date,
        Some(audit),
    )?;
    store.publish_security_industry(&rows)?;
    log_progress(
        out,
        format_args!("[build] industry done (rows={})", rows.len()),
    )?;
    Ok(())
}
fn industry_verify(store: &DataStore, out: &mut impl Write) -> RunResult {
    log_progress(out, format_args!("[verify] industry"))?;
    let rows = store.verify_security_industry()?;
    log_progress(
        out,
        format_args!("[verify] industry ok (rows={})", rows.len()),
    )?;
    Ok(())
}
fn share_capital_fetch(
    http: &HttpClient,
    store: &DataStore,
    date: TradeDate,
    force: bool,
    securities: Option<&[SecurityInfo]>,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[fetch] share-capital cutoff={date}"))?;
    fetch_share_capital_raw(http, store, date, force, securities)?;
    log_progress(out, format_args!("[fetch] share-capital done"))?;
    Ok(())
}

fn share_capital_build(
    store: &DataStore,
    date: TradeDate,
    audit: &mut AuditLog,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[build] share-capital cutoff={date}"))?;
    let rows = build_share_capital(store, date, Some(audit))?;
    log_progress(
        out,
        format_args!("[build] share-capital done (rows={})", rows.len()),
    )?;
    Ok(())
}

fn share_capital_verify(store: &DataStore, out: &mut impl Write) -> RunResult {
    let rows = store.verify_share_capital()?;
    log_progress(
        out,
        format_args!("[verify] share-capital ok (rows={})", rows.len()),
    )?;
    Ok(())
}

fn etf_nav_fetch(
    http: &HttpClient,
    store: &DataStore,
    date: TradeDate,
    force: bool,
    securities: Option<&[SecurityInfo]>,
    out: &mut impl Write,
) -> RunResult {
    log_progress(out, format_args!("[fetch] etf-nav cutoff={date}"))?;
    fetch_etf_nav_raw(http, store, date, force, securities)?;
    log_progress(out, format_args!("[fetch] etf-nav done"))?;
    Ok(())
}

fn etf_nav_build(store: &DataStore, date: TradeDate, out: &mut impl Write) -> RunResult {
    log_progress(out, format_args!("[build] etf-nav cutoff={date}"))?;
    let rows = build_etf_nav(store, date)?;
    log_progress(
        out,
        format_args!("[build] etf-nav done (rows={})", rows.len()),
    )?;
    Ok(())
}

fn etf_nav_verify(store: &DataStore, out: &mut impl Write) -> RunResult {
    let rows = store.verify_etf_nav()?;
    log_progress(
        out,
        format_args!("[verify] etf-nav ok (rows={})", rows.len()),
    )?;
    Ok(())
}

/// Prepare against the new calendar without exposing its watermark to readers
/// until the matching index, corporate actions and yearly partitions are ready.
#[allow(clippy::too_many_arguments)]
fn advance_snapshot(
    store: &DataStore,
    previous: Option<&Manifest>,
    base_id: Option<&str>,
    date: TradeDate,
    force: bool,
    patches: &MarketPatchSet,
    fetch: Option<(&HttpClient, &mut BaoStockFactory<'_>)>,
    mut extension: Option<crate::tushare_runner::Extension>,
    live_stderr: bool,
    out: &mut impl Write,
) -> RunResult {
    let command = if fetch.is_some() { "sync" } else { "build" };
    with_audit(store, command, &date.to_string(), |audit| {
        let mut fetch = fetch;
        if let Some((http, _)) = &fetch {
            stage_fetch(http, store, date, force, out)?;
        }
        log_progress(out, format_args!("[build] calendar cutoff={date}"))?;
        let calendar = qsuite_ingest::prepare_calendar(store, date, Some(audit))?;
        if let Some((http, _)) = &fetch {
            security_fetch(http, store, date, force, out)?;
        }
        log_progress(out, format_args!("[build] security cutoff={date}"))?;
        let securities = prepare_security_info_from_raw(&store.raw_dir(), date, Some(audit))?;
        let indices: Vec<_> = securities
            .iter()
            .filter(|s| s.security_type == SecurityType::Index && s.list_date <= date)
            .map(|s| (s.security_id, s.list_date))
            .collect();
        let index = if indices.is_empty() {
            log_progress(
                out,
                format_args!("[index] skipped (no listed index on/before cutoff)"),
            )?;
            None
        } else {
            if let Some((http, factory)) = &mut fetch {
                fetch_indices(
                    http,
                    factory,
                    &RawCache::new(store.raw_dir()),
                    indices,
                    date,
                    force,
                    out,
                )?;
            }
            log_progress(out, format_args!("[build] index cutoff={date}"))?;
            Some((
                prepare_index_daily_bars_with_refs(
                    store,
                    date,
                    &calendar,
                    &securities,
                    Some(audit),
                )?,
                prepare_index_constituents_with_refs(
                    store,
                    date,
                    &calendar,
                    &securities,
                    Some(audit),
                )?,
            ))
        };
        let sync = fetch.is_some();
        let cache = RawCache::new(store.raw_dir());
        let prepare_industry = |audit: &mut AuditLog, out: &mut _| {
            log_progress(out, format_args!("[build] industry cutoff={date}"))?;
            prepare_security_industry(&cache, &securities, date, Some(audit))
        };
        let industry = (!sync).then(|| prepare_industry(audit, out)).transpose()?;
        if let Some((http, factory)) = &mut fetch {
            market_fetch(http, factory, store, date, force, out)?;
        }
        let rebuild = force
            || previous.is_some_and(|prev| {
                prev.latest_trade_date()
                    .is_ok_and(|latest| calendar.last() < latest)
            });
        log_progress(out, format_args!("[build] market cutoff={date}"))?;
        let (actions, years) = prepare_market_tables_with_patches(
            store,
            date,
            rebuild,
            &calendar,
            patches,
            Some(audit),
            |ev| log_market_build_progress(out, ev),
        )?;
        if let Some((http, factory)) = fetch {
            industry_fetch_with_securities(http, factory, store, &securities, date, force, out)?;
            share_capital_fetch(http, store, date, force, Some(&securities), out)?;
            etf_nav_fetch(http, store, date, force, Some(&securities), out)?;
        }
        let industry = industry.map_or_else(|| prepare_industry(audit, out), Ok)?;
        log_progress(out, format_args!("[build] share-capital cutoff={date}"))?;
        let share_capital =
            prepare_share_capital(&cache, &securities, date, calendar.last(), Some(audit))?;
        log_progress(out, format_args!("[build] etf-nav cutoff={date}"))?;
        let etf_nav = prepare_etf_nav(&cache, &securities, date, &calendar)?;

        let ts_datasets = if let Some(ext) = extension.as_mut() {
            let ds = ext.resolve_datasets(store, previous)?;
            if sync {
                ext.fetch_datasets(store, &ds, Some(&calendar), audit, live_stderr)?;
            }
            ds
        } else {
            Vec::new()
        };

        // Single atomic PublishSession covering core + all enabled Tushare extension tables.
        let mut session = store.begin_publish()?;
        let live_id = store.current_manifest_id()?;
        if live_id.as_deref() != base_id {
            return Err("snapshot changed during build; retry against the latest baseline".into());
        }
        let mut manifest = match previous {
            Some(prev) => prev.clone(),
            None => Manifest {
                schema_version: qsuite_store::CURRENT_SCHEMA_VERSION,
                generated_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                calendar_start_date: qsuite_core::CALENDAR_START_DATE.to_string(),
                latest_trade_date: calendar.last().to_string(),
                tables: qsuite_store::ManifestTables::default(),
            },
        };
        store.stage_snapshot_into(
            &mut session,
            &mut manifest,
            qsuite_store::SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                index: index
                    .as_ref()
                    .map(|(bars, members)| (bars.as_slice(), members.as_slice())),
                actions: &actions,
                bars_by_year: &years,
                industry: Some(&industry),
            },
            Some(&share_capital),
            Some(&etf_nav),
            rebuild,
            |detail| {
                let _ = log_progress(out, format_args!("[build] staging {detail}"));
            },
        )?;
        if let Some(ext) = extension.as_ref()
            && !ts_datasets.is_empty()
        {
            ext.stage_datasets(store, &mut session, &mut manifest, &ts_datasets, audit)?;
        }
        let manifest = session.commit_checked(manifest, |candidate| {
            if candidate.tables.security_industry.is_some() {
                let _ = log_progress(
                    out,
                    format_args!("[build] staging snapshot_cross_table_verify"),
                );
                store.inspect_snapshot(candidate)?.into_checked()?;
            } else {
                store.validate_retained_tushare(candidate, &calendar, &securities)?;
            }
            Ok(())
        })?;
        log_progress(
            out,
            format_args!(
                "[build] calendar done (rows={}, latest_trade_date={})",
                calendar.len(),
                calendar.last()
            ),
        )?;
        log_progress(
            out,
            format_args!("[build] security done (rows={})", securities.len()),
        )?;
        if let Some((bars, _)) = &index {
            log_progress(
                out,
                format_args!(
                    "[build] index done (bars={}, constituents={})",
                    bars.len(),
                    index_constituent_count(&manifest)
                ),
            )?;
        }
        log_progress(
            out,
            format_args!(
                "[build] market done (actions={}, partitions={})",
                actions.len(),
                manifest.tables.daily_bar.as_ref().unwrap().partitions.len()
            ),
        )?;
        log_progress(
            out,
            format_args!("[build] industry done (rows={})", industry.len()),
        )?;
        log_progress(
            out,
            format_args!("[build] share-capital done (rows={})", share_capital.len()),
        )?;
        log_progress(
            out,
            format_args!("[build] etf-nav done (rows={})", etf_nav.len()),
        )?;
        if !ts_datasets.is_empty() {
            crate::tushare_runner::Extension::log_staged(&manifest, &ts_datasets, out)?;
        }
        drop(years);
        if sync {
            full_verify(
                store,
                Some(audit),
                VerifyOptions {
                    allow_coverage_lag: extension.as_ref().is_some_and(|e| e.allow_coverage_lag()),
                },
                out,
                VerifyProgress::SameAsOut,
            )?;
            log_progress(
                out,
                format_args!(
                    "[verify] calendar ok (rows={}, {}..={})",
                    calendar.len(),
                    calendar.first(),
                    calendar.last()
                ),
            )?;
            log_progress(
                out,
                format_args!("[verify] security ok (rows={})", securities.len()),
            )?;
            if let Some((bars, _)) = index {
                log_progress(
                    out,
                    format_args!(
                        "[verify] index ok (bars={}, constituents={})",
                        bars.len(),
                        index_constituent_count(&manifest)
                    ),
                )?;
            }
            log_progress(
                out,
                format_args!(
                    "[verify] market ok (actions={}, bars={})",
                    actions.len(),
                    manifest.tables.daily_bar.as_ref().unwrap().row_count
                ),
            )?;
            log_progress(
                out,
                format_args!("[verify] industry ok (rows={})", industry.len()),
            )?;
            log_progress(
                out,
                format_args!("[verify] share-capital ok (rows={})", share_capital.len()),
            )?;
            log_progress(
                out,
                format_args!("[verify] etf-nav ok (rows={})", etf_nav.len()),
            )?;
            if let Some(ext) = extension.as_ref() {
                ext.verify_datasets(store, &ts_datasets, out)?;
            }
        }
        Ok(())
    })
}
fn dispatch<'a>(
    cli: Cli,
    now: DateTime<Utc>,
    client: impl Fn() -> &'a HttpClient + Copy,
    factory: &mut BaoStockFactory<'_>,
    out: &mut impl Write,
    live_stderr: bool,
) -> RunResult {
    if cli.market == CliMarket::Crypto {
        return crate::crypto_runner::dispatch_crypto(cli, now, client, out);
    }
    let (config_file, location) = config::load(cli.config)?;
    let layout = config::resolve_layout(location, config_file.paths)?;
    let store = DataStore::new(layout.market_dir());
    match &cli.command {
        Command::Fetch { symbols, .. }
        | Command::Build { symbols, .. }
        | Command::Sync { symbols, .. }
            if !symbols.is_empty() =>
        {
            return Err("flag --symbol requires --market crypto".into());
        }
        _ => {}
    }
    if matches!(
        &cli.command,
        Command::Sync {
            only: Some(Dataset::Cne5),
            ..
        } | Command::Fetch {
            only: Some(Dataset::Cne5),
            ..
        }
    ) {
        return Err("CNE5 is an offline dataset, use qdata build --only cne5".into());
    }
    match cli.command {
        Command::Gc {
            min_age_secs,
            dry_run,
            keep_history,
        } => {
            if min_age_secs < crate::cli::DEFAULT_GC_MIN_AGE_SECS {
                return Err(format!(
                    "--min-age-secs must be at least {} (24 hours)",
                    crate::cli::DEFAULT_GC_MIN_AGE_SECS
                )
                .into());
            }
            if !dry_run {
                layout.require_writable_market()?;
            }
            layout.check_no_legacy_split_dbs()?;
            let _instance_lock = if dry_run {
                None
            } else {
                Some(qsuite_storage::fs::InstanceLock::acquire(
                    &layout,
                    now,
                    env!("CARGO_PKG_VERSION"),
                    std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
                )?)
            };
            let db_path = layout.db_path();
            let sqlite_cfg = qsuite_storage::sqlite::SqliteConfig::from(&config_file.storage);
            let load_pins =
                || -> Result<std::collections::HashSet<String>, qsuite_store::StoreError> {
                    if db_path.try_exists().map_err(qsuite_store::StoreError::Io)? {
                        let mut conn =
                            qsuite_storage::sqlite::open_read_only(&db_path, &sqlite_cfg).map_err(
                                |e| {
                                    qsuite_store::StoreError::InvariantViolation(format!(
                                        "open read-only db for GC pins: {e}"
                                    ))
                                },
                            )?;
                        let version = qsuite_storage::sqlite::validate_migrations(
                            &mut conn,
                            "tasks",
                            qsuite_storage::tasks::TASK_MIGRATIONS,
                        )
                        .map_err(|e| {
                            qsuite_store::StoreError::InvariantViolation(format!(
                                "validate tasks schema for GC pins: {e}"
                            ))
                        })?;
                        if version != qsuite_storage::tasks::TASK_MIGRATIONS.len() as i64 {
                            return Err(qsuite_store::StoreError::InvariantViolation(
                                "tasks storage schema is not up to date".into(),
                            ));
                        }
                        let tx = conn.unchecked_transaction().map_err(|e| {
                            qsuite_store::StoreError::InvariantViolation(format!(
                                "begin read tx for GC pins: {e}"
                            ))
                        })?;
                        qsuite_storage::tasks::TaskStore::persistent_pinned_manifests_in(&tx)
                            .map_err(|e| {
                                qsuite_store::StoreError::InvariantViolation(format!(
                                    "read persistent market pins: {e}"
                                ))
                            })
                    } else if layout.market_source != qsuite_storage::PathSource::Derived
                        && !dry_run
                    {
                        Err(qsuite_store::StoreError::InvariantViolation(
                        "cannot run offline GC on explicit market_dir without a corresponding qsuite.db".into(),
                    ))
                    } else {
                        Ok(std::collections::HashSet::new())
                    }
                };
            let cfg = qsuite_store::MarketGcConfig {
                keep_history: keep_history.unwrap_or(config_file.storage.market_snapshots_keep),
                min_age: Duration::from_secs(min_age_secs),
            };
            let now_sys = SystemTime::from(now);
            let summary = if dry_run {
                let pins = load_pins()?;
                qsuite_store::plan_market_gc_at(store.root(), cfg, now_sys, &pins)?
            } else {
                qsuite_store::execute_market_gc_coordinated(store.root(), cfg, now_sys, || {
                    Ok::<_, qsuite_store::StoreError>((load_pins()?, ()))
                })?
            };
            if config_file.storage.backup_enabled {
                layout.check_backup_isolation()?;
            }
            let archive = config_file
                .storage
                .backup_enabled
                .then(|| qsuite_store::ArchiveStore::new(&layout.backup_dir));
            let raw_report = qsuite_ingest::maintain_raw_cache(
                &store.raw_dir(),
                now,
                archive.as_ref(),
                true,
                dry_run,
            )?;
            let log_report = qsuite_ingest::maintain_audit_logs(
                &store.logs_dir(),
                now,
                archive.as_ref(),
                true,
                dry_run,
            )?;
            writeln!(
                out,
                "command=gc dry_run={dry_run} removed_files={} reclaimed_bytes={} pruned_manifests={} removed_staging={} raw_compressed={} raw_deleted={} raw_uneligible_bytes={} logs_sealed={} logs_deleted={} logs_uneligible_bytes={}",
                summary.parquet_orphans.count,
                summary.parquet_orphans.bytes,
                summary.expired_manifests.count,
                summary.stale_staging.count,
                raw_report.compressed_files,
                raw_report.deleted_generations,
                raw_report.uneligible_bytes,
                log_report.sealed_segments,
                log_report.deleted_segments,
                log_report.uneligible_bytes,
            )?;
            for (reason, cat) in &summary.retained_reasons {
                writeln!(
                    out,
                    "retained reason={reason} count={} bytes={}",
                    cat.count, cat.bytes
                )?;
            }
            for warning in summary
                .warnings
                .iter()
                .chain(&raw_report.warnings)
                .chain(&log_report.warnings)
            {
                writeln!(out, "warning: {warning}")?;
            }
            Ok(())
        }
        Command::Verify {
            only,
            allow_coverage_lag,
        } if layout.market_read_only => verify_command(
            &store,
            only,
            VerifyOptions { allow_coverage_lag },
            out,
            live_stderr,
            false,
        ),
        command => {
            if !matches!(command, Command::Verify { .. } | Command::Status) {
                layout.require_writable_market()?;
            }
            if crate::intraday_runner::try_run(
                &command,
                &store,
                config_file
                    .intraday
                    .as_ref()
                    .unwrap_or(&config::IntradayConfig::default()),
                layout.config_path.as_deref(),
                now,
                client,
                factory,
                out,
            )? {
                return Ok(());
            }
            if crate::ownership_runner::try_run(
                &command,
                &store,
                config_file
                    .ownership
                    .as_ref()
                    .unwrap_or(&config::OwnershipConfig::default()),
                config_file
                    .tushare
                    .as_ref()
                    .unwrap_or(&config::TushareConfig::default()),
                layout.config_path.as_deref(),
                now,
                out,
            )? {
                return Ok(());
            }
            let extension = crate::tushare_runner::extension(
                &command,
                config_file.tushare.unwrap_or_default(),
                now,
            )?;
            if let Some(mut extension) = extension {
                if extension.explicit() {
                    return extension.run(&store, out, live_stderr);
                }
                extension.fetch_index_daily(&store, out)?;
                if matches!(
                    &command,
                    Command::Build { only: None, .. } | Command::Sync { only: None, .. }
                ) {
                    return run_command(
                        command,
                        &store,
                        now,
                        client,
                        factory,
                        Some(extension),
                        out,
                        live_stderr,
                    );
                }
                run_command(
                    command,
                    &store,
                    now,
                    client,
                    factory,
                    None,
                    out,
                    live_stderr,
                )?;
                return extension.run(&store, out, live_stderr);
            }
            run_command(
                command,
                &store,
                now,
                client,
                factory,
                None,
                out,
                live_stderr,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_command<'a>(
    mut command: Command,
    store: &DataStore,
    now: DateTime<Utc>,
    client: impl Fn() -> &'a HttpClient + Copy,
    factory: &mut BaoStockFactory<'_>,
    extension: Option<crate::tushare_runner::Extension>,
    out: &mut impl Write,
    live_stderr: bool,
) -> RunResult {
    fn selection(command: &mut Command) -> Option<&mut Option<Dataset>> {
        match command {
            Command::Fetch { only, .. }
            | Command::Build { only, .. }
            | Command::Sync { only, .. } => Some(only),
            _ => None,
        }
    }
    if let Command::Build {
        only: None,
        cutoff,
        force,
        patch_dir,
        ..
    }
    | Command::Sync {
        only: None,
        cutoff,
        force,
        patch_dir,
        ..
    } = &command
    {
        let patches = load_market_patches(patch_dir.as_deref())?;
        let date = resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?;
        let sync = matches!(command, Command::Sync { .. });
        let base_id = store.current_manifest_id()?;
        let previous = base_id
            .as_ref()
            .map(|_| store.read_manifest())
            .transpose()?;
        let fetch = sync.then(|| (client(), factory));
        return advance_snapshot(
            store,
            previous.as_ref(),
            base_id.as_deref(),
            date,
            *force,
            &patches,
            fetch,
            extension,
            live_stderr,
            out,
        );
    }
    if let Some(only @ None) = selection(&mut command) {
        *only = Some(Dataset::Calendar);
        run_command(
            command.clone(),
            store,
            now,
            client,
            factory,
            None,
            out,
            live_stderr,
        )?;
        *selection(&mut command).expect("dataset command") = Some(Dataset::Security);
        run_command(
            command.clone(),
            store,
            now,
            client,
            factory,
            None,
            out,
            live_stderr,
        )?;
        let date = match &command {
            Command::Build { cutoff, .. }
            | Command::Fetch { cutoff, .. }
            | Command::Sync { cutoff, .. } => {
                resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?
            }
            _ => unreachable!(),
        };
        if listed_indices(store, date)?.is_empty() {
            writeln!(out, "[index] skipped (no listed index on/before cutoff)")?;
        } else {
            *selection(&mut command).expect("dataset command") = Some(Dataset::Index);
            run_command(
                command.clone(),
                store,
                now,
                client,
                factory,
                None,
                out,
                live_stderr,
            )?;
        }
        *selection(&mut command).expect("dataset command") = Some(Dataset::Market);
        run_command(
            command.clone(),
            store,
            now,
            client,
            factory,
            None,
            out,
            live_stderr,
        )?;
        if let Command::Fetch { force, .. } = command {
            return with_audit(store, "fetch", &date.to_string(), |_| {
                let securities = prepare_security_info_from_raw(&store.raw_dir(), date, None)?;
                industry_fetch_with_securities(
                    client(),
                    factory,
                    store,
                    &securities,
                    date,
                    force,
                    out,
                )?;
                share_capital_fetch(client(), store, date, force, Some(&securities), out)?;
                etf_nav_fetch(client(), store, date, force, Some(&securities), out)
            });
        }
        *selection(&mut command).expect("dataset command") = Some(Dataset::Industry);
        run_command(
            command.clone(),
            store,
            now,
            client,
            factory,
            None,
            out,
            live_stderr,
        )?;
        *selection(&mut command).expect("dataset command") = Some(Dataset::ShareCapital);
        run_command(
            command.clone(),
            store,
            now,
            client,
            factory,
            None,
            out,
            live_stderr,
        )?;
        *selection(&mut command).expect("dataset command") = Some(Dataset::EtfNav);
        if let Command::Sync {
            allow_coverage_lag, ..
        } = command
        {
            run_command(command, store, now, client, factory, None, out, live_stderr)?;
            return with_audit(store, "sync", &date.to_string(), |audit| {
                full_verify(
                    store,
                    Some(audit),
                    VerifyOptions { allow_coverage_lag },
                    out,
                    VerifyProgress::SameAsOut,
                )
            });
        }
    }
    let resolve = |args: CutoffArgs| {
        if args.until_utc.is_some() || args.until_latest.is_some() {
            return Err(Box::<dyn Error>::from(
                "flags --until-utc and --until-latest require --market crypto",
            ));
        }
        resolve_cutoff_date(now, args.include_today, args.until).map_err(Into::into)
    };
    match command {
        Command::Fetch {
            only,
            cutoff,
            force,
            ..
        } => {
            let date = resolve(cutoff)?;
            with_audit(store, "fetch", &date.to_string(), |_| {
                if only == Some(Dataset::EtfNav) {
                    return etf_nav_fetch(client(), store, date, force, None, out);
                }
                if only == Some(Dataset::ShareCapital) {
                    return share_capital_fetch(client(), store, date, force, None, out);
                }
                if only == Some(Dataset::Industry) {
                    return industry_fetch(client(), factory, store, date, force, out);
                }
                if only == Some(Dataset::Market) {
                    return market_fetch(client(), factory, store, date, force, out);
                }
                if only == Some(Dataset::Index) {
                    return index_fetch(client(), factory, store, date, force, out);
                }
                if only == Some(Dataset::Security) {
                    return security_fetch(client(), store, date, force, out);
                }
                let r = stage_fetch(client(), store, date, force, out)?;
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
            force,
            patch_dir,
            ..
        } => {
            let date = resolve(cutoff)?;
            let patches = if only == Some(Dataset::Market) {
                Some(load_market_patches(patch_dir.as_deref())?)
            } else {
                None
            };
            with_audit(store, "build", &date.to_string(), |audit| {
                if only == Some(Dataset::Cne5) {
                    if patch_dir.is_some() {
                        return Err("CNE5 does not support --patch-dir".into());
                    }
                    return crate::cne5::build(store, date, force, out);
                }
                if only == Some(Dataset::EtfNav) {
                    return etf_nav_build(store, date, out);
                }
                if only == Some(Dataset::ShareCapital) {
                    return share_capital_build(store, date, audit, out);
                }
                if only == Some(Dataset::Industry) {
                    return industry_build(store, date, audit, out);
                }
                if only == Some(Dataset::Market) {
                    return market_build(store, date, force, patches.as_ref().unwrap(), audit, out);
                }
                if only == Some(Dataset::Index) {
                    return index_build(store, date, audit, out);
                }
                if only == Some(Dataset::Security) {
                    return security_build(store, date, audit, out);
                }
                let (cal, manifest) = stage_build(store, date, audit, out)?;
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
        Command::Verify {
            only,
            allow_coverage_lag,
        } => verify_command(
            store,
            only,
            VerifyOptions { allow_coverage_lag },
            out,
            live_stderr,
            true,
        ),
        Command::Sync {
            only,
            cutoff,
            force,
            patch_dir,
            ..
        } => {
            let date = resolve(cutoff)?;
            let patches = if only == Some(Dataset::Market) {
                Some(load_market_patches(patch_dir.as_deref())?)
            } else {
                None
            };
            with_audit(store, "sync", &date.to_string(), |audit| {
                if only == Some(Dataset::EtfNav) {
                    etf_nav_fetch(client(), store, date, force, None, out)?;
                    etf_nav_build(store, date, out)?;
                    return etf_nav_verify(store, out);
                }
                if only == Some(Dataset::ShareCapital) {
                    share_capital_fetch(client(), store, date, force, None, out)?;
                    share_capital_build(store, date, audit, out)?;
                    return share_capital_verify(store, out);
                }
                if only == Some(Dataset::Industry) {
                    industry_fetch(client(), factory, store, date, force, out)?;
                    industry_build(store, date, audit, out)?;
                    return industry_verify(store, out);
                }
                if only == Some(Dataset::Market) {
                    market_fetch(client(), factory, store, date, force, out)?;
                    market_build(store, date, force, patches.as_ref().unwrap(), audit, out)?;
                    return market_verify(store, out);
                }
                if only == Some(Dataset::Index) {
                    index_fetch(client(), factory, store, date, force, out)?;
                    index_build(store, date, audit, out)?;
                    return index_verify(store, out);
                }
                if only == Some(Dataset::Security) {
                    security_fetch(client(), store, date, force, out)?;
                    security_build(store, date, audit, out)?;
                    return security_verify(store, out);
                }
                let r = stage_fetch(client(), store, date, force, out)?;
                stage_build(store, date, audit, out)?;
                let cal = stage_verify(store, out)?;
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
        Command::Status => status(store, out),
        Command::Gc { .. } => unreachable!("handled in dispatch"),
    }
}

fn verify_command(
    store: &DataStore,
    only: Option<Dataset>,
    options: VerifyOptions,
    out: &mut impl Write,
    live_stderr: bool,
    audit_enabled: bool,
) -> RunResult {
    let mut verify = |audit: Option<&mut AuditLog>| {
        if only.is_none() {
            let mut stderr = io::stderr().lock();
            let progress = if live_stderr {
                VerifyProgress::Other(&mut stderr)
            } else {
                VerifyProgress::None
            };
            return full_verify(store, audit, options, out, progress);
        }
        if let Some(dataset) = only.filter(|dataset| crate::tushare_runner::is_tushare(*dataset)) {
            return crate::tushare_runner::verify(store, &[dataset], options, out);
        }
        if let Some(dataset) = only.filter(|dataset| crate::intraday_runner::is_intraday(*dataset))
        {
            return crate::intraday_runner::verify_dataset(store, dataset, options, out);
        }
        if only.is_some_and(crate::ownership_runner::is_ownership) {
            return crate::ownership_runner::verify_ownership(store, out);
        }
        if only == Some(Dataset::Cne5) {
            return crate::cne5::verify(store, out);
        }
        if only == Some(Dataset::EtfNav) {
            return etf_nav_verify(store, out);
        }
        if only == Some(Dataset::ShareCapital) {
            return share_capital_verify(store, out);
        }
        if only == Some(Dataset::Industry) {
            return industry_verify(store, out);
        }
        if only == Some(Dataset::Market) {
            return market_verify(store, out);
        }
        if only == Some(Dataset::Index) {
            return index_verify(store, out);
        }
        if only == Some(Dataset::Security) {
            return security_verify(store, out);
        }
        let cal = stage_verify(store, out)?;
        writeln!(
            out,
            "command=verify rows={} start={} latest={}",
            cal.len(),
            cal.first(),
            cal.last()
        )?;
        Ok(())
    };
    let logs_dir = store.logs_dir();
    if !audit_enabled || !logs_dir.is_dir() {
        return verify(None);
    }
    let label = store
        .read_manifest()
        .map(|m| m.latest_trade_date)
        .unwrap_or_default();
    audit_run(&logs_dir, "verify", &label, |audit| verify(Some(audit)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_fetch_selection_includes_registrations_missing_from_legacy_security_info() {
        let tmp = tempfile::tempdir().unwrap();
        let store = DataStore::new(tmp.path());
        let cutoff: TradeDate = "2014-10-17".parse().unwrap();
        let calendar =
            TradingCalendar::new(vec![qsuite_core::CALENDAR_START_DATE, cutoff]).unwrap();
        store.publish_trading_calendar(&calendar).unwrap();
        let mut legacy: Vec<_> = broad_based_indices(cutoff)
            .unwrap()
            .into_iter()
            .filter(|s| has_index_constituent_sources(s.security_id))
            .collect();
        legacy.insert(
            0,
            SecurityInfo::index(
                "000001.SH".parse().unwrap(),
                "上证指数",
                calendar.first(),
                None,
            )
            .unwrap(),
        );
        store.publish_security_info(&legacy).unwrap();

        let indices = listed_indices(&store, cutoff).unwrap();
        assert_eq!(
            indices
                .into_iter()
                .map(|(id, _)| id.to_string())
                .collect::<Vec<_>>(),
            [
                "000001.SH",
                "000016.SH",
                "000300.SH",
                "000852.SH",
                "000905.SH",
                "000906.SH",
                "000922.CSI",
                "399006.SZ",
                "H00300.CSI",
                "H00852.CSI",
                "H00905.CSI",
                "H00922.CSI",
                "H20269.CSI",
                "H30269.CSI"
            ],
        );
    }

    #[test]
    fn byte_units_and_rounding() {
        for (bytes, expected) in [
            (0, "0 B"),
            (1023, "1023 B"),
            (1024, "1.0 KiB"),
            (1535, "1.5 KiB"),
            (1 << 20, "1.00 MiB"),
            (1_568_000, "1.50 MiB"),
            (1 << 30, "1.00 GiB"),
            (u64::MAX, "17179869184.00 GiB"),
        ] {
            assert_eq!(format_bytes(bytes), expected);
        }
    }

    #[test]
    fn download_line_displays_only_valid_percentages() {
        for (total, expected) in [
            (Some(3), "3 B (66%)"),
            (None, "?"),
            (Some(1), "?"),
            (Some(0), "?"),
        ] {
            let p = DownloadProgress {
                url: "test",
                downloaded: 2,
                total,
                bytes_per_sec: 1024,
                finished: false,
            };
            assert_eq!(
                format_download_line(p, 12),
                format!("[download] 2 B / {expected}  1.0 KiB/s  session=12 B")
            );
        }
    }
}
