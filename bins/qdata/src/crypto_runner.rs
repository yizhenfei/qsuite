use std::error::Error;
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use qsuite_core::{BarInterval, BarTime, DAY_MS};
use qsuite_ingest::crypto::{CryptoFetchOptions, build_crypto_snapshot, fetch_crypto_raw};
use qsuite_ingest::{AuditEvent, AuditLog, HttpClient, RawCache};
use qsuite_storage::config;
use qsuite_store::{CryptoDataStore, gc_unreferenced_crypto_parquet, verify_crypto};

use crate::cli::{Cli, Command, CutoffArgs};

pub fn resolve_crypto_cutoff_ms(
    cutoff: &CutoffArgs,
    now_utc: DateTime<Utc>,
) -> Result<i64, String> {
    if cutoff.include_today || cutoff.until.is_some() {
        return Err(
            "flags --include-today and --until are only valid for --market cn-a; use --until-utc or --until-latest for --market crypto".into(),
        );
    }
    if cutoff.until_utc.is_some() && cutoff.until_latest.is_some() {
        return Err("cannot combine --until-utc and --until-latest".into());
    }
    let now_ms = now_utc.timestamp_millis();
    let ms = if let Some(raw) = &cutoff.until_utc {
        let parsed = BarTime::parse_utc_iso(raw)
            .map_err(|e| format!("invalid --until-utc {raw:?}: {e}"))?
            .as_millis();
        if !BarInterval::M1.is_aligned(parsed) {
            return Err(format!("--until-utc {raw:?} must align to 1m boundary"));
        }
        if parsed > BarInterval::M1.align_floor(now_ms) {
            return Err(format!(
                "--until-utc {raw:?} cannot be in the future (now={})",
                BarTime::from_millis(now_ms).format_utc_iso()
            ));
        }
        parsed
    } else if let Some(latest) = cutoff.until_latest {
        latest.into_interval().align_floor(now_ms)
    } else {
        // Default: previous completed UTC midnight (`00:00:00Z` of today UTC).
        now_ms.div_euclid(DAY_MS) * DAY_MS
    };
    Ok(ms)
}

fn resolve_symbols(cli_symbols: &[String], configured: &[String]) -> Result<Vec<String>, String> {
    let list = if cli_symbols.is_empty() {
        configured.to_vec()
    } else {
        cli_symbols
            .iter()
            .map(|s| s.trim().to_ascii_uppercase())
            .collect()
    };
    if list.is_empty() {
        return Err("no crypto symbols configured".into());
    }
    Ok(list)
}

pub(crate) fn dispatch_crypto<'a, W: Write>(
    cli: Cli,
    now_utc: DateTime<Utc>,
    http_client: impl FnOnce() -> &'a HttpClient,
    out: &mut W,
) -> Result<(), Box<dyn Error>> {
    let (cfg, location) = config::load(cli.config)?;
    let layout = config::resolve_layout(location, cfg.paths)?;
    let crypto_root = layout.crypto_market_dir();
    let store = CryptoDataStore::new(&crypto_root);
    let configured_symbols = cfg.crypto.normalized_symbols();

    match cli.command {
        Command::Fetch {
            only,
            symbols,
            cutoff,
            force,
            allow_coverage_lag,
        } => {
            if only.is_some() || allow_coverage_lag {
                return Err(
                    "flags --only and --allow-coverage-lag are not used with --market crypto"
                        .into(),
                );
            }
            layout.require_writable_market()?;
            let cutoff_ms = resolve_crypto_cutoff_ms(&cutoff, now_utc)?;
            let symbols = resolve_symbols(&symbols, &configured_symbols)?;
            store.ensure_layout()?;
            let cache = RawCache::new(store.raw_dir());
            let mut audit = AuditLog::create(&store.logs_dir(), "crypto_fetch")?;
            let cutoff_iso = BarTime::from_millis(cutoff_ms).format_utc_iso();
            let started = Instant::now();
            audit.record(AuditEvent::RunStarted {
                command: "crypto_fetch".into(),
                cutoff_date: cutoff_iso.clone(),
            })?;
            let res = fetch_crypto_raw(
                http_client(),
                &cache,
                &CryptoFetchOptions {
                    symbols,
                    cutoff_time_ms: cutoff_ms,
                    now_utc_ms: now_utc.timestamp_millis(),
                    force,
                },
                &mut audit,
            );
            audit.record(AuditEvent::RunFinished {
                command: "crypto_fetch".into(),
                elapsed_ms: started.elapsed().as_millis() as u64,
                ok: res.is_ok(),
                error: res.as_ref().err().map(ToString::to_string),
            })?;
            let report = res?;
            writeln!(
                out,
                "crypto fetch done: downloaded={}, cached={}, optional_missing={}, cutoff={cutoff_iso}",
                report.downloaded_files, report.skipped_cached, report.missing_optional,
            )?;
        }
        Command::Build {
            only,
            symbols,
            cutoff,
            force: _,
            patch_dir,
        } => {
            if only.is_some() {
                return Err("flag --only is not used with --market crypto".into());
            }
            layout.require_writable_market()?;
            let cutoff_ms = resolve_crypto_cutoff_ms(&cutoff, now_utc)?;
            let symbols = resolve_symbols(&symbols, &configured_symbols)?;
            store.ensure_layout()?;
            let cache = RawCache::new(store.raw_dir());
            let mut audit = AuditLog::create(&store.logs_dir(), "crypto_build")?;
            let cutoff_iso = BarTime::from_millis(cutoff_ms).format_utc_iso();
            let started = Instant::now();
            audit.record(AuditEvent::RunStarted {
                command: "crypto_build".into(),
                cutoff_date: cutoff_iso,
            })?;
            let default_patch = crypto_root.join("patches");
            let pdir = patch_dir.as_deref().unwrap_or(default_patch.as_path());
            let res =
                build_crypto_snapshot(&store, &cache, &symbols, cutoff_ms, Some(pdir), &mut audit);
            audit.record(AuditEvent::RunFinished {
                command: "crypto_build".into(),
                elapsed_ms: started.elapsed().as_millis() as u64,
                ok: res.is_ok(),
                error: res.as_ref().err().map(ToString::to_string),
            })?;
            let (_, report) = res?;
            writeln!(
                out,
                "crypto build done: cutoff={}, instruments={}, funding_rates={}, halted_gaps={}, klines={:?}",
                report.cutoff_time_utc,
                report.instruments,
                report.funding_rates,
                report.halted_gaps,
                report.kline_counts
            )?;
        }
        Command::Verify {
            only,
            allow_coverage_lag,
        } => {
            if only.is_some() || allow_coverage_lag {
                return Err(
                    "flags --only and --allow-coverage-lag are not used with --market crypto"
                        .into(),
                );
            }
            let report = verify_crypto(&store)?;
            writeln!(
                out,
                "crypto verify ok: cutoff={}, files={}, instruments={}, funding_rates={}, klines={:?}",
                report.cutoff_time_utc,
                report.verified_files,
                report.instrument_count,
                report.funding_rate_rows,
                report.kline_rows
            )?;
        }
        Command::Status => {
            if !store.exists() {
                writeln!(
                    out,
                    "crypto market: uninitialized ({})",
                    crypto_root.display()
                )?;
                return Ok(());
            }
            let manifest = store.read_manifest()?;
            writeln!(out, "market: crypto")?;
            writeln!(out, "root: {}", crypto_root.display())?;
            writeln!(out, "schema_version: {}", manifest.schema_version)?;
            writeln!(out, "cutoff_time_utc: {}", manifest.cutoff_time_utc)?;
            writeln!(out, "symbols: {}", manifest.symbols.join(", "))?;
            writeln!(out, "intervals: {}", manifest.intervals.join(", "))?;
            writeln!(out, "files: {}", manifest.referenced_files().len())?;
        }
        Command::Gc {
            min_age_secs,
            dry_run,
            keep_history,
        } => {
            if dry_run {
                return Err("flag --dry-run is not yet supported with --market crypto".into());
            }
            layout.require_writable_market()?;
            let keep = keep_history.unwrap_or(cfg.storage.market_snapshots_keep);
            let report = gc_unreferenced_crypto_parquet(
                &crypto_root,
                keep,
                Duration::from_secs(min_age_secs),
            )?;
            writeln!(
                out,
                "crypto gc done: deleted_files={}, freed_bytes={}, pruned_manifests={}",
                report.deleted_parquet_files, report.freed_bytes, report.pruned_manifests
            )?;
        }
        Command::Sync {
            only,
            symbols,
            cutoff,
            force,
            patch_dir,
            allow_coverage_lag,
        } => {
            if only.is_some() || allow_coverage_lag {
                return Err(
                    "flags --only and --allow-coverage-lag are not used with --market crypto"
                        .into(),
                );
            }
            layout.require_writable_market()?;
            let cutoff_ms = resolve_crypto_cutoff_ms(&cutoff, now_utc)?;
            let symbols = resolve_symbols(&symbols, &configured_symbols)?;
            store.ensure_layout()?;
            let cache = RawCache::new(store.raw_dir());
            let mut audit = AuditLog::create(&store.logs_dir(), "crypto_sync")?;
            let cutoff_iso = BarTime::from_millis(cutoff_ms).format_utc_iso();
            let started = Instant::now();
            audit.record(AuditEvent::RunStarted {
                command: "crypto_sync".into(),
                cutoff_date: cutoff_iso,
            })?;
            let outcome = (|| -> Result<_, Box<dyn Error>> {
                let fetch_report = fetch_crypto_raw(
                    http_client(),
                    &cache,
                    &CryptoFetchOptions {
                        symbols: symbols.clone(),
                        cutoff_time_ms: cutoff_ms,
                        now_utc_ms: now_utc.timestamp_millis(),
                        force,
                    },
                    &mut audit,
                )?;
                let default_patch = crypto_root.join("patches");
                let pdir = patch_dir.as_deref().unwrap_or(default_patch.as_path());
                let (_, build_report) = build_crypto_snapshot(
                    &store,
                    &cache,
                    &symbols,
                    cutoff_ms,
                    Some(Path::new(pdir)),
                    &mut audit,
                )?;
                let verify_report = verify_crypto(&store)?;
                Ok((fetch_report, build_report, verify_report))
            })();
            audit.record(AuditEvent::RunFinished {
                command: "crypto_sync".into(),
                elapsed_ms: started.elapsed().as_millis() as u64,
                ok: outcome.is_ok(),
                error: outcome.as_ref().err().map(ToString::to_string),
            })?;
            let (fetch_report, build_report, verify_report) = outcome?;
            writeln!(
                out,
                "crypto sync ok: cutoff={}, downloaded={}, cached={}, halted_gaps={}, verified_files={}",
                verify_report.cutoff_time_utc,
                fetch_report.downloaded_files,
                fetch_report.skipped_cached,
                build_report.halted_gaps,
                verify_report.verified_files
            )?;
        }
    }
    Ok(())
}
