use std::error::Error;
use std::io::Write;
use std::path::Path;

use chrono::{DateTime, Utc};
use qsuite_ingest::ownership::{build_security_ownership, fetch_stock_basic_snapshot};
use qsuite_ingest::tushare::{DEFAULT_MIN_INTERVAL_MS, DEFAULT_PAGE_LIMIT, TushareClient};
use qsuite_ingest::{AuditLog, RawCache};
use qsuite_storage::config::{OwnershipConfig, TushareConfig};
use qsuite_store::DataStore;

use crate::{Command, Dataset, resolve_cutoff_date, runner::with_audit};

const TOKEN_REQUIRED: &str = "set TUSHARE_TOKEN to fetch Tushare stock_basic snapshots";

pub(crate) fn is_ownership(dataset: Dataset) -> bool {
    dataset == Dataset::Ownership
}

fn make_client(cfg: &TushareConfig) -> Result<TushareClient, Box<dyn Error>> {
    let token = cfg.resolve_token().ok_or(TOKEN_REQUIRED)?;
    Ok(TushareClient::new(
        token,
        cfg.min_interval_ms.unwrap_or(DEFAULT_MIN_INTERVAL_MS),
        cfg.page_limit.unwrap_or(DEFAULT_PAGE_LIMIT),
    )?)
}

fn run_build(
    store: &DataStore,
    ownership: &OwnershipConfig,
    config_path: Option<&Path>,
    patch_dir: Option<&Path>,
    cutoff: qsuite_core::TradeDate,
    audit: &mut AuditLog,
    out: &mut impl Write,
) -> Result<(), Box<dyn Error>> {
    let calendar = store.read_trading_calendar()?;
    let securities = store.read_security_info()?;
    let baseline = ownership.resolve_baseline_path(config_path);
    let (rows, report) = build_security_ownership(
        store,
        &securities,
        baseline.as_deref(),
        patch_dir,
        cutoff,
        audit,
    )?;
    let mut session = store.begin_publish()?;
    let mut manifest = store.read_manifest()?;
    DataStore::stage_ownership(&mut session, &mut manifest, &calendar, &securities, &rows)?;
    session.commit(manifest)?;
    writeln!(
        out,
        "command=build dataset=ownership baseline_rows={} snapshots_applied={} ipo_anchored={} overrides_applied={} blank_skipped={} rows={}",
        report.baseline_rows,
        report.snapshots_applied,
        report.ipo_anchored,
        report.overrides_applied,
        report.blank_skipped,
        report.output_rows
    )?;
    Ok(())
}

fn run_verify(store: &DataStore, out: &mut impl Write) -> Result<(), Box<dyn Error>> {
    let rows = store.verify_security_ownership()?;
    writeln!(out, "command=verify dataset=ownership rows={}", rows.len())?;
    Ok(())
}

pub(crate) fn verify_ownership(
    store: &DataStore,
    out: &mut impl Write,
) -> Result<(), Box<dyn Error>> {
    run_verify(store, out)
}

pub(crate) fn try_run(
    command: &Command,
    store: &DataStore,
    ownership: &OwnershipConfig,
    tushare: &TushareConfig,
    config_path: Option<&Path>,
    now: DateTime<Utc>,
    out: &mut impl Write,
) -> Result<bool, Box<dyn Error>> {
    match command {
        Command::Fetch {
            only: Some(Dataset::Ownership),
            cutoff,
            force,
            ..
        } => {
            let date = resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?;
            let mut client = make_client(tushare)?;
            let cache = RawCache::new(store.raw_dir());
            with_audit(store, "fetch", &date.to_string(), |_| {
                let r = fetch_stock_basic_snapshot(&mut client, &cache, date, *force)?;
                writeln!(
                    out,
                    "command=fetch dataset=ownership cutoff={date} fetched_statuses={} skipped_statuses={} rows={}",
                    r.fetched_statuses, r.skipped_statuses, r.total_rows
                )?;
                Ok(())
            })?;
            Ok(true)
        }
        Command::Build {
            only: Some(Dataset::Ownership),
            cutoff,
            patch_dir,
            ..
        } => {
            let date = resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?;
            with_audit(store, "build", &date.to_string(), |audit| {
                run_build(
                    store,
                    ownership,
                    config_path,
                    patch_dir.as_deref(),
                    date,
                    audit,
                    out,
                )
            })?;
            Ok(true)
        }
        Command::Verify {
            only: Some(Dataset::Ownership),
            ..
        } => {
            run_verify(store, out)?;
            Ok(true)
        }
        Command::Sync {
            only: Some(Dataset::Ownership),
            cutoff,
            force,
            patch_dir,
            ..
        } => {
            let date = resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?;
            let mut client = make_client(tushare)?;
            let cache = RawCache::new(store.raw_dir());
            with_audit(store, "sync", &date.to_string(), |audit| {
                let r = fetch_stock_basic_snapshot(&mut client, &cache, date, *force)?;
                writeln!(
                    out,
                    "command=fetch dataset=ownership cutoff={date} fetched_statuses={} skipped_statuses={} rows={}",
                    r.fetched_statuses, r.skipped_statuses, r.total_rows
                )?;
                run_build(
                    store,
                    ownership,
                    config_path,
                    patch_dir.as_deref(),
                    date,
                    audit,
                    out,
                )?;
                run_verify(store, out)
            })?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CutoffArgs;
    use qsuite_core::{
        Board, OwnershipType, SecurityId, SecurityInfo, SecurityOwnership, TradingCalendar,
    };
    use qsuite_store::write_security_ownership_parquet;

    #[test]
    fn ownership_runner_build_verify_and_status() {
        let tmp = tempfile::tempdir().unwrap();
        let store = DataStore::new(tmp.path().join("market"));
        let d1: qsuite_core::TradeDate = "2010-01-04".parse().unwrap();
        let d2: qsuite_core::TradeDate = "2020-02-04".parse().unwrap();
        let cal = TradingCalendar::new(vec![qsuite_core::CALENDAR_START_DATE, d1, d2]).unwrap();
        store.publish_trading_calendar(&cal).unwrap();
        store
            .publish_security_info(&[SecurityInfo::stock(
                SecurityId::parse("000651.SZ").unwrap(),
                Board::Main,
                "格力电器",
                "1996-11-18".parse().unwrap(),
                None,
            )
            .unwrap()])
            .unwrap();

        let base_path = tmp.path().join("baseline.parquet");
        write_security_ownership_parquet(
            &base_path,
            &[
                SecurityOwnership {
                    security_id: SecurityId::parse("000651.SZ").unwrap(),
                    in_date: d1,
                    out_date: Some(d2),
                    ownership_type: OwnershipType::LocalSoe,
                    controller_name: "珠海市国资委".into(),
                },
                SecurityOwnership {
                    security_id: SecurityId::parse("000651.SZ").unwrap(),
                    in_date: d2,
                    out_date: None,
                    ownership_type: OwnershipType::NoController,
                    controller_name: String::new(),
                },
            ],
        )
        .unwrap();

        let ownership_cfg = OwnershipConfig {
            baseline_path: Some(base_path),
        };
        let tushare_cfg = TushareConfig::default();
        let mut out = Vec::new();
        let handled = try_run(
            &Command::Build {
                only: Some(Dataset::Ownership),
                symbols: vec![],
                cutoff: CutoffArgs {
                    include_today: false,
                    until: Some(d2),
                    until_utc: None,
                    until_latest: None,
                },
                force: false,
                patch_dir: None,
            },
            &store,
            &ownership_cfg,
            &tushare_cfg,
            None,
            Utc::now(),
            &mut out,
        )
        .unwrap();
        assert!(handled);
        let build_out = String::from_utf8_lossy(&out);
        assert!(build_out.contains("dataset=ownership"));
        assert!(build_out.contains("ipo_anchored=0"));

        out.clear();
        let handled = try_run(
            &Command::Verify {
                only: Some(Dataset::Ownership),
                allow_coverage_lag: false,
            },
            &store,
            &ownership_cfg,
            &tushare_cfg,
            None,
            Utc::now(),
            &mut out,
        )
        .unwrap();
        assert!(handled);
        assert!(String::from_utf8_lossy(&out).contains("rows=2"));

        out.clear();
        crate::status::status(&store, &mut out).unwrap();
        assert!(String::from_utf8_lossy(&out).contains("security_ownership:"));

        // Direct CLI metadata / verify helper / unhandled / token-missing error paths.
        assert_eq!(Dataset::Ownership.as_str(), "ownership");
        assert!(is_ownership(Dataset::Ownership));
        assert!(!is_ownership(Dataset::Industry));
        out.clear();
        verify_ownership(&store, &mut out).unwrap();
        assert!(String::from_utf8_lossy(&out).contains("rows=2"));
        assert!(
            !try_run(
                &Command::Status,
                &store,
                &ownership_cfg,
                &tushare_cfg,
                None,
                Utc::now(),
                &mut out,
            )
            .unwrap()
        );
        let err_fetch = try_run(
            &Command::Fetch {
                only: Some(Dataset::Ownership),
                symbols: vec![],
                cutoff: CutoffArgs {
                    include_today: false,
                    until: Some(d2),
                    until_utc: None,
                    until_latest: None,
                },
                force: false,
                allow_coverage_lag: false,
            },
            &store,
            &ownership_cfg,
            &tushare_cfg,
            None,
            Utc::now(),
            &mut out,
        );
        assert!(err_fetch.is_err());
        let err_sync = try_run(
            &Command::Sync {
                only: Some(Dataset::Ownership),
                symbols: vec![],
                cutoff: CutoffArgs {
                    include_today: false,
                    until: Some(d2),
                    until_utc: None,
                    until_latest: None,
                },
                force: false,
                patch_dir: None,
                allow_coverage_lag: false,
            },
            &store,
            &ownership_cfg,
            &tushare_cfg,
            None,
            Utc::now(),
            &mut out,
        );
        assert!(err_sync.is_err());
    }
}
