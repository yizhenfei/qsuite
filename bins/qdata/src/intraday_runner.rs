use std::error::Error;
use std::io::Write;
use std::path::Path;

use chrono::{DateTime, Utc};
use qsuite_ingest::intraday::{
    IntradayFetchOptions, build_intraday_agg_daily, build_minute_bar, fetch_intraday_raw,
};
use qsuite_ingest::{BaoStockFactory, HttpClient};
use qsuite_storage::config::IntradayConfig;
use qsuite_store::{DataStore, VerifyOptions};

use crate::{Command, Dataset, resolve_cutoff_date, runner::with_audit};

pub(crate) fn is_intraday(dataset: Dataset) -> bool {
    matches!(dataset, Dataset::MinuteBar | Dataset::IntradayAgg)
}

fn fetch_options(
    config: &IntradayConfig,
    config_path: Option<&Path>,
    force: bool,
) -> Result<IntradayFetchOptions, Box<dyn Error>> {
    if let Some(path) = config_path {
        config.validate(path)?;
    }
    let resolve_dir = |opt: &Option<std::path::PathBuf>| -> Option<std::path::PathBuf> {
        opt.as_ref().map(|p| {
            if p.is_absolute() {
                p.clone()
            } else if let Some(parent) = config_path.and_then(Path::parent) {
                parent.join(p)
            } else {
                p.clone()
            }
        })
    };
    Ok(IntradayFetchOptions {
        hf_endpoint: config.resolved_hf_endpoint(),
        neigezhu_revision: config.resolved_neigezhu_revision().to_owned(),
        hf_concurrency: config.resolved_hf_concurrency(),
        eastmoney_min_interval_ms: config.resolved_eastmoney_min_interval_ms(),
        local_1m_dir: resolve_dir(&config.local_1m_dir),
        local_5m_dir: resolve_dir(&config.local_5m_dir),
        force,
    })
}

fn run_fetch(
    http: &HttpClient,
    factory: &mut BaoStockFactory<'_>,
    store: &DataStore,
    cutoff: qsuite_core::TradeDate,
    opts: &IntradayFetchOptions,
    out: &mut impl Write,
) -> Result<(), Box<dyn Error>> {
    let calendar = store.read_trading_calendar()?;
    let securities = store.read_security_info()?;
    let report = fetch_intraday_raw(
        http,
        &mut || factory(),
        &store.raw_dir(),
        &calendar,
        &securities,
        cutoff,
        opts,
        |msg| {
            let _ = writeln!(out, "{msg}");
            let _ = out.flush();
        },
    )?;
    writeln!(
        out,
        "command=fetch dataset=minute-bar cutoff={cutoff} neigezhu_fetched={} neigezhu_skipped={} cryushio_fetched={} cryushio_skipped={} eastmoney_days={} baostock_days={} watermark={}",
        report.neigezhu_fetched,
        report.neigezhu_skipped,
        report.cryushio_fetched,
        report.cryushio_skipped,
        report.eastmoney_days_fetched,
        report.baostock_days_fetched,
        report
            .cryushio_watermark
            .map_or_else(|| "none".into(), |d| d.to_string()),
    )?;
    Ok(())
}

pub(crate) fn verify_dataset(
    store: &DataStore,
    dataset: Dataset,
    options: VerifyOptions,
    out: &mut impl Write,
) -> Result<(), Box<dyn Error>> {
    match dataset {
        Dataset::MinuteBar => {
            let report = store.verify_minute_bar(options)?;
            writeln!(
                out,
                "command=verify dataset=minute-bar rows={} partitions={}",
                report.tables[0].row_count, report.tables[0].partitions
            )?;
        }
        Dataset::IntradayAgg => {
            let report = store.verify_intraday_agg_daily(options)?;
            writeln!(
                out,
                "command=verify dataset=intraday-agg rows={} partitions={}",
                report.tables[0].row_count, report.tables[0].partitions
            )?;
        }
        _ => {}
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Matches qdata dispatch helper signature passing borrowed config/clients/output"
)]
pub(crate) fn try_run<'a>(
    command: &Command,
    store: &DataStore,
    config: &IntradayConfig,
    config_path: Option<&Path>,
    now: DateTime<Utc>,
    client: impl Fn() -> &'a HttpClient + Copy,
    factory: &mut BaoStockFactory<'_>,
    out: &mut impl Write,
) -> Result<bool, Box<dyn Error>> {
    match command {
        Command::Fetch {
            only: Some(dataset),
            cutoff,
            force,
            ..
        } if is_intraday(*dataset) => {
            let date = resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?;
            let opts = fetch_options(config, config_path, *force)?;
            with_audit(store, "fetch", &date.to_string(), |_| {
                run_fetch(client(), factory, store, date, &opts, out)
            })?;
            Ok(true)
        }
        Command::Build {
            only: Some(dataset),
            cutoff,
            force,
            ..
        } if is_intraday(*dataset) => {
            let date = resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?;
            let opts = fetch_options(config, config_path, *force)?;
            with_audit(store, "build", &date.to_string(), |audit| match dataset {
                Dataset::MinuteBar => {
                    let r = build_minute_bar(store, &opts, date, *force, audit)?;
                    writeln!(
                        out,
                        "command=build dataset=minute-bar written={} reused={} rows={} latest={}",
                        r.partitions_written,
                        r.partitions_reused,
                        r.total_rows,
                        r.latest_trade_date
                            .map_or_else(|| "none".into(), |d| d.to_string())
                    )?;
                    Ok(())
                }
                Dataset::IntradayAgg => {
                    let r = build_intraday_agg_daily(store, date, *force, audit)?;
                    writeln!(
                        out,
                        "command=build dataset=intraday-agg written={} reused={} rows={} latest={}",
                        r.years_written,
                        r.years_reused,
                        r.total_rows,
                        r.latest_trade_date
                            .map_or_else(|| "none".into(), |d| d.to_string())
                    )?;
                    Ok(())
                }
                _ => Ok(()),
            })?;
            Ok(true)
        }
        Command::Verify {
            only: Some(dataset),
            allow_coverage_lag,
        } if is_intraday(*dataset) => {
            verify_dataset(
                store,
                *dataset,
                VerifyOptions {
                    allow_coverage_lag: *allow_coverage_lag,
                },
                out,
            )?;
            Ok(true)
        }
        Command::Sync {
            only: Some(dataset),
            cutoff,
            force,
            allow_coverage_lag,
            ..
        } if is_intraday(*dataset) => {
            let date = resolve_cutoff_date(now, cutoff.include_today, cutoff.until)?;
            let opts = fetch_options(config, config_path, *force)?;
            let verify_opts = VerifyOptions {
                allow_coverage_lag: *allow_coverage_lag,
            };
            with_audit(store, "sync", &date.to_string(), |audit| {
                run_fetch(client(), factory, store, date, &opts, out)?;
                let mb = build_minute_bar(store, &opts, date, *force, audit)?;
                writeln!(
                    out,
                    "command=build dataset=minute-bar written={} reused={} rows={} latest={}",
                    mb.partitions_written,
                    mb.partitions_reused,
                    mb.total_rows,
                    mb.latest_trade_date
                        .map_or_else(|| "none".into(), |d| d.to_string())
                )?;
                verify_dataset(store, Dataset::MinuteBar, verify_opts, out)?;
                if *dataset == Dataset::IntradayAgg {
                    let agg = build_intraday_agg_daily(store, date, *force, audit)?;
                    writeln!(
                        out,
                        "command=build dataset=intraday-agg written={} reused={} rows={} latest={}",
                        agg.years_written,
                        agg.years_reused,
                        agg.total_rows,
                        agg.latest_trade_date
                            .map_or_else(|| "none".into(), |d| d.to_string())
                    )?;
                    verify_dataset(store, Dataset::IntradayAgg, verify_opts, out)?;
                }
                Ok(())
            })?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn intraday_dataset_helpers_and_option_validation() {
        assert!(is_intraday(Dataset::MinuteBar));
        assert!(is_intraday(Dataset::IntradayAgg));
        assert!(!is_intraday(Dataset::MoneyFlow));
        assert_eq!(Dataset::MinuteBar.as_str(), "minute-bar");
        assert_eq!(Dataset::IntradayAgg.as_str(), "intraday-agg");

        let cfg = IntradayConfig {
            hf_endpoint: Some("https://hf-mirror.com/".into()),
            local_1m_dir: Some(PathBuf::from("mins_1m")),
            ..Default::default()
        };
        let opts = fetch_options(&cfg, Some(Path::new("/tmp/cfg/qsuited.toml")), true).unwrap();
        assert_eq!(opts.hf_endpoint, "https://hf-mirror.com");
        assert_eq!(opts.local_1m_dir, Some(PathBuf::from("/tmp/cfg/mins_1m")));
        assert!(opts.force);

        let abs = PathBuf::from("/abs/mins_5m");
        let cfg_abs = IntradayConfig {
            local_5m_dir: Some(abs.clone()),
            ..Default::default()
        };
        let opts_abs = fetch_options(&cfg_abs, None, false).unwrap();
        assert_eq!(opts_abs.local_5m_dir, Some(abs));
        let opts_rel_none = fetch_options(&cfg, None, false).unwrap();
        assert_eq!(opts_rel_none.local_1m_dir, Some(PathBuf::from("mins_1m")));
    }

    #[test]
    fn try_run_executes_fetch_build_verify_sync_and_status() {
        use qsuite_core::{
            Board, Exchange, FeeType, MinuteBar, SecurityInfo, SecurityType, SettlementCycle,
            TradeDate, TradingCalendar, parse_decimal_exact,
        };
        use qsuite_ingest::{HttpConfig, HttpResponse, HttpTransport, IngestError};
        use qsuite_store::write_minute_bar_parquet;
        use std::sync::Arc;

        struct EmptyHttp;
        impl HttpTransport for EmptyHttp {
            fn get(
                &self,
                url: &str,
                _headers: &[(&str, &str)],
            ) -> Result<HttpResponse, IngestError> {
                Ok(HttpResponse {
                    url: url.to_owned(),
                    status: 404,
                    body: Vec::new(),
                })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path().join("market"));
        store.ensure_layout().unwrap();
        let d_nz = TradeDate::from_ymd(2026, 8, 6).unwrap();
        let cal = TradingCalendar::new(vec![qsuite_core::CALENDAR_START_DATE, d_nz]).unwrap();
        store.publish_trading_calendar(&cal).unwrap();
        let id: qsuite_core::SecurityId = "600000.SH".parse().unwrap();
        store
            .publish_security_info(&[SecurityInfo {
                security_id: id,
                security_type: SecurityType::Stock,
                exchange: Exchange::Sse,
                board: Board::Main,
                display_name: "浦发银行".into(),
                list_date: TradeDate::from_ymd(2000, 1, 1).unwrap(),
                delist_date: None,
                tick_size: Some(parse_decimal_exact("0.01").unwrap()),
                min_order_qty: Some(100),
                order_qty_step: Some(100),
                settlement_cycle: Some(SettlementCycle::TPlus1),
                fee_type: Some(FeeType::Stock),
            }])
            .unwrap();

        let local_1m = dir.path().join("local_1m");
        std::fs::create_dir_all(local_1m.join("2026")).unwrap();
        let mut bars = Vec::new();
        for m in 0..35_i32 {
            let total_min = 9 * 60 + 31 + m;
            let hhmm = (total_min / 60) * 100 + (total_min % 60);
            let px = parse_decimal_exact(&format!("10.{:02}", m % 20)).unwrap();
            bars.push(MinuteBar {
                security_id: id,
                trade_date: d_nz,
                bar_time: hhmm,
                bar_mins: 1,
                open: px,
                high: px,
                low: px,
                close: px,
                volume: 1_000,
                amount: parse_decimal_exact("10000").unwrap(),
            });
        }
        write_minute_bar_parquet(&local_1m.join("2026/2026-08-06.parquet"), &bars).unwrap();

        let cfg = IntradayConfig {
            hf_endpoint: Some("https://hf.invalid".into()),
            local_1m_dir: Some(local_1m),
            ..Default::default()
        };
        let http = HttpClient::with_transport(HttpConfig::default(), Arc::new(EmptyHttp));
        let now = DateTime::parse_from_rfc3339("2026-08-07T00:00:00Z")
            .unwrap()
            .to_utc();
        let cutoff = crate::cli::CutoffArgs {
            include_today: false,
            until: Some(d_nz),
            until_utc: None,
            until_latest: None,
        };
        let mut no_bao = || {
            Err(IngestError::Parse {
                source: "baostock".into(),
                detail: "unexpected".into(),
            })
        };
        let mut out = Vec::new();

        // Non-intraday command is ignored.
        let handled = try_run(
            &Command::Verify {
                only: Some(Dataset::MoneyFlow),
                allow_coverage_lag: true,
            },
            &store,
            &cfg,
            None,
            now,
            || &http,
            &mut no_bao,
            &mut out,
        )
        .unwrap();
        assert!(!handled);

        // Fetch (no fallback days because cutoff <= neigezhu_max_date).
        let handled = try_run(
            &Command::Fetch {
                only: Some(Dataset::MinuteBar),
                symbols: Vec::new(),
                cutoff: cutoff.clone(),
                force: false,
                allow_coverage_lag: true,
            },
            &store,
            &cfg,
            None,
            now,
            || &http,
            &mut no_bao,
            &mut out,
        )
        .unwrap();
        assert!(handled);

        // Build minute_bar and verify.
        assert!(
            try_run(
                &Command::Build {
                    only: Some(Dataset::MinuteBar),
                    symbols: Vec::new(),
                    cutoff: cutoff.clone(),
                    force: true,
                    patch_dir: None,
                },
                &store,
                &cfg,
                None,
                now,
                || &http,
                &mut no_bao,
                &mut out,
            )
            .unwrap()
        );
        assert!(
            try_run(
                &Command::Verify {
                    only: Some(Dataset::MinuteBar),
                    allow_coverage_lag: true,
                },
                &store,
                &cfg,
                None,
                now,
                || &http,
                &mut no_bao,
                &mut out,
            )
            .unwrap()
        );

        // Build intraday_agg and verify.
        assert!(
            try_run(
                &Command::Build {
                    only: Some(Dataset::IntradayAgg),
                    symbols: Vec::new(),
                    cutoff: cutoff.clone(),
                    force: true,
                    patch_dir: None,
                },
                &store,
                &cfg,
                None,
                now,
                || &http,
                &mut no_bao,
                &mut out,
            )
            .unwrap()
        );
        assert!(
            try_run(
                &Command::Verify {
                    only: Some(Dataset::IntradayAgg),
                    allow_coverage_lag: true,
                },
                &store,
                &cfg,
                None,
                now,
                || &http,
                &mut no_bao,
                &mut out,
            )
            .unwrap()
        );

        // Sync intraday_agg end-to-end.
        assert!(
            try_run(
                &Command::Sync {
                    only: Some(Dataset::IntradayAgg),
                    symbols: Vec::new(),
                    cutoff,
                    force: false,
                    patch_dir: None,
                    allow_coverage_lag: true,
                },
                &store,
                &cfg,
                None,
                now,
                || &http,
                &mut no_bao,
                &mut out,
            )
            .unwrap()
        );

        // Status prints minute_bar and intraday_agg_daily summaries.
        let mut status_out = Vec::new();
        crate::status::status(&store, &mut status_out).unwrap();
        let status_text = String::from_utf8(status_out).unwrap();
        assert!(status_text.contains("minute_bar: months=1 row_count=35"));
        assert!(status_text.contains("intraday_agg_daily: partitions=1 row_count=1"));

        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("command=fetch dataset=minute-bar"));
        assert!(text.contains("command=build dataset=minute-bar"));
        assert!(text.contains("command=build dataset=intraday-agg"));
        assert!(text.contains("command=verify dataset=minute-bar rows=35 partitions=1"));
        assert!(text.contains("command=verify dataset=intraday-agg rows=1 partitions=1"));
    }
}
