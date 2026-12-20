use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::Command,
};

use qsuite_backtest::{BacktestConfig, BacktestEngine, BacktestError, BacktestMetrics};
use qsuite_core::{
    CALENDAR_START_DATE, DailyBar, RiskStatus, SecurityInfo, SettlementCycle, TradeDate,
    TradeStatus, TradingCalendar,
};
use qsuite_plugin_loader::{
    DynamicStrategy, PluginLoadError, SharedPluginLibrary, VerifiedPluginFile, inspect_plugin,
    library_load_count,
};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{ABI_VERSION, FactorView, Side, Strategy, Symbol, ffi::LAYOUT_HASH};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

#[path = "../../../examples/etf-momentum/src/lib.rs"]
mod etf_momentum;

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn build_plugin(manifest: &Path, target: &Path, name: &str, args: &[&str]) -> PathBuf {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| OsString::from(env!("CARGO")));
    let output = Command::new(cargo)
        .args(["build", "--offline", "--manifest-path"])
        .arg(manifest)
        .arg("--target-dir")
        .arg(target)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "building {} failed: {}",
        manifest.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    target.join("debug").join(format!(
        "{}{name}{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ))
}

fn example_plugin(target: &Path) -> PathBuf {
    build_plugin(
        &workspace().join("examples/etf-momentum/Cargo.toml"),
        target,
        "etf_momentum",
        &["--locked"],
    )
}

fn fixture_plugin(root: &Path, features: &[&str]) -> PathBuf {
    let sdk = workspace()
        .join("crates/qsuite-strategy-sdk")
        .canonicalize()
        .unwrap();
    let manifest = root.join("Cargo.toml");
    fs::write(
        &manifest,
        format!(
            r#"
[package]
name = "fixture-plugin"
version = "0.1.0"
edition = "2024"
rust-version = "1.89"

[lib]
crate-type = ["cdylib"]

[dependencies]
qsuite-strategy-sdk = {{ path = {sdk:?} }}

[features]
wrong-abi = []
wrong-layout = []
null-instance = []
bad-metadata = []
"#
        ),
    )
    .unwrap();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(root.join("src/lib.rs"), include_str!("fixtures/plugin.rs")).unwrap();
    build_plugin(&manifest, &root.join("target"), "fixture_plugin", features)
}

const FIRST: &str = "510300.SH";
const SECOND: &str = "510500.SH";

fn backtest_data(root: &Path) -> (DataStore, BacktestConfig) {
    let dates: [TradeDate; 6] = [
        "2024-01-30",
        "2024-01-31",
        "2024-02-01",
        "2024-02-02",
        "2024-03-01",
        "2024-03-04",
    ]
    .map(|date| date.parse().unwrap());
    let store = DataStore::new(root);
    let calendar =
        TradingCalendar::new(std::iter::once(CALENDAR_START_DATE).chain(dates).collect()).unwrap();
    store.publish_trading_calendar(&calendar).unwrap();

    let securities = [FIRST, SECOND].map(|code| {
        SecurityInfo::etf(
            code.parse().unwrap(),
            code,
            CALENDAR_START_DATE,
            None,
            SettlementCycle::TPlus1,
        )
        .unwrap()
    });
    store.publish_security_info(&securities).unwrap();
    let mut rows = Vec::new();
    for (security, prices) in securities
        .iter()
        .zip([[9, 10, 10, 10, 10, 10], [10, 10, 10, 12, 12, 12]])
    {
        let mut pre_close = Decimal::from(prices[0]);
        for (trade_date, price) in dates.into_iter().zip(prices) {
            let close = Decimal::from(price);
            rows.push(DailyBar {
                security_id: security.security_id,
                trade_date,
                pre_close,
                open: close,
                high: close,
                low: close,
                close,
                volume: 1_000_000,
                amount: close * Decimal::from(1_000_000),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
            pre_close = close;
        }
    }
    store
        .publish_market_tables(&[], &BTreeMap::from([(2024, rows)]), true)
        .unwrap();
    let config = BacktestConfig {
        benchmark: None,
        ..BacktestConfig::new(dates[2], dates[5])
    };
    (store, config)
}

macro_rules! assert_decimal_bits {
    ($actual:expr, $expected:expr; $($field:ident),+ $(,)?) => {
        $(assert_eq!(
            $actual.$field.serialize(),
            $expected.$field.serialize(),
            stringify!($field),
        );)+
    };
    (@optional $actual:expr, $expected:expr; $($field:ident),+ $(,)?) => {
        $(assert_eq!(
            $actual.$field.map(|value| value.serialize()),
            $expected.$field.map(|value| value.serialize()),
            stringify!($field),
        );)+
    };
}

macro_rules! assert_metric_bits {
    ($actual:expr, $expected:expr) => {
        assert_decimal_bits!($actual, $expected;
            initial_cash, final_equity, total_commission, total_stamp_duty, total_transfer_fee,
            total_slippage_cost,
        );
        assert_metric_bits!(@optional $actual, $expected;
            total_return, annualized_return, benchmark_total_return, benchmark_annualized_return,
            excess_return, annualized_excess_return, annualized_volatility, sharpe_ratio,
            sortino_ratio, calmar_ratio, information_ratio, daily_win_rate, trade_win_rate,
            profit_loss_ratio, avg_daily_turnover, annualized_turnover,
        );
        assert_eq!($actual.max_drawdown.to_bits(), $expected.max_drawdown.to_bits());
    };
    (@optional $actual:expr, $expected:expr; $($field:ident),+ $(,)?) => {
        $(assert_eq!(
            $actual.$field.map(f64::to_bits),
            $expected.$field.map(f64::to_bits),
            stringify!($field),
        );)+
    };
}

fn assert_metrics(actual: &BacktestMetrics, expected: &BacktestMetrics) {
    assert_eq!(actual, expected);
    assert_metric_bits!(actual, expected);
    for (actual, expected) in actual.yearly.iter().zip(&expected.yearly) {
        assert_metric_bits!(actual, expected);
    }
}

#[test]
fn inspects_etf_plugin() {
    let temp = tempfile::tempdir().unwrap();
    let path = example_plugin(temp.path());
    let report = inspect_plugin(&path).unwrap();
    assert_eq!(report.path, path);
    assert_eq!(report.abi_version, ABI_VERSION);
    assert_eq!(report.layout_hash, LAYOUT_HASH);
    let expected_sha = format!("{:x}", Sha256::digest(fs::read(&path).unwrap()));
    assert_eq!(report.sha256, expected_sha);
    let meta = etf_momentum::EtfMomentum::default().metadata();
    assert_eq!(report.metadata.name, "etf_momentum");
    assert_eq!(report.metadata.version, "0.1.0");
    assert_eq!(report.metadata.description, "月度动量最强 ETF 轮动策略");
    assert_eq!(report.metadata.name, meta.name);
    assert_eq!(report.metadata.version, meta.version);
    assert_eq!(report.metadata.description, meta.description);
}

#[test]
fn dynamic_and_native_etf_backtests_are_bit_exact() {
    let temp = tempfile::tempdir().unwrap();
    let path = example_plugin(&temp.path().join("target"));
    let (store, config) = backtest_data(&temp.path().join("market"));
    let params = BTreeMap::from([
        ("lookback".into(), "1".into()),
        ("pool".into(), format!("{FIRST},{SECOND}")),
    ]);
    let mut dynamic = DynamicStrategy::load(&path).unwrap();
    assert_eq!(dynamic.path(), path);
    assert_eq!(
        dynamic.plugin_sha256(),
        format!("{:x}", Sha256::digest(fs::read(path).unwrap())),
    );

    let run_config = config.clone();
    let actual = BacktestEngine::run_with_log_writer(
        &store,
        run_config,
        &mut dynamic,
        &params,
        None::<&mut io::Sink>,
    )
    .unwrap();
    let expected = BacktestEngine::run_with_log_writer(
        &store,
        config,
        &mut etf_momentum::EtfMomentum::default(),
        &params,
        None::<&mut io::Sink>,
    )
    .unwrap();

    assert_eq!(actual.orders, expected.orders);
    for (actual, expected) in actual.orders.iter().zip(&expected.orders) {
        assert_decimal_bits!(@optional actual, expected; limit_price, avg_fill_price);
    }
    assert_eq!(actual.fills, expected.fills);
    for (actual, expected) in actual.fills.iter().zip(&expected.fills) {
        assert_decimal_bits!(
            actual, expected; price, amount, commission, stamp_duty, transfer_fee, slippage_cost,
        );
    }
    assert_eq!(actual.equity_curve, expected.equity_curve);
    for (actual, expected) in actual.equity_curve.iter().zip(&expected.equity_curve) {
        assert_decimal_bits!(actual, expected; cash, market_value, total_equity, turnover_amount);
        assert_decimal_bits!(@optional actual, expected; benchmark_close);
        assert_eq!(
            actual.daily_return.map(f64::to_bits),
            expected.daily_return.map(f64::to_bits)
        );
        assert_eq!(
            actual.benchmark_nav.map(f64::to_bits),
            expected.benchmark_nav.map(f64::to_bits)
        );
        assert_eq!(actual.drawdown.to_bits(), expected.drawdown.to_bits());
    }
    assert_eq!(actual.logs, expected.logs);
    assert_eq!(actual.final_positions, expected.final_positions);
    assert_metrics(&actual.metrics, &expected.metrics);

    assert!(
        actual
            .orders
            .iter()
            .all(|order| order.submitted_phase == qsuite_strategy_sdk::TradingPhase::BeforeTrading)
    );
    assert_eq!(
        actual
            .fills
            .iter()
            .map(|f| f.trade_date.to_string())
            .collect::<Vec<_>>(),
        ["2024-02-01", "2024-03-01", "2024-03-01"]
    );
    let trades: Vec<_> = actual
        .fills
        .iter()
        .map(|fill| (fill.symbol.to_string(), fill.side))
        .collect();
    assert_eq!(
        trades,
        [
            (FIRST.into(), Side::Buy),
            (FIRST.into(), Side::Sell),
            (SECOND.into(), Side::Buy),
        ],
    );
    assert!(actual.metrics.total_commission > Decimal::ZERO);
}

#[derive(Default)]
struct LogWriter {
    bytes: Vec<u8>,
    flushes: usize,
}

impl Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.bytes.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes += 1;
        Ok(())
    }
}

#[test]
fn calls_failing_and_panicking_plugins_and_flushes_error_log() {
    let temp = tempfile::tempdir().unwrap();
    let path = fixture_plugin(temp.path(), &[]);
    let (store, mut config) = backtest_data(&temp.path().join("market"));
    config.insert_factor_map(
        "动量",
        BTreeMap::from([(
            "2024-01-31".parse().unwrap(),
            vec![FactorView {
                symbol: Symbol::from_str(FIRST),
                value: 0.75,
            }],
        )]),
    );
    for (mode, message) in [
        ("error", "strategy error: 停止"),
        ("panic", "strategy panic: 停止"),
    ] {
        let mut strategy = DynamicStrategy::load(&path).unwrap();
        let mut log = LogWriter::default();
        let params = BTreeMap::from([("mode".into(), mode.into())]);
        let result = BacktestEngine::run_with_log_writer(
            &store,
            config.clone(),
            &mut strategy,
            &params,
            Some(&mut log),
        );
        let expected = format!("callback on_bar_open failed: {message}");
        assert!(matches!(result, Err(BacktestError::StrategyError(err)) if err == expected));
        assert_eq!(
            String::from_utf8(log.bytes).unwrap(),
            format!("[2024-02-01 OnBarOpen ERROR] {expected}\n"),
        );
        assert_eq!(log.flushes, 1);
    }
}

fn invalid_plugin(feature: &str) -> (TempDir, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let path = fixture_plugin(root.path(), &["--features", feature]);
    (root, path)
}

#[test]
fn rejects_abi_and_layout_mismatches_before_instantiation() {
    let (_root, path) = invalid_plugin("wrong-abi");
    assert!(matches!(
        inspect_plugin(path),
        Err(PluginLoadError::AbiMismatch { expected, found })
            if expected == ABI_VERSION && found == 1
    ));
    let (_root, path) = invalid_plugin("wrong-layout");
    assert!(matches!(
        DynamicStrategy::load(path),
        Err(PluginLoadError::LayoutMismatch { expected, found })
            if expected == LAYOUT_HASH && found == LAYOUT_HASH ^ 1
    ));
}

#[test]
fn rejects_null_instance_and_invalid_metadata() {
    let (_root, path) = invalid_plugin("null-instance");
    assert!(matches!(
        DynamicStrategy::load(path),
        Err(PluginLoadError::NullInstance)
    ));
    let (_root, path) = invalid_plugin("bad-metadata");
    assert!(matches!(
        inspect_plugin(path),
        Err(PluginLoadError::MetadataError(message)) if message.starts_with("name:")
    ));
}

#[test]
fn verified_plugin_file_rejects_symlinks_dirs_and_digest_mismatch() {
    let temp = tempfile::tempdir().unwrap();
    let path = example_plugin(&temp.path().join("target"));
    let expected_sha = format!("{:x}", Sha256::digest(fs::read(&path).unwrap()));
    assert!(VerifiedPluginFile::open_and_verify(&path, Some(&expected_sha)).is_ok());
    assert!(matches!(
        VerifiedPluginFile::open_and_verify(&path, Some(&"0".repeat(64))),
        Err(PluginLoadError::DigestMismatch { .. })
    ));
    assert!(matches!(
        VerifiedPluginFile::open_and_verify(temp.path(), None),
        Err(PluginLoadError::InvalidFile(_))
    ));
    #[cfg(unix)]
    {
        let link = temp.path().join("plugin-link.so");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(matches!(
            VerifiedPluginFile::open_and_verify(&link, None),
            Err(PluginLoadError::InvalidFile(_))
        ));
    }
}

#[test]
fn shared_library_supports_concurrent_isolated_instances_with_single_load() {
    let temp = tempfile::tempdir().unwrap();
    let path = example_plugin(&temp.path().join("target"));
    let (store, config) = backtest_data(&temp.path().join("market"));
    let params = BTreeMap::from([
        ("lookback".into(), "1".into()),
        ("pool".into(), format!("{FIRST},{SECOND}")),
    ]);
    let before = library_load_count();
    let verified = VerifiedPluginFile::open_and_verify(&path, None).unwrap();
    let shared = SharedPluginLibrary::load_verified(verified).unwrap();
    assert_eq!(library_load_count() - before, 1);

    let results: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let shared = std::sync::Arc::clone(&shared);
                let config = config.clone();
                let params = params.clone();
                let store = &store;
                scope.spawn(move || {
                    let mut strategy = shared.instantiate().unwrap();
                    BacktestEngine::run_with_log_writer(
                        store,
                        config,
                        &mut strategy,
                        &params,
                        None::<&mut io::Sink>,
                    )
                    .unwrap()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(library_load_count() - before, 1);
    for r in &results[1..] {
        assert_eq!(r.orders, results[0].orders);
        assert_eq!(r.fills, results[0].fills);
        assert_eq!(r.equity_curve, results[0].equity_curve);
        assert_metrics(&r.metrics, &results[0].metrics);
    }
}
