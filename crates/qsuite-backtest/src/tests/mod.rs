mod account;
mod archive;
mod etf_access;
mod factors;
mod futures;
mod market;
mod proptest_corporate_action;

use std::{collections::BTreeMap, fs};

use qsuite_core::{
    ActionKind, Board, CALENDAR_START_DATE, CorporateAction, DailyBar, RiskStatus, SecurityId,
    SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_store::{DataStore, Manifest};
use rust_decimal::Decimal;
use tempfile::TempDir;

use crate::{BacktestConfig, BacktestError, DividendTaxMode, StampDutyMode};

const STOCK: &str = "600000.SH";
const ETF: &str = "510300.SH";
const INDEX: &str = "000300.SH";

fn d(value: &str) -> Decimal {
    value.parse().unwrap()
}

fn day(value: &str) -> TradeDate {
    value.parse().unwrap()
}

fn id(value: &str) -> SecurityId {
    value.parse().unwrap()
}

fn stock() -> SecurityInfo {
    SecurityInfo::stock(id(STOCK), Board::Main, "stock", CALENDAR_START_DATE, None).unwrap()
}

fn bar(sec: &SecurityInfo, trade_date: TradeDate, pre_close: &str, close: &str) -> DailyBar {
    let (pre_close, close) = (d(pre_close), d(close));
    DailyBar {
        security_id: sec.security_id,
        trade_date,
        pre_close,
        open: pre_close,
        high: pre_close.max(close),
        low: pre_close.min(close),
        close,
        volume: 100,
        amount: close * d("100"),
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
        has_price_limit: false,
        limit_up: Decimal::ZERO,
        limit_down: Decimal::ZERO,
    }
}

fn action(sec: &SecurityInfo, ex_date: TradeDate, action_kind: ActionKind) -> CorporateAction {
    CorporateAction {
        security_id: sec.security_id,
        ex_date,
        action_kind,
        cash_dividend_per_unit: Decimal::ZERO,
        share_multiplier: Decimal::ONE,
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: Decimal::ONE,
    }
}

fn fixture(
    dates: &[TradeDate],
    mut securities: Vec<SecurityInfo>,
    bars: Vec<DailyBar>,
    mut actions: Vec<CorporateAction>,
) -> (TempDir, DataStore) {
    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path());
    let calendar = TradingCalendar::new(
        std::iter::once(CALENDAR_START_DATE)
            .chain(dates.iter().copied())
            .collect(),
    )
    .unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    securities.sort_by_key(|sec| sec.security_id);
    store.publish_security_info(&securities).unwrap();
    let mut partitions: BTreeMap<i32, Vec<DailyBar>> = BTreeMap::new();
    for row in bars {
        partitions
            .entry(row.trade_date.year())
            .or_default()
            .push(row);
    }
    for rows in partitions.values_mut() {
        rows.sort_by_key(|row| (row.security_id, row.trade_date));
    }
    actions.sort_by_key(|row| (row.security_id, row.ex_date));
    store
        .publish_market_tables(&actions, &partitions, true)
        .unwrap();
    (tmp, store)
}

fn change_manifest(store: &DataStore, update: impl FnOnce(&mut Manifest)) {
    let mut manifest = store.read_manifest().unwrap();
    update(&mut manifest);
    fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
}

#[test]
fn config_defaults_and_validation() {
    let config = BacktestConfig::new(day("2024-01-02"), day("2024-01-09"));
    assert_eq!(config.lookback_days, 250);
    assert_eq!(config.initial_cash, d("1000000"));
    assert_eq!(config.benchmark, Some(id(INDEX)));
    assert_eq!(config.commission_rate, d("0.00025"));
    assert_eq!(config.min_commission, d("5"));
    assert_eq!(config.etf_min_commission, d("5"));
    assert_eq!(config.transfer_fee_rate, d("0.00001"));
    assert_eq!(config.stamp_duty, StampDutyMode::Historical);
    assert_eq!(config.slippage_bps, Decimal::ZERO);
    assert_eq!(config.slippage_ticks, 0);
    assert_eq!(config.etf_slippage_bps, None);
    assert_eq!(config.etf_slippage_ticks, None);
    assert_eq!(config.money_market_etf_slippage_bps, None);
    assert_eq!(config.money_market_etf_slippage_ticks, None);
    assert_eq!(config.max_volume_ratio, d("0.10"));
    assert_eq!(config.delist_recovery_ratio, Decimal::ONE);
    assert_eq!(config.log_level, qsuite_strategy_sdk::LogLevel::Info);
    config.validate().unwrap();
    BacktestConfig {
        lookback_days: 0,
        benchmark: None,
        max_volume_ratio: Decimal::ZERO,
        delist_recovery_ratio: Decimal::ZERO,
        stamp_duty: StampDutyMode::Fixed(Decimal::ZERO),
        ..config.clone()
    }
    .validate()
    .unwrap();
    for invalid in [
        BacktestConfig {
            start_date: config.end_date.next_day().unwrap(),
            ..config.clone()
        },
        BacktestConfig {
            initial_cash: Decimal::ZERO,
            ..config.clone()
        },
        BacktestConfig {
            min_commission: d("-1"),
            ..config.clone()
        },
        BacktestConfig {
            etf_min_commission: d("-1"),
            ..config.clone()
        },
        BacktestConfig {
            commission_rate: d("-0.01"),
            ..config.clone()
        },
        BacktestConfig {
            transfer_fee_rate: d("1.01"),
            ..config.clone()
        },
        BacktestConfig {
            max_volume_ratio: d("1.01"),
            ..config.clone()
        },
        BacktestConfig {
            delist_recovery_ratio: d("-0.1"),
            ..config.clone()
        },
        BacktestConfig {
            stamp_duty: StampDutyMode::Fixed(d("1.01")),
            ..config.clone()
        },
        BacktestConfig {
            slippage_bps: d("-0.1"),
            ..config.clone()
        },
        BacktestConfig {
            slippage_bps: Decimal::from(10_000),
            ..config.clone()
        },
        BacktestConfig {
            etf_slippage_bps: Some(d("-0.1")),
            ..config.clone()
        },
        BacktestConfig {
            etf_slippage_bps: Some(Decimal::from(10_000)),
            ..config.clone()
        },
        BacktestConfig {
            money_market_etf_slippage_bps: Some(d("-0.1")),
            ..config.clone()
        },
        BacktestConfig {
            money_market_etf_slippage_bps: Some(Decimal::from(10_000)),
            ..config
        },
    ] {
        assert!(matches!(
            invalid.validate(),
            Err(BacktestError::InvalidConfig(_))
        ));
    }
}

#[test]
fn old_run_config_defaults_to_statutory_dividend_tax() {
    let mut config = crate::report::report_config(&BacktestConfig::default());
    assert_eq!(config["risk_free_daily_method"], "simple_252");
    config
        .as_object_mut()
        .unwrap()
        .remove("risk_free_daily_method");
    config.as_object_mut().unwrap().remove("dividend_tax");
    config["log_level"] = "Off".into();
    config["slippage_bps"] = 10.into();
    let restored: BacktestConfig = serde_json::from_value(config).unwrap();
    assert_eq!(restored.dividend_tax, DividendTaxMode::Statutory);
    assert_eq!(
        restored.risk_free_daily_method,
        crate::RiskFreeDailyMethod::Compound252
    );
    assert_eq!(restored.slippage_bps, Decimal::TEN);
    assert!(!restored.log_enabled);
    assert_eq!(
        serde_json::from_value::<BacktestConfig>(serde_json::to_value(&restored).unwrap()).unwrap(),
        restored
    );
}

#[test]
fn optional_etf_slippage_serde_and_report_config_roundtrip() {
    let default_report = crate::report::report_config(&BacktestConfig::default());
    for key in [
        "etf_slippage_bps",
        "etf_slippage_ticks",
        "money_market_etf_slippage_bps",
        "money_market_etf_slippage_ticks",
    ] {
        assert!(default_report.get(key).is_none(), "unexpected key {key}");
    }

    let mut raw = default_report.clone();
    raw["etf_slippage_bps"] = 2.into();
    raw["etf_slippage_ticks"] = 1.into();
    raw["money_market_etf_slippage_bps"] = serde_json::Value::Null;
    raw["money_market_etf_slippage_ticks"] = serde_json::Value::Null;
    let parsed: BacktestConfig = serde_json::from_value(raw).unwrap();
    assert_eq!(parsed.etf_slippage_bps, Some(Decimal::TWO));
    assert_eq!(parsed.etf_slippage_ticks, Some(1));
    assert_eq!(parsed.money_market_etf_slippage_bps, None);
    assert_eq!(parsed.money_market_etf_slippage_ticks, None);
    parsed.validate().unwrap();

    let with_mmf = BacktestConfig {
        money_market_etf_slippage_bps: Some(d("0.1")),
        money_market_etf_slippage_ticks: Some(0),
        ..parsed
    };
    let emitted = crate::report::report_config(&with_mmf);
    assert_eq!(emitted["etf_slippage_bps"], "2");
    assert_eq!(emitted["etf_slippage_ticks"], 1);
    assert_eq!(emitted["money_market_etf_slippage_bps"], "0.1");
    assert_eq!(emitted["money_market_etf_slippage_ticks"], 0);
}

#[test]
fn report_config_futures_overrides_and_cffex_alias_roundtrip() {
    // Pure stock default omits all futures keys.
    let base = crate::report::report_config(&BacktestConfig::default());
    assert!(base.get("subportfolios").is_none());
    assert!(base.get("future_margin_rate").is_none());
    assert!(base.get("future_product_overrides").is_none());

    let mut cfg = BacktestConfig {
        subportfolios: vec![
            crate::SubPortfolioConfig {
                kind: crate::SubPortfolioKind::Stock,
                initial_cash: d("700000"),
            },
            crate::SubPortfolioConfig {
                kind: crate::SubPortfolioKind::CFFEX_FUTURES,
                initial_cash: d("300000"),
            },
        ],
        ..BacktestConfig::default()
    };
    cfg.future_product_overrides.insert(
        qsuite_core::FutureProduct::T,
        crate::FutureProductRuleOverride {
            margin_rate: Some(d("0.04")),
            maintenance_margin_rate: Some(d("0.025")),
            commission_mode: Some(crate::FutureCommissionMode::PerLot),
            open_commission: Some(d("3.5")),
            close_yesterday_commission: Some(d("3.5")),
            close_today_commission: Some(Decimal::ZERO),
        },
    );
    let mut emitted = crate::report::report_config(&cfg);
    assert_eq!(emitted["future_margin_rate"], "0.12");
    assert_eq!(emitted["subportfolios"][1]["kind"], "index_futures");
    assert_eq!(
        emitted["future_product_overrides"]["T"]["margin_rate"],
        "0.04"
    );
    // Numeric JSON literals and "cffex_futures" alias deserialize cleanly.
    emitted["subportfolios"][1]["kind"] = "cffex_futures".into();
    emitted["future_product_overrides"]["T"]["open_commission"] = serde_json::json!(3.5);
    let restored: BacktestConfig = serde_json::from_value(emitted).unwrap();
    assert_eq!(restored.subportfolios, cfg.subportfolios);
    assert_eq!(
        restored.future_product_overrides,
        cfg.future_product_overrides
    );
    restored.validate().unwrap();
}
