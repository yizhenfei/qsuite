use super::*;
use crate::{Account, MarketView, broker::Broker};
use qsuite_core::{FeeType, SettlementCycle};
use qsuite_store::safe_haven::{SYMBOLS, request};
use qsuite_strategy_sdk::{
    AdjustMode, OrderRequest, OrderType, Qty, RejectReason, SecurityFilter, Side, Symbol,
    TradingPhase,
};

fn etfs(first: TradeDate) -> Vec<SecurityInfo> {
    SYMBOLS
        .into_iter()
        .map(|code| {
            let fee = if matches!(code, "511880.SH" | "511990.SH") {
                FeeType::MoneyMarketEtf
            } else {
                FeeType::Etf
            };
            SecurityInfo::etf_with_fee_type(
                id(code),
                code,
                first,
                None,
                SettlementCycle::TPlus0,
                fee,
            )
            .unwrap()
        })
        .collect()
}

fn params(code: &str) -> BTreeMap<String, String> {
    BTreeMap::from([("safe_haven_etf".into(), code.into())])
}

#[test]
fn access_is_per_view_and_prevents_direct_orders_and_lookback() {
    let days = ["2024-01-02", "2024-01-03", "2024-01-04"].map(day);
    let mut securities = etfs(days[0]);
    securities.push(stock());
    let mut bars = Vec::new();
    for sec in &securities {
        for date in days {
            let price = if sec.security_id == id(STOCK) {
                "10"
            } else {
                "100.007"
            };
            let mut row = bar(sec, date, price, price);
            row.volume = 10_000;
            row.amount = d(price) * d("10000");
            bars.push(row);
        }
    }
    let (_tmp, store) = fixture(&days, securities, bars, vec![]);
    let legacy = MarketView::load(&store, days[1], days[2], 1).unwrap();
    let view = |options| {
        MarketView::from_base(legacy.base().clone(), &store, days[1], days[2], 1, None)
            .unwrap()
            .with_stock_access(&store, &options)
    };
    let all = SecurityFilter {
        min_list_days: 0,
        security_type_mask: u8::MAX,
        ..Default::default()
    };
    let mut none = view(BTreeMap::new()).unwrap();
    none.set_day_phase(days[1], TradingPhase::OnBarClose)
        .unwrap();
    assert_eq!(none.all_securities(&all), &[Symbol::from_str(STOCK)]);
    assert!(view(params(STOCK)).is_err());
    assert!(view(params("511990.SH")).is_err());
    for code in SYMBOLS {
        let mut options = params(code);
        if code == "511990.SH" {
            options.insert("safe_haven_income".into(), "price_only".into());
        }
        let mut market = view(options).unwrap();
        let sym = Symbol::from_str(code);
        let hidden = Symbol::from_str(if code == SYMBOLS[0] {
            SYMBOLS[1]
        } else {
            SYMBOLS[0]
        });
        assert!(legacy.security_info_core(hidden).is_some());
        assert!(none.security_info(sym).is_none());
        market
            .set_day_phase(days[1], TradingPhase::OnBarOpen)
            .unwrap();
        assert!(market.history(sym, 99, AdjustMode::Raw).is_empty());
        assert!(market.raw_bar_on(sym, days[0]).is_none());
        assert!(market.bar(hidden).is_none());
        assert!(market.security_info(hidden).is_none());
        assert_eq!(market.all_bars(&all).len(), 2);
        assert!(market.all_securities(&all).contains(&sym));
        let mut broker = Broker::default();
        let config = BacktestConfig::new(days[1], days[2]);
        let mut account = Account::new(d("100000")).unwrap();
        for (symbol, qty) in [(hidden, 100), (sym, 99), (sym, 100)] {
            broker
                .submit(
                    &OrderRequest::new(symbol, Side::Buy, Qty::shares(qty), OrderType::Market),
                    days[1],
                    TradingPhase::OnBarOpen,
                    None,
                )
                .unwrap();
        }
        broker
            .match_day(&market, &mut account, &config, days[1])
            .unwrap();
        assert_eq!(
            broker.orders[0].reject_reason,
            RejectReason::NotListedOrDelisted
        );
        assert_eq!(broker.orders[1].reject_reason, RejectReason::InvalidLotSize);
        assert_eq!(account.positions[&sym].sellable_qty, 100);
        market
            .set_day_phase(days[1], TradingPhase::OnBarClose)
            .unwrap();
        for adj in [AdjustMode::Raw, AdjustMode::Forward] {
            assert_eq!(market.history(sym, 99, adj).len(), 1);
            assert!(market.history(hidden, 99, adj).is_empty());
            assert_eq!(market.history(Symbol::from_str(STOCK), 99, adj).len(), 2);
        }
        broker
            .submit(
                &OrderRequest::new(sym, Side::Sell, Qty::shares(100), OrderType::Market),
                days[1],
                TradingPhase::OnBarClose,
                Some(days[2]),
            )
            .unwrap();
        broker.start_day(days[2]);
        market
            .set_day_phase(days[2], TradingPhase::OnBarOpen)
            .unwrap();
        broker
            .match_day(&market, &mut account, &config, days[2])
            .unwrap();
        assert_eq!(broker.fills.len(), 2);
        for fill in broker.fills {
            assert_eq!(fill.stamp_duty, Decimal::ZERO);
            assert_eq!(fill.transfer_fee, Decimal::ZERO);
            assert_eq!(fill.price, d("100.007"));
            assert_eq!(fill.price.scale(), 3);
            assert_eq!(
                fill.commission.is_zero(),
                matches!(code, "511880.SH" | "511990.SH")
            );
        }
    }
    assert!(
        request(&BTreeMap::from([(
            "safe_haven_income".into(),
            "price_only".into()
        )]))
        .is_err()
    );
}

#[test]
fn multi_value_request_validation_and_gold_rule_start() {
    assert!(request(&BTreeMap::new()).unwrap().is_empty());
    let multi = request(&params("511260.SH, 518880.SH")).unwrap();
    assert_eq!(multi, vec![id("511260.SH"), id("518880.SH")]);
    let with_price_only = request(&BTreeMap::from([
        ("safe_haven_etf".into(), "511260.SH,511990.SH".into()),
        ("safe_haven_income".into(), "price_only".into()),
    ]))
    .unwrap();
    assert_eq!(with_price_only, vec![id("511260.SH"), id("511990.SH")]);
    for bad in [
        params(""),
        params("   "),
        params("511260.SH,"),
        params(",518880.SH"),
        params("511260.SH,,518880.SH"),
        params("511260.SH,511260.SH"),
        params("511260.SH,600000.SH"),
        params("511260.SH,511990.SH"),
        BTreeMap::from([
            ("safe_haven_etf".into(), "511260.SH,518880.SH".into()),
            ("safe_haven_income".into(), "price_only".into()),
        ]),
    ] {
        assert!(request(&bad).is_err(), "expected error for {bad:?}");
    }

    // 518880.SH supports T+0 from 2013-07-29 with category=gold and FeeType::Etf.
    let days = ["2013-07-26", "2013-07-29", "2013-07-30"].map(day);
    let mut securities = etfs(days[0]);
    for sec in &mut securities {
        if sec.security_id != id("518880.SH") {
            sec.list_date = day("2015-01-19");
        }
    }
    let mut bars = Vec::new();
    for date in days {
        let mut row = bar(&securities[4], date, "2.651", "2.651");
        row.volume = 10_000;
        row.amount = d("2.651") * d("10000");
        bars.push(row);
    }
    let (_tmp, store) = fixture(&days, securities, bars, vec![]);
    let catalog = store.read_manifest().unwrap().safe_haven_catalog();
    let gold = catalog
        .available
        .iter()
        .find(|i| i.security_id == "518880.SH")
        .expect("518880.SH interval");
    assert_eq!(gold.category, "gold");
    assert_eq!(gold.start_date, "2013-07-29");
    assert_eq!(gold.end_date, "2013-07-30");
    assert_eq!(gold.fee_type, "ETF");
    assert_eq!(
        catalog.diagnostics[4].status, "covered",
        "{:?}",
        catalog.diagnostics[4]
    );
}

#[test]
fn pre_listing_degradation_multi_etf_and_legacy_manifest_tolerance() {
    let dates = [
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
        "2024-01-05",
        "2024-01-08",
    ]
    .map(day);
    let mut securities = etfs(dates[0]);
    // 511260.SH lists on dates[2] (partial pre-listing: 2 days degraded).
    securities[1].list_date = dates[2];
    // 511010.SH lists after window end (all pre-listing: 5 days degraded).
    securities[0].list_date = day("2024-01-09");
    securities.push(stock());
    let mut bars = Vec::new();
    for sec in &securities {
        for &date in &dates {
            if date < sec.list_date {
                continue;
            }
            let price = if sec.security_id == id(STOCK) {
                "10"
            } else {
                "100.007"
            };
            let mut row = bar(sec, date, price, price);
            row.volume = 10_000;
            row.amount = d(price) * d("10000");
            bars.push(row);
        }
    }
    let (_tmp, store) = fixture(&dates, securities, bars, vec![]);
    let manifest = store.read_manifest().unwrap();
    let catalog = manifest.safe_haven_catalog();

    // Verify resolve_window variants.
    assert_eq!(
        catalog.resolve_window(id("518880.SH"), &dates),
        Some(qsuite_store::safe_haven::WindowCoverage::Full {
            active_from: dates[0],
        })
    );
    assert_eq!(
        catalog.resolve_window(id("511260.SH"), &dates),
        Some(
            qsuite_store::safe_haven::WindowCoverage::PartialPreListing {
                active_from: dates[2],
                degraded_days: 2,
            }
        )
    );
    // 511010.SH has no bars within `dates`, so status is outside_window (not covered).
    assert_eq!(catalog.resolve_window(id("511010.SH"), &dates), None);
    // AllPreListing when checked against a sub-window ending before 511260.SH's listing.
    assert_eq!(
        catalog.resolve_window(id("511260.SH"), &dates[..2]),
        Some(qsuite_store::safe_haven::WindowCoverage::AllPreListing {
            active_from: dates[2],
            degraded_days: 2,
        })
    );

    // Multi-ETF MarketView & BacktestEngine emits [SAFE_HAVEN] log and metrics.notices.
    let opts = params("511260.SH,518880.SH");
    let market = MarketView::load(&store, dates[0], dates[4], 0)
        .unwrap()
        .with_stock_access(&store, &opts)
        .unwrap();
    assert_eq!(
        market.safe_haven_notices(),
        &["511260.SH active from 2024-01-04; prior 2 trading days degraded".to_string()]
    );

    struct MultiEtfStrategy;
    impl qsuite_strategy_sdk::Strategy for MultiEtfStrategy {
        fn metadata(&self) -> qsuite_strategy_sdk::StrategyMeta {
            qsuite_strategy_sdk::StrategyMeta {
                name: "multi_etf".into(),
                version: "1.0.0".into(),
                description: String::new(),
            }
        }
        fn on_bar_open(
            &mut self,
            ctx: &mut dyn qsuite_strategy_sdk::StrategyContext,
        ) -> Result<(), String> {
            use qsuite_strategy_sdk::StrategyContextExt;
            let bond = Symbol::from_str("511260.SH");
            let gold = Symbol::from_str("518880.SH");
            let money = Symbol::from_str("511880.SH");
            assert!(ctx.bar(money).is_none());
            assert!(ctx.bar(gold).is_some());
            let idx = ctx.trade_day_index();
            if idx < 2 {
                assert!(ctx.bar(bond).is_none());
                assert!(ctx.security_info(bond).is_none());
                assert!(ctx.history(bond, 5, AdjustMode::Raw).is_empty());
                if idx == 0 {
                    // Attempting a direct order during pre-listing rejects cleanly.
                    ctx.submit_order(&OrderRequest::new(
                        bond,
                        Side::Buy,
                        Qty::shares(100),
                        OrderType::Market,
                    ))?;
                }
            } else if idx == 2 {
                assert!(ctx.bar(bond).is_some());
                ctx.order_target_weight_bps(bond, 2_000, OrderType::Market)?;
                ctx.order_target_weight_bps(gold, 2_000, OrderType::Market)?;
            }
            Ok(())
        }
    }

    let mut strat = MultiEtfStrategy;
    let mut cfg = BacktestConfig::new(dates[0], dates[4]);
    cfg.lookback_days = 0;
    let result = crate::BacktestEngine::run_with_market_view(
        market,
        cfg,
        &mut strat,
        &opts,
        None::<&mut Vec<u8>>,
        None,
    )
    .unwrap();
    let expected_notice = "511260.SH active from 2024-01-04; prior 2 trading days degraded";
    assert_eq!(result.metrics.notices, vec![expected_notice.to_string()]);
    assert!(
        result
            .logs
            .iter()
            .any(|entry| { entry.message == format!("[SAFE_HAVEN] {expected_notice}") })
    );
    assert_eq!(
        result.orders[0].reject_reason,
        RejectReason::NotListedOrDelisted
    );
    assert!(
        result
            .fills
            .iter()
            .any(|f| f.symbol == Symbol::from_str("511260.SH"))
    );
    assert!(
        result
            .fills
            .iter()
            .any(|f| f.symbol == Symbol::from_str("518880.SH"))
    );
    assert!(
        result
            .fills
            .iter()
            .all(|f| f.stamp_duty == Decimal::ZERO && f.price.scale() == 3)
    );

    // Legacy 4-element fixed-array `safe_haven.years.<year>.valid` deserializes cleanly as None/unverified.
    let mut raw_manifest = serde_json::to_value(&manifest).unwrap();
    let years = raw_manifest["tables"]["daily_bar"]["safe_haven"]["years"]
        .as_object_mut()
        .unwrap();
    for entry in years.values_mut() {
        entry["valid"] = serde_json::json!(vec![[0u64; 6]; 4]);
    }
    let decoded: qsuite_store::Manifest = serde_json::from_value(raw_manifest).unwrap();
    assert!(
        decoded
            .tables
            .daily_bar
            .as_ref()
            .unwrap()
            .safe_haven
            .is_none()
    );
    let fallback = decoded.safe_haven_catalog();
    assert!(fallback.available.is_empty());
    assert_eq!(fallback.diagnostics.len(), SYMBOLS.len());
    assert!(
        fallback
            .diagnostics
            .iter()
            .all(|d| d.status == "unverified")
    );
}

#[test]
fn coverage_splits_at_gaps_and_survives_frozen_year_reuse() {
    let dates = ["2023-12-29", "2024-01-02", "2024-01-03", "2024-01-04"].map(day);
    let mut securities = etfs(dates[0]);
    securities[2].delist_date = Some(dates[3]);
    securities[3].settlement_cycle = Some(SettlementCycle::TPlus1);
    securities[3].fee_type = Some(FeeType::Etf);
    let mut bars = Vec::new();
    for (i, sec) in securities.iter().enumerate() {
        for date in dates {
            if i == 0 && date == dates[1] || sec.delist_date == Some(date) {
                continue;
            }
            let mut row = bar(sec, date, "100", "100");
            if date == dates[2] {
                row.trade_status = TradeStatus::Suspended;
                row.amount = Decimal::ZERO;
                row.volume = 0;
            }
            bars.push(row);
        }
    }
    let (_tmp, store) = fixture(&dates, securities, bars, vec![]);
    let manifest = store.read_manifest().unwrap();
    let c = manifest.safe_haven_catalog();
    assert_eq!(c.diagnostics[0].missing_days, 1);
    assert_eq!(c.diagnostics[3].status, "rule_mismatch");
    assert!(!c.covers(id(SYMBOLS[0]), dates[0], dates[3]));
    assert!(c.covers(id(SYMBOLS[0]), dates[2], dates[3]));
    assert!(c.covers(id(SYMBOLS[1]), dates[0], dates[3]));
    assert!(!c.covers(id(SYMBOLS[2]), dates[0], dates[3]));
    assert!(!c.covers(id(SYMBOLS[3]), dates[0], dates[3]));
    let mut stale = manifest.clone();
    stale.tables.corporate_action = None;
    assert!(stale.safe_haven_catalog().available.is_empty());
    let mut old = manifest.clone();
    old.tables.daily_bar.as_mut().unwrap().safe_haven = None;
    assert!(old.safe_haven_catalog().available.is_empty());
    change_manifest(&store, |m| *m = old);
    for _ in 0..2 {
        let next = store
            .publish_market_tables(&[], &BTreeMap::new(), false)
            .unwrap();
        assert_eq!(next.safe_haven_catalog(), c);
    }
    let market = MarketView::load(&store, dates[0], dates[3], 0).unwrap();
    assert!(
        market
            .with_stock_access(&store, &params(SYMBOLS[0]))
            .is_err()
    );
}
