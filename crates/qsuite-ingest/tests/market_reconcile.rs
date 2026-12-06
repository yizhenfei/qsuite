use qsuite_core::*;
use qsuite_ingest::*;
use qsuite_store::DataStore;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
#[path = "support/market.rs"]
mod market;
#[path = "support/security.rs"]
mod security;
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "market-reconcile-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn d(s: &str) -> TradeDate {
    s.parse().unwrap()
}
fn n(s: &str) -> Decimal {
    s.parse().unwrap()
}
fn stock() -> SecuritySeed {
    SecuritySeed {
        security_id: "600000.SH".parse().unwrap(),
        security_type: SecurityType::Stock,
        board: Board::Main,
        list_date: CALENDAR_START_DATE,
        delist_date: None,
        is_limit_20_etf: false,
    }
}
fn etf() -> SecuritySeed {
    SecuritySeed {
        security_id: "510300.SH".parse().unwrap(),
        security_type: SecurityType::Etf,
        board: Board::Etf,
        ..stock()
    }
}
fn clean(date: TradeDate, p: Decimal) -> CleanMarketBar {
    CleanMarketBar {
        trade_date: date,
        pre_close: p,
        open: p,
        high: p,
        low: p,
        close: p,
        amount: 100.into(),
        volume: 10,
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
        multi_source_confirmed: true,
    }
}
fn raw(date: TradeDate) -> RawMarketBar {
    RawMarketBar {
        trade_date: date,
        pre_close: Some(10.into()),
        open: 10.into(),
        high: 11.into(),
        low: 9.into(),
        close: 10.into(),
        volume: 100,
        amount: Some(1000.into()),
        trade_status: Some(TradeStatus::Trading),
        is_st: None,
    }
}
fn event(date: TradeDate) -> RawCorporateActionEvent {
    RawCorporateActionEvent {
        security_id: stock().security_id,
        source: "sina".into(),
        ex_date: date,
        cash_dividend_per_unit: Decimal::ONE,
        bonus_ratio: Decimal::ZERO,
        rights_ratio: Decimal::ZERO,
        rights_price: None,
        split_multiplier: None,
    }
}
#[test]
fn single_primary_bars_suspended_pre_close_patches_and_delisting_countback() {
    let tmp = Temp::new();
    let mut audit = AuditLog::create(&tmp.0, "bars").unwrap();
    let d0 = d("2020-06-01");
    let d1 = d("2020-06-02");
    let d2 = d("2020-06-03");
    let d3 = d("2020-06-04");
    let end = d("2020-06-05");
    let cal = TradingCalendar::new(vec![d0.prev_day().unwrap(), d0, d1, d2, d3, end]).unwrap();
    let s = SecuritySeed {
        list_date: d0.prev_day().unwrap(),
        delist_date: None,
        ..stock()
    };

    // d1: Suspended bar with official ex-dividend pre_close = 4.00 (preserved, not overwritten with 10.00!)
    // d2: Zero-volume Trading bar (preserved as Trading with volume = 0)
    // d3: Resumption Trading bar at pre_close = 4.00
    let bao = [
        raw(d0),
        RawMarketBar {
            trade_date: d1,
            pre_close: Some(4.into()),
            open: 4.into(),
            high: 4.into(),
            low: 4.into(),
            close: 4.into(),
            volume: 0,
            amount: Some(Decimal::ZERO),
            trade_status: Some(TradeStatus::Suspended),
            is_st: Some(true),
        },
        RawMarketBar {
            trade_date: d2,
            pre_close: Some(4.into()),
            open: 4.into(),
            high: 4.into(),
            low: 4.into(),
            close: 4.into(),
            volume: 0,
            amount: Some(Decimal::ZERO),
            trade_status: Some(TradeStatus::Trading),
            is_st: Some(false),
        },
        RawMarketBar {
            trade_date: d3,
            pre_close: Some(4.into()),
            open: n("4.10"),
            high: n("4.20"),
            low: n("4.00"),
            close: n("4.15"),
            volume: 100,
            amount: Some(412.into()),
            trade_status: Some(TradeStatus::Trading),
            is_st: Some(false),
        },
    ];
    let rows =
        build_security_daily_bars(&s, &cal, d3, &bao, &[], None, None, None, Some(&mut audit))
            .unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].close, 10.into());
    assert_eq!(rows[1].trade_status, TradeStatus::Suspended);
    assert_eq!(rows[1].pre_close, 4.into());
    assert_eq!(rows[1].close, 4.into());
    assert_eq!(rows[1].risk_status, RiskStatus::St);
    assert_eq!(rows[2].trade_status, TradeStatus::Trading);
    assert_eq!(rows[2].volume, 0);
    assert_eq!(rows[3].pre_close, 4.into());

    // Patches: truncate, drop, override, and regime delisting overrides
    let patch_set = MarketPatchSet::from_toml_strs(
        r#"
[[truncate]]
security_id = "600000.SH"
after = "2020-06-03"
reason = "test tail truncate"

[[drop]]
security_id = "600000.SH"
trade_date = "2020-06-02"
reason = "drop raw d1 to become implicit suspension"

[[override]]
security_id = "600000.SH"
trade_date = "2020-06-03"
pre_close = "10.00"
open = "10.00"
high = "10.00"
low = "10.00"
close = "10.00"
is_st = true
reason = "align d2 after dropping d1"
"#,
        "",
        "",
    )
    .unwrap();
    let patched_rows = build_security_daily_bars(
        &s,
        &cal,
        d3,
        &bao,
        &[],
        patch_set.daily_bar(s.security_id),
        None,
        None,
        Some(&mut audit),
    )
    .unwrap();
    assert_eq!(patched_rows.len(), 4);
    assert_eq!(patched_rows[1].trade_status, TradeStatus::Suspended);
    assert_eq!(patched_rows[1].pre_close, 10.into());
    assert_eq!(patched_rows[2].risk_status, RiskStatus::St);
    assert_eq!(patched_rows[3].trade_status, TradeStatus::Suspended);

    // Delisted SSE ETF fallback when primary BaoStock is empty
    let delisted_etf = SecuritySeed {
        delist_date: Some(end),
        ..etf()
    };
    let yun_rows = build_security_daily_bars(
        &delisted_etf,
        &cal,
        end,
        &[],
        &[raw(d0)],
        None,
        None,
        None,
        Some(&mut audit),
    )
    .unwrap();
    assert_eq!(yun_rows.len(), 4);
    assert!(yun_rows.iter().all(|b| b.risk_status == RiskStatus::Normal));

    // Pre-delist trailing suspensions do NOT consume the 15 traded days of Delisting arrangement
    let delist_day = d("2022-05-25");
    let all_dates: Vec<_> = (1..=25)
        .rev()
        .map(|k| TradeDate::from_days_since_epoch(delist_day.days_since_epoch() - k).unwrap())
        .collect();
    let delist_cal = TradingCalendar::new(all_dates.clone()).unwrap();
    let delist_sec = SecuritySeed {
        list_date: all_dates[0],
        delist_date: Some(delist_day),
        ..stock()
    };
    let mut delist_bao = Vec::new();
    // 5 normal traded days (indices 0..5), 15 delisting traded days (5..20), 5 trailing suspended days (20..25)
    for (idx, &dt) in all_dates.iter().enumerate() {
        if idx < 20 {
            delist_bao.push(raw(dt));
        } else {
            delist_bao.push(RawMarketBar {
                trade_date: dt,
                volume: 0,
                amount: Some(Decimal::ZERO),
                trade_status: Some(TradeStatus::Suspended),
                ..raw(dt)
            });
        }
    }
    let delist_built = build_security_daily_bars(
        &delist_sec,
        &delist_cal,
        delist_day,
        &delist_bao,
        &[],
        None,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(
        delist_built[..5]
            .iter()
            .all(|b| b.risk_status == RiskStatus::Normal)
    );
    assert!(
        delist_built[5..]
            .iter()
            .all(|b| b.risk_status == RiskStatus::Delisting)
    );

    // Merger delisting with no_arrangement = true keeps Normal
    let merger_patch = MarketPatchSet::from_toml_strs(
        "",
        "",
        r#"
[[delisting]]
security_id = "600000.SH"
no_arrangement = true
reason = "换股吸收合并无退市整理期"
"#,
    )
    .unwrap();
    let merger_built = build_security_daily_bars(
        &delist_sec,
        &delist_cal,
        delist_day,
        &delist_bao,
        &[],
        None,
        merger_patch.regime(delist_sec.security_id),
        None,
        None,
    )
    .unwrap();
    assert!(
        merger_built
            .iter()
            .all(|b| b.risk_status == RiskStatus::Normal)
    );

    // Invalid VWAP is strictly rejected
    let bad_vwap = RawMarketBar {
        amount: Some(99_999.into()),
        ..raw(d0)
    };
    assert!(
        build_security_daily_bars(&s, &cal, d0, &[bad_vwap], &[], None, None, None, None).is_err()
    );

    let log = fs::read_to_string(audit.path()).unwrap();
    assert!(
        log.contains("patch_truncate")
            && log.contains("patch_drop")
            && log.contains("patch_override")
            && log.contains("single_source_fallback")
    );
}
#[test]
fn corporate_action_reference_matching_and_reverse_check() {
    let tmp = Temp::new();
    let mut log = AuditLog::create(&tmp.0, "events").unwrap();
    let first = d("2020-06-01");
    let day = first.next_day().unwrap();
    let mut bars = [clean(first, 10.into()), clean(day, 3.into())];
    let chosen = RawCorporateActionEvent {
        source: "jqka".into(),
        bonus_ratio: 2.into(),
        ..event(day)
    };
    let actions = reconcile_and_check_corporate_actions(
        &stock(),
        &mut bars,
        &[event(day), chosen],
        Some(&mut log),
    )
    .unwrap();
    assert_eq!(actions[0].share_multiplier, 3.into());
    assert_eq!(actions[0].cum_adj_factor, n("3.3333333333"));
    bars[1] = clean(day, n("9.09"));
    reconcile_and_check_corporate_actions(&stock(), &mut bars, &[event(day)], Some(&mut log))
        .unwrap();
    bars[1] = clean(day, n("9.12"));
    assert!(matches!(
        reconcile_and_check_corporate_actions(&stock(), &mut bars, &[event(day)], Some(&mut log)),
        Err(IngestError::QuorumFailed { .. })
    ));
    bars[1] = clean(day, n("9.99"));
    assert!(matches!(
        reconcile_and_check_corporate_actions(&stock(), &mut bars, &[], Some(&mut log)),
        Err(IngestError::QuorumFailed { .. })
    ));
    bars[0].trade_date = d("1994-01-03");
    bars[1] = clean(d("1994-01-04"), n("8.96"));
    let early = event(bars[1].trade_date);
    reconcile_and_check_corporate_actions(&stock(), &mut bars, &[early], None).unwrap();
    reconcile_and_check_corporate_actions(&stock(), &mut bars, &[], Some(&mut log)).unwrap();
    assert_eq!(bars[1].pre_close, 10.into());
    let text = fs::read_to_string(log.path()).unwrap();
    for expected in [
        "quorum_error",
        "differential_distribution",
        "early_reference_alignment",
        "discrepancy_resolved",
        "single_source_fallback",
    ] {
        assert!(text.contains(expected));
    }
}
#[test]
fn rights_etf_split_and_reverse_split() {
    let a = d("2021-03-01");
    let b = a.next_day().unwrap();
    let c = b.next_day().unwrap();
    let mut bars = [clean(a, 10.into()), clean(b, n("9.20"))];
    let rights = RawCorporateActionEvent {
        cash_dividend_per_unit: Decimal::ZERO,
        rights_price: Some(6.into()),
        rights_ratio: n("0.25"),
        ..event(b)
    };
    let rows = reconcile_and_check_corporate_actions(&stock(), &mut bars, &[rights], None).unwrap();
    assert_eq!(rows[0].share_multiplier, n("1.08695652"));
    let mut simultaneous = [clean(a, 10.into()), clean(b, n("4.5"))];
    let cash = RawCorporateActionEvent {
        security_id: etf().security_id,
        ..event(b)
    };
    let split = RawCorporateActionEvent {
        cash_dividend_per_unit: Decimal::ZERO,
        split_multiplier: Some(2.into()),
        ..cash.clone()
    };
    let combined =
        reconcile_and_check_corporate_actions(&etf(), &mut simultaneous, &[cash, split], None)
            .unwrap();
    assert_eq!(
        (
            combined[0].cash_dividend_per_unit,
            combined[0].share_multiplier
        ),
        (1.into(), 2.into())
    );
    let mut bars = [clean(a, 10.into()), clean(b, 5.into()), clean(c, 10.into())];
    let events = [(b, "2"), (c, "0.5")].map(|(day, m)| RawCorporateActionEvent {
        security_id: etf().security_id,
        cash_dividend_per_unit: Decimal::ZERO,
        split_multiplier: Some(n(m)),
        ..event(day)
    });
    let rows = reconcile_and_check_corporate_actions(&etf(), &mut bars, &events, None).unwrap();
    assert_eq!(rows[0].share_multiplier, 2.into());
    assert_eq!(rows[1].share_multiplier, n("0.5"));
    assert_eq!(rows[1].cum_adj_factor, Decimal::ONE);
}
#[test]
fn factor_rounds_each_of_one_hundred_events() {
    let mut day = d("2010-01-01");
    let mut bars = vec![clean(day, 10.into())];
    let mut events = vec![];
    for _ in 0..100 {
        day = day.next_day().unwrap();
        bars.push(CleanMarketBar {
            pre_close: n("9.97"),
            ..clean(day, 10.into())
        });
        events.push(RawCorporateActionEvent {
            cash_dividend_per_unit: n("0.03"),
            ..event(day)
        });
    }
    let rows = reconcile_and_check_corporate_actions(&stock(), &mut bars, &events, None).unwrap();
    let mut raw = 10_000_000_000i128;
    for r in rows {
        raw = (raw * 1000 + 498) / 997;
        assert_eq!(r.cum_adj_factor, Decimal::from_i128_with_scale(raw, 10));
    }
}
#[test]
fn ipo_windows_and_regular_price_limits() {
    for (board, list, count) in [
        (Board::Star, "2019-07-22", 5),
        (Board::ChiNext, "2020-08-24", 5),
        (Board::Main, "2023-04-10", 5),
        (Board::ChiNext, "2020-08-21", 1),
        (Board::Main, "2023-04-07", 1),
    ] {
        let sec = SecuritySeed {
            board,
            list_date: d(list),
            ..stock()
        };
        let bars: Vec<_> = (0..6)
            .map(|i| {
                clean(
                    TradeDate::from_days_since_epoch(sec.list_date.days_since_epoch() + i).unwrap(),
                    10.into(),
                )
            })
            .collect();
        let rows = calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).unwrap();
        assert!(rows[..count].iter().all(|r| !r.has_price_limit));
        assert!(rows[count..].iter().all(|r| r.has_price_limit));
    }
    for (board, risk, day, p, upper) in [
        (
            Board::Main,
            RiskStatus::Normal,
            "2000-02-01",
            "10.15",
            "11.17",
        ),
        (Board::Main, RiskStatus::Normal, "1996-12-15", "10", "0"),
        (
            Board::Main,
            RiskStatus::Normal,
            "1996-12-16",
            "10.05",
            "11.06",
        ),
        (Board::Main, RiskStatus::St, "2026-07-05", "10", "10.5"),
        (Board::Main, RiskStatus::St, "2026-07-06", "10", "11"),
        (Board::ChiNext, RiskStatus::St, "2020-08-23", "10", "10.5"),
        (Board::ChiNext, RiskStatus::St, "2020-08-24", "10", "12"),
        (Board::Star, RiskStatus::St, "2020-08-24", "10", "12"),
        (
            Board::Etf,
            RiskStatus::Normal,
            "2020-08-24",
            "1.235",
            "1.359",
        ),
    ] {
        let sec = SecuritySeed {
            board,
            ..if board == Board::Etf { etf() } else { stock() }
        };
        let bar = CleanMarketBar {
            risk_status: risk,
            ..clean(d(day), n(p))
        };
        let rows = calculate_price_limits(
            &sec,
            &[clean(d(day).prev_day().unwrap(), n(p)), bar],
            &BTreeSet::new(),
            None,
        )
        .unwrap();
        assert_eq!(rows[1].limit_up, n(upper));
    }
    let sec = SecuritySeed {
        is_limit_20_etf: true,
        ..etf()
    };
    let day = d("2026-01-01");
    assert_eq!(
        calculate_price_limits(&sec, &[clean(day, 10.into())], &BTreeSet::new(), None).unwrap()[0]
            .limit_down,
        8.into()
    );
    let special = BTreeSet::from([day]);
    assert!(
        !calculate_price_limits(&sec, &[clean(day, 10.into())], &special, None).unwrap()[0]
            .has_price_limit
    );
}
#[test]
fn delisting_first_trade_and_szse_average() {
    let sec = SecuritySeed {
        security_id: "000001.SZ".parse().unwrap(),
        ..stock()
    };
    let mut day = d("2001-12-25");
    let mut bars = vec![clean(day, 10.into())];
    for _ in 0..3 {
        day = day.next_day().unwrap();
        bars.push(CleanMarketBar {
            risk_status: RiskStatus::Delisting,
            ..clean(day, 10.into())
        });
    }
    bars[1].trade_status = TradeStatus::Suspended;
    bars[1].amount = Decimal::ZERO;
    bars[1].volume = 0;
    bars[3].high = n("11.22");
    bars[3].low = n("8.82");
    let rows = calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).unwrap();
    assert!(!rows[2].has_price_limit);
    assert_eq!(rows[3].limit_up, n("11.22"));
    assert_eq!(rows[3].limit_down, n("8.82"));
    bars[3].multi_source_confirmed = false;
    assert!(calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).is_err());
    bars[3].multi_source_confirmed = true;
    bars[3].high = n("11.23");
    assert!(calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).is_err());
}
#[test]
fn build_verify_and_incremental_freeze() {
    let tmp = Temp::new();
    let store = DataStore::new(&tmp.0);
    let cache = RawCache::new(store.raw_dir());
    let config = HttpConfig {
        min_domain_interval: Duration::ZERO,
        ..Default::default()
    };
    let security_http =
        HttpClient::with_transport(config.clone(), Arc::new(security::SecuritySources));
    let end = d("1991-01-02");
    fetch_security_raw(&security_http, &cache, end, false).unwrap();
    let calendar = TradingCalendar::new(vec![
        CALENDAR_START_DATE,
        d("1990-12-20"),
        d("1990-12-21"),
        end,
    ])
    .unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    build_security_info(&store, end, None).unwrap();
    let seeds = build_security_seeds_from_raw(cache.root(), end).unwrap();
    let http = HttpClient::with_transport(config, Arc::new(market::MarketSources));
    let mut bao = market::MarketBao;
    let batch = BatchConfig {
        source_intervals: BTreeMap::new(),
        ..Default::default()
    };
    let ctx = MarketFetchContext {
        http: &http,
        baostock: qsuite_ingest::BaoStockPool::single(&mut bao),
        cache: &cache,
        cutoff_date: end,
        force: false,
        config: &batch,
        cancel_flag: Default::default(),
    };
    for outcome in [
        fetch_market_daily_bar_raw(&ctx, &seeds),
        fetch_market_corporate_action_raw(&ctx, &seeds),
        fetch_market_risk_history_raw(&ctx, &seeds, &BTreeMap::new()),
    ] {
        assert!(outcome.failed.is_empty(), "{:?}", outcome.failed);
    }
    let (actions, years, m) = build_market_tables(&store, end, true, None).unwrap();
    assert_eq!(actions, store.verify_corporate_action().unwrap());
    assert_eq!(years.len(), 2);
    let (_, changed, m2) = build_market_tables(&store, end, false, None).unwrap();
    assert_eq!(changed.keys().copied().collect::<Vec<_>>(), [1991]);
    assert_eq!(
        m.tables.daily_bar.unwrap().partitions[0],
        m2.tables.daily_bar.unwrap().partitions[0]
    );
    let special = "market/price_limit/unlimited_special_dates/600000.SH.json";
    cache
        .write(
            special,
            "fixture",
            200,
            br#"{"1991-01-02":["exchange","archive"]}"#,
        )
        .unwrap();
    let mut audit = AuditLog::create(&tmp.0, "rules").unwrap();
    assert_eq!(
        build_market_tables(&store, end, true, Some(&mut audit))
            .unwrap()
            .1
            .len(),
        2
    );
    assert!(
        fs::read_to_string(audit.path())
            .unwrap()
            .contains("verified_unlimited_date")
    );
    cache
        .write(special, "fixture", 200, br#"{"1991-01-02":["exchange"]}"#)
        .unwrap();
    assert!(build_market_tables(&store, end, true, None).is_err());
    assert_eq!(store.verify_daily_bar().unwrap().len(), 4);
}

#[test]
fn quorum_excludes_minority_misdated_events_while_layer1_rejects_consensus_first_day() {
    let tmp = Temp::new();
    let mut log = AuditLog::create(&tmp.0, "quorum-layers").unwrap();
    let d0 = d("1991-04-03");
    let d1 = d("1991-04-04");
    let d2 = d("1991-05-02");
    let mut bars = [
        clean(d0, 49.into()),
        clean(d1, 49.into()),
        CleanMarketBar {
            pre_close: n("34.79"),
            ..clean(d2, n("34.79"))
        },
    ];
    let em_true = RawCorporateActionEvent {
        source: "eastmoney_det".into(),
        cash_dividend_per_unit: n("0.3"),
        bonus_ratio: n("0.4"),
        ..event(d2)
    };
    let sohu_true = RawCorporateActionEvent {
        source: "sohu_div".into(),
        ..em_true.clone()
    };
    let sina_misdated_first_day = RawCorporateActionEvent {
        source: "sina".into(),
        ex_date: d0,
        ..em_true.clone()
    };
    let sina_misdated_non_gap = RawCorporateActionEvent {
        source: "sina".into(),
        ex_date: d1,
        ..em_true.clone()
    };
    // Layer 2: 2/3 majority (eastmoney + sohu_div) votes None on d0 & d1 and Some on d2.
    let actions = reconcile_and_check_corporate_actions_with_providers(
        &stock(),
        &mut bars,
        &[
            sina_misdated_first_day.clone(),
            sina_misdated_non_gap,
            em_true.clone(),
            sohu_true.clone(),
        ],
        &["sina", "eastmoney", "sohu_div"],
        Some(&mut log),
    )
    .unwrap();
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].ex_date, d2);
    let audit = fs::read_to_string(log.path()).unwrap();
    assert!(audit.contains("discrepancy_resolved"));
    assert!(audit.contains("\"chosen\":\"None\""));

    // Layer 1: a consensus event on listing day (no previous close) MUST fail strictly.
    let em_first_day = RawCorporateActionEvent {
        source: "eastmoney_det".into(),
        ex_date: d0,
        ..em_true
    };
    let err = reconcile_and_check_corporate_actions_with_providers(
        &stock(),
        &mut bars,
        &[sina_misdated_first_day, em_first_day],
        &["sina", "eastmoney", "sohu_div"],
        None,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("missing previous close for event"),
        "{err}"
    );
}
