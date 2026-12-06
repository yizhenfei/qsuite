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
        is_recode_continuation: false,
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
    for (idx, &dt) in all_dates.iter().enumerate() {
        if idx < 20 && idx != 4 {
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
    let bonus_and_cash = RawCorporateActionEvent {
        source: "eastmoney_det".into(),
        bonus_ratio: 2.into(),
        ..event(day)
    };
    let actions = reconcile_and_check_corporate_actions(
        &stock(),
        &mut bars,
        &[bonus_and_cash],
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
    ] {
        assert!(text.contains(expected));
    }
}
#[test]
fn embedded_share_reform_overrides_raw_cash_dividend() {
    let sec = SecuritySeed {
        security_id: "000031.SZ".parse().unwrap(),
        ..stock()
    };
    let ex_date = d("2006-02-14");
    let bars = [clean(d("2006-02-13"), n("7.33")), clean(ex_date, n("7.23"))];
    let events = [RawCorporateActionEvent {
        security_id: sec.security_id,
        cash_dividend_per_unit: n("0.10"),
        ..event(ex_date)
    }];
    let ordinary =
        check_and_apply_corporate_actions(&sec, &mut bars.clone(), &events, None, None).unwrap();
    assert_eq!(ordinary.len(), 1);
    assert_eq!(ordinary[0].action_kind, ActionKind::Ordinary);
    assert_eq!(ordinary[0].cash_dividend_per_unit, n("0.10"));
    assert_eq!(ordinary[0].share_multiplier, Decimal::ONE);

    let patches = MarketPatchSet::embedded().unwrap();
    let patch = patches.corporate_action(sec.security_id).unwrap();
    let mut bars = bars;
    let reform =
        check_and_apply_corporate_actions(&sec, &mut bars, &events, Some(patch), None).unwrap();
    assert_eq!(reform.len(), 1);
    assert_eq!(reform[0].ex_date, ex_date);
    assert_eq!(reform[0].action_kind, ActionKind::ShareReform);
    assert_eq!(reform[0].cash_dividend_per_unit, n("0.27"));
    assert_eq!(reform[0].share_multiplier, n("1.26"));
    assert_eq!(reform[0].cum_adj_factor, n("1.3081869688"));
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
    let rights = &rows[0];
    assert_eq!(rights.action_kind, ActionKind::RightsIssue);
    assert_eq!(rights.share_multiplier, Decimal::ONE);
    assert_eq!(rights.rights_ratio, n("0.25"));
    assert_eq!(rights.rights_price, n("6.0000"));
    assert_eq!(rights.cum_adj_factor, n("1.0869565217"));
    assert_eq!(rights.cash_dividend_per_unit.scale(), DIVIDEND_SCALE);
    assert_eq!(rights.share_multiplier.scale(), DIVIDEND_SCALE);
    assert_eq!(rights.rights_ratio.scale(), DIVIDEND_SCALE);
    assert_eq!(rights.rights_price.scale(), PRICE_SCALE);
    assert_eq!(rights.cum_adj_factor.scale(), ADJ_FACTOR_SCALE);
    let suspended = CleanMarketBar {
        trade_status: TradeStatus::Suspended,
        ..clean(b, 10.into())
    };
    let mut suspended_bars = [clean(a, 10.into()), suspended];
    let rows =
        reconcile_and_check_corporate_actions(&stock(), &mut suspended_bars, &[event(b)], None)
            .unwrap();
    assert_eq!(rows[0].action_kind, ActionKind::Ordinary);
    assert_eq!(rows[0].cum_adj_factor, n("1.1111111111"));
    assert_eq!(suspended_bars[1].close, 9.into());

    let mut simultaneous = [clean(a, 10.into()), clean(b, n("4.5"))];
    let cash = RawCorporateActionEvent {
        security_id: etf().security_id,
        ..event(b)
    };
    let split = RawCorporateActionEvent {
        cash_dividend_per_unit: Decimal::ZERO,
        split_multiplier: Some(2.into()),
        source: "fundf10".into(),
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
        source: "fundf10".into(),
        ..event(day)
    });
    let rows = reconcile_and_check_corporate_actions(&etf(), &mut bars, &events, None).unwrap();
    assert!(
        rows.iter()
            .all(|row| row.action_kind == ActionKind::EtfSplit)
    );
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
        is_recode_continuation: false,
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
    assert!(rows[2].has_price_limit);
    assert_eq!(rows[3].limit_up, n("11.22"));
    assert_eq!(rows[3].limit_down, n("8.82"));
    bars[3].multi_source_confirmed = false;
    assert!(calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).is_err());
    bars[3].multi_source_confirmed = true;
    bars[3].high = n("11.23");
    assert!(calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).is_err());
}

#[test]
fn delisting_day_one_depends_on_board_date_and_traded_session_count() {
    for (board, first, sessions, expected) in [
        (Board::Main, "2017-07-17", 30, Some((11, 9))),
        (Board::ChiNext, "2020-08-24", 30, Some((12, 8))),
        (Board::Star, "2020-12-31", 15, Some((12, 8))),
        (Board::Main, "2020-12-31", 15, Some((11, 9))),
        (Board::Main, "2021-01-01", 15, None),
        (Board::Main, "2021-03-29", 30, Some((11, 9))),
        (Board::Main, "2022-05-05", 30, Some((11, 9))),
        (Board::ChiNext, "2022-05-05", 30, Some((12, 8))),
        (Board::Main, "2022-06-13", 15, None),
    ] {
        let sec = SecuritySeed { board, ..stock() };
        let first = d(first);
        let day =
            |offset| TradeDate::from_days_since_epoch(first.days_since_epoch() + offset).unwrap();
        let mut bars = vec![
            clean(day(-2), 10.into()),
            CleanMarketBar {
                risk_status: RiskStatus::Delisting,
                trade_status: TradeStatus::Suspended,
                volume: 0,
                amount: Decimal::ZERO,
                ..clean(day(-1), 10.into())
            },
        ];
        bars.extend((0..sessions).map(|offset| CleanMarketBar {
            risk_status: RiskStatus::Delisting,
            ..clean(day(offset), 10.into())
        }));
        let rows = calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).unwrap();
        assert!(rows[1].has_price_limit);
        assert!(rows[3..].iter().all(|row| row.has_price_limit));
        assert_eq!(
            rows[2].has_price_limit,
            expected.is_some(),
            "{board:?} {first}"
        );
        let (up, down) = expected.unwrap_or_default();
        assert_eq!(
            (rows[2].limit_up, rows[2].limit_down),
            (up.into(), down.into())
        );
        let consolidation =
            calculate_price_limits(&sec, &bars[1..], &BTreeSet::new(), None).unwrap();
        assert_eq!(consolidation, rows[1..]);
    }
}

#[test]
fn verified_s_stock_intervals_restore_frozen_bar_and_price_limits() {
    let patches = MarketPatchSet::embedded().unwrap();
    let dates = ["2007-04-23", "2007-04-24", "2007-04-25"].map(d);
    let [prior, frozen, next] = dates;
    let sec = SecuritySeed {
        security_id: "600898.SH".parse().unwrap(),
        list_date: prior,
        ..stock()
    };
    let regime = patches.regime(sec.security_id).unwrap();
    let calendar = TradingCalendar::new(dates.into()).unwrap();
    let raw_rows = [
        RawMarketBar {
            pre_close: Some(n("9.29")),
            open: n("9.29"),
            high: n("9.49"),
            low: n("9.10"),
            close: n("9.33"),
            volume: 3721514,
            amount: Some(34564857.into()),
            ..raw(prior)
        },
        RawMarketBar {
            pre_close: Some(n("9.33")),
            volume: 0,
            amount: Some(Decimal::ZERO),
            trade_status: Some(TradeStatus::Suspended),
            ..raw(frozen)
        },
    ];
    let clean_rows = build_security_daily_bars(
        &sec,
        &calendar,
        next,
        &raw_rows,
        &[],
        patches.daily_bar(sec.security_id),
        Some(regime),
        None,
        None,
    )
    .unwrap();
    let rows = calculate_price_limits_with_s_ranges(
        &sec,
        &clean_rows,
        &BTreeSet::new(),
        &regime.s_stock_5pct,
        None,
    )
    .unwrap();
    for (row, date, pre_close, up, down) in [
        (&rows[1], frozen, "9.33", "9.80", "8.86"),
        (&rows[2], next, "9.03", "9.48", "8.58"),
    ] {
        assert_eq!(row.trade_date, date);
        assert_eq!(row.trade_status, TradeStatus::Trading);
        assert_eq!(row.risk_status, RiskStatus::Normal);
        assert!(row.has_price_limit);
        assert_eq!(row.pre_close, n(pre_close));
        assert_eq!((row.limit_up, row.limit_down), (n(up), n(down)));
    }
    assert_eq!(rows[1].close, n("9.03"));
    assert_eq!(rows[1].volume, 4368416);
    assert_eq!(rows[1].amount, 39827926.into());
}

#[test]
fn s_stock_regime_patch_validates_and_limits_inclusive_normal_sessions() {
    let parse = |id, start, end, reason| {
        MarketPatchSet::from_toml_strs(
            "",
            "",
            &format!(
                "[[s_stock_5pct]]\nsecurity_id = \"{id}\"\nstart_date = \"{start}\"\nend_date = \"{end}\"\nreason = \"{reason}\""
            ),
        )
    };
    for (id, start, end, reason) in [
        ("510300.SH", "2007-01-08", "2007-01-09", "fixture"),
        ("invalid", "2007-01-08", "2007-01-09", "fixture"),
        ("600000.SH", "2007-01-08", "2007-01-09", " "),
        ("600000.SH", "2007-01-07", "2007-01-09", "fixture"),
        ("600000.SH", "2007-01-09", "2007-01-08", "fixture"),
    ] {
        assert!(parse(id, start, end, reason).is_err());
    }
    let patches = parse("600000.SH", "2007-01-08", "2007-01-10", "fixture").unwrap();
    let sec = SecuritySeed {
        is_recode_continuation: true,
        ..stock()
    };
    let regime = patches.regime(sec.security_id).unwrap();
    let bars = [
        clean(d("2007-01-05"), 10.into()),
        clean(d("2007-01-08"), 10.into()),
        CleanMarketBar {
            risk_status: RiskStatus::Delisting,
            ..clean(d("2007-01-09"), 10.into())
        },
        clean(d("2007-01-10"), 10.into()),
        clean(d("2007-01-11"), 10.into()),
    ];
    let rows = calculate_price_limits_with_s_ranges(
        &sec,
        &bars,
        &BTreeSet::new(),
        &regime.s_stock_5pct,
        None,
    )
    .unwrap();
    for (row, (up, down)) in rows.iter().zip([
        ("11", "9"),
        ("10.5", "9.5"),
        ("11", "9"),
        ("10.5", "9.5"),
        ("11", "9"),
    ]) {
        assert_eq!((row.limit_up, row.limit_down), (n(up), n(down)));
    }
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
fn single_primary_corporate_action_patches_dual_dividends_and_etf_split_t_plus_1() {
    let tmp = Temp::new();
    let mut log = AuditLog::create(&tmp.0, "ca-patches").unwrap();

    // 1. Dual same-day cash dividends in eastmoney_det sum cleanly, while eastmoney_bf supplement does not double-count
    let d0 = d("2026-06-01");
    let d1 = d("2026-06-02");
    let mut dual_bars = [clean(d0, n("505.80")), clean(d1, n("504.81"))];
    let div_a = RawCorporateActionEvent {
        source: "eastmoney_det".into(),
        cash_dividend_per_unit: n("0.6439837"),
        ..event(d1)
    };
    let div_b = RawCorporateActionEvent {
        source: "eastmoney_det".into(),
        cash_dividend_per_unit: n("0.3467605"),
        ..event(d1)
    };
    let bf_dup = RawCorporateActionEvent {
        source: "eastmoney_bf".into(),
        cash_dividend_per_unit: n("0.644"),
        ..event(d1)
    };
    let dual_res = check_and_apply_corporate_actions(
        &stock(),
        &mut dual_bars,
        &[event(d1), div_a, div_b, bf_dup],
        None,
        Some(&mut log),
    )
    .unwrap();
    assert_eq!(dual_res.len(), 1);
    assert_eq!(dual_res[0].cash_dividend_per_unit, n("0.9907442"));

    // 2. ETF fundf10 split on benchmark date T (no gap on T) aligns to T+1 effective ex-date
    let fri = d("2025-11-07");
    let mon = d("2025-11-10");
    let mut etf_bars = [
        clean(d("2025-11-06"), n("1.181")),
        CleanMarketBar {
            pre_close: n("1.181"),
            close: n("1.184"),
            ..clean(fri, n("1.184"))
        },
        clean(mon, n("0.592")),
    ];
    let f10_split = RawCorporateActionEvent {
        security_id: etf().security_id,
        source: "fundf10".into(),
        ex_date: fri,
        cash_dividend_per_unit: Decimal::ZERO,
        bonus_ratio: Decimal::ZERO,
        rights_ratio: Decimal::ZERO,
        rights_price: None,
        split_multiplier: Some(2.into()),
    };
    let etf_res = check_and_apply_corporate_actions(
        &etf(),
        &mut etf_bars,
        &[f10_split],
        None,
        Some(&mut log),
    )
    .unwrap();
    assert_eq!(etf_res.len(), 1);
    assert_eq!(etf_res[0].ex_date, mon);
    assert_eq!(etf_res[0].share_multiplier, 2.into());
    assert_eq!(etf_res[0].cum_adj_factor, 2.into());

    let mut patch_bars = [
        clean(d("2022-01-03"), n("3.08")),
        clean(d("2022-01-04"), n("3.08")),
        clean(d("2022-01-05"), n("2.97")),
    ];
    let bogus_on_d4 = RawCorporateActionEvent {
        source: "eastmoney_det".into(),
        cash_dividend_per_unit: Decimal::ZERO,
        bonus_ratio: 2.into(),
        ..event(d("2022-01-04"))
    };
    let err = check_and_apply_corporate_actions(
        &stock(),
        &mut patch_bars,
        std::slice::from_ref(&bogus_on_d4),
        None,
        None,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("no event explains official reference price")
    );
    let patch_set = MarketPatchSet::from_toml_strs(
        "",
        r#"
[[drop]]
security_id = "600000.SH"
ex_date = "2022-01-04"
reason = "源端误记除权日期，当日盘面无跳空"

[[upsert]]
security_id = "600000.SH"
ex_date = "2022-01-05"
action_kind = "Restructuring"
cash_dividend_per_unit = "0"
share_multiplier = "1.0"
reason = "破产重整资本公积转增按投资人受让价下调除权参考价"

[[upsert]]
security_id = "600000.SH"
ex_date = "2006-01-12"
action_kind = "ShareReform"
bonus_ratio = "0.3"
reason = "股权分置改革送股"
"#,
        "",
    )
    .unwrap();
    let patched_ca = check_and_apply_corporate_actions(
        &stock(),
        &mut patch_bars,
        &[bogus_on_d4],
        patch_set.corporate_action(stock().security_id),
        Some(&mut log),
    )
    .unwrap();
    assert_eq!(patched_ca.len(), 1);
    assert_eq!(patched_ca[0].ex_date, d("2022-01-05"));
    assert_eq!(patched_ca[0].action_kind, ActionKind::Restructuring);
    assert_eq!(patched_ca[0].cash_dividend_per_unit, Decimal::ZERO);
    assert_eq!(patched_ca[0].share_multiplier, Decimal::ONE);
    assert_eq!(patched_ca[0].cum_adj_factor, n("1.0370370370"));

    let mut reform_bars = [
        clean(d("2006-01-11"), n("10.00")),
        clean(d("2006-01-12"), n("10.00")),
    ];
    let reform_ca = check_and_apply_corporate_actions(
        &stock(),
        &mut reform_bars,
        &[],
        patch_set.corporate_action(stock().security_id),
        Some(&mut log),
    )
    .unwrap();
    assert_eq!(reform_ca.len(), 1);
    assert_eq!(reform_ca[0].action_kind, ActionKind::ShareReform);
    assert_eq!(reform_ca[0].share_multiplier, n("1.3"));
    assert_eq!(reform_ca[0].cum_adj_factor, n("1.3000000000"));

    // 4. Split-share era partial rights participation (alpha_r in (0, 1]) & listing-day strict failure
    let mut rights_bars = [
        clean(d("2000-01-07"), n("10.99")),
        clean(d("2000-01-10"), n("10.40")),
    ];
    let split_era_rights = RawCorporateActionEvent {
        source: "eastmoney_allot".into(),
        cash_dividend_per_unit: Decimal::ZERO,
        rights_ratio: n("0.2727"),
        rights_price: Some(n("7.5")),
        ..event(d("2000-01-10"))
    };
    let rights_ca = check_and_apply_corporate_actions(
        &stock(),
        &mut rights_bars,
        &[split_era_rights],
        None,
        None,
    )
    .unwrap();
    assert_eq!(rights_ca.len(), 1);
    assert_eq!(rights_ca[0].action_kind, ActionKind::RightsIssue);
    assert_eq!(rights_ca[0].share_multiplier, Decimal::ONE);
    assert_eq!(rights_ca[0].rights_ratio, n("0.2727"));
    assert_eq!(rights_ca[0].rights_price, n("7.50"));

    let first_day_ev = event(d("2000-01-07"));
    let err =
        check_and_apply_corporate_actions(&stock(), &mut rights_bars, &[first_day_ev], None, None)
            .unwrap_err();
    assert!(err.to_string().contains("missing previous close for event"));

    let audit = fs::read_to_string(log.path()).unwrap();
    assert!(
        audit.contains("etf_action_deferred_ex_date")
            && audit.contains("patch_drop")
            && audit.contains("patch_upsert")
    );
}

#[test]
fn intraday_suspension_requires_positive_turnover_to_trade() {
    let day = d("2024-06-03");
    let cal = TradingCalendar::new(vec![day]).unwrap();
    let mut row = raw(day);
    row.trade_status = Some(TradeStatus::Suspended);
    let temp = Temp::new();
    let mut audit = AuditLog::create(&temp.0, "intraday").unwrap();
    let bars = build_security_daily_bars(
        &stock(),
        &cal,
        day,
        std::slice::from_ref(&row),
        &[],
        None,
        None,
        None,
        Some(&mut audit),
    )
    .unwrap();
    assert_eq!(bars[0].trade_status, TradeStatus::Trading);
    assert!(
        fs::read_to_string(audit.path())
            .unwrap()
            .contains("intraday_suspension_traded")
    );
    row.amount = Some(Decimal::ZERO);
    let err = build_security_daily_bars(&stock(), &cal, day, &[row], &[], None, None, None, None)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("suspended bar has non-zero turnover")
    );
}

#[test]
fn delistings_without_an_arrangement() {
    for (start, end, close, trailing) in [
        ("2012-06-01", "2012-06-22", Decimal::TEN, false),
        ("2024-06-01", "2024-06-22", n("0.80"), false),
        ("2024-06-01", "2024-06-22", Decimal::TEN, true),
    ] {
        let start = d(start);
        let end = d(end);
        let dates: Vec<_> = std::iter::successors(Some(start), |day| day.next_day().ok())
            .take_while(|day| *day < end)
            .collect();
        let calendar = TradingCalendar::new(dates.clone()).unwrap();
        let sec = SecuritySeed {
            list_date: start,
            delist_date: Some(end),
            ..stock()
        };
        let rows = dates
            .into_iter()
            .take(if trailing { 5 } else { 21 })
            .map(|day| (day, RawMarketBar { close, ..raw(day) }))
            .collect();
        assert!(
            resolve_delisting_arrangement_dates(&sec, &calendar, end, &rows, None, None, None)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn continuous_merger_trading_and_par_value_delisting_preserve_risk_status() {
    let patches = MarketPatchSet::embedded().unwrap();
    for id in ["601299.SH", "600005.SH", "600317.SH"] {
        assert!(matches!(
            patches.regime(id.parse().unwrap()).unwrap().delisting,
            Some(DelistingPatch::NoArrangement { .. })
        ));
    }
    let transition = patches.regime("002260.SZ".parse().unwrap()).unwrap();
    assert!(matches!(
        transition.delisting,
        Some(DelistingPatch::StartDate { start_date, .. }) if start_date == d("2022-05-05")
    ));
    for (id, list, end, price, risk) in [
        (
            "601299.SH",
            "2015-04-01",
            "2015-05-20",
            "10",
            RiskStatus::Normal,
        ),
        (
            "600000.SH",
            "2024-06-01",
            "2024-06-16",
            "0.80",
            RiskStatus::St,
        ),
    ] {
        let list_date = d(list);
        let end = d(end);
        let sec = SecuritySeed {
            security_id: id.parse().unwrap(),
            list_date,
            delist_date: Some(end),
            ..stock()
        };
        let dates: Vec<_> = std::iter::successors(Some(list_date), |day| day.next_day().ok())
            .take_while(|day| *day < end)
            .collect();
        let price = n(price);
        let raw_rows: Vec<_> = dates
            .iter()
            .map(|&day| RawMarketBar {
                pre_close: Some(price),
                open: price,
                high: price,
                low: price,
                close: price,
                amount: Some(price * Decimal::from(100)),
                is_st: Some(risk == RiskStatus::St),
                ..raw(day)
            })
            .collect();
        let calendar = TradingCalendar::new(dates.clone()).unwrap();
        for patch in [None, patches.regime(sec.security_id)] {
            let rows = build_security_daily_bars(
                &sec,
                &calendar,
                end,
                &raw_rows,
                &[],
                None,
                patch,
                None,
                None,
            )
            .unwrap();
            assert_eq!(rows.len(), dates.len());
            assert!(rows.iter().all(|row| row.risk_status == risk));
        }
    }
}

#[test]
fn sub_yuan_2021_arrangement_preserves_all_thirty_sessions() {
    let first = d("2021-06-01");
    let end = d("2021-07-22");
    let dates: Vec<_> = std::iter::successors(Some(first), |day| day.next_day().ok())
        .take_while(|day| *day < end)
        .collect();
    let sec = SecuritySeed {
        list_date: first,
        delist_date: Some(end),
        ..stock()
    };
    let rows = dates[..5]
        .iter()
        .chain(&dates[16..46])
        .map(|&day| {
            (
                day,
                RawMarketBar {
                    close: n("0.27"),
                    ..raw(day)
                },
            )
        })
        .collect();
    let expected = dates[16..].iter().copied().collect();
    let calendar = TradingCalendar::new(dates).unwrap();
    assert_eq!(
        resolve_delisting_arrangement_dates(&sec, &calendar, end, &rows, None, None, None).unwrap(),
        expected
    );
}

#[test]
fn exchange_reference_price_reset_preserves_bars_and_factor() {
    let sec = SecuritySeed {
        security_id: "600401.SH".parse().unwrap(),
        ..stock()
    };
    let reset = d("2014-06-16");
    let later = d("2014-06-17");
    let original = [
        CleanMarketBar {
            pre_close: n("7.16"),
            ..clean(d("2014-06-12"), n("7.35"))
        },
        CleanMarketBar {
            trade_status: TradeStatus::Suspended,
            amount: Decimal::ZERO,
            volume: 0,
            ..clean(d("2014-06-13"), n("7.35"))
        },
        CleanMarketBar {
            pre_close: n("7.95"),
            ..clean(reset, n("8.10"))
        },
        clean(later, n("7.60")),
    ];
    let dividend = RawCorporateActionEvent {
        security_id: sec.security_id,
        cash_dividend_per_unit: n("0.50"),
        ..event(later)
    };
    let temp = Temp::new();
    let mut audit = AuditLog::create(&temp.0, "reference-reset").unwrap();
    let mut bars = original.clone();
    let actions =
        check_and_apply_corporate_actions(&sec, &mut bars, &[dividend], None, Some(&mut audit))
            .unwrap();
    assert_eq!(bars, original);
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].ex_date, later);
    assert_eq!(actions[0].cum_adj_factor, n("1.0657894737"));
    let daily = calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).unwrap();
    assert!(daily[2].has_price_limit);
    assert_eq!(daily[2].limit_up, n("8.75"));
    assert_eq!(daily[2].limit_down, n("7.16"));
    let log = fs::read_to_string(audit.path()).unwrap();
    let records: Vec<AuditRecord> = log
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let [
        AuditRecord {
            event:
                AuditEvent::SpecialRuleApplied {
                    entity,
                    key,
                    rule,
                    detail,
                },
            ..
        },
    ] = records.as_slice()
    else {
        panic!("unexpected audit: {records:?}");
    };
    assert_eq!(entity, "daily_bar");
    assert_eq!(key, "600401.SH 2014-06-16");
    assert_eq!(rule, ExchangeReferencePriceReset::RULE);
    assert!(detail.contains("previous close 7.35, pre_close 7.95"));
    assert!(detail.contains(
        "临2014-076 p. 1 https://static.cninfo.com.cn/finalpage/2014-06-14/64137120.PDF"
    ));
}

#[test]
fn exchange_reference_price_reset_rejects_candidates_and_other_gaps() {
    let sec = SecuritySeed {
        security_id: "600401.SH".parse().unwrap(),
        ..stock()
    };
    let day = d("2014-06-16");
    let prev = clean(d("2014-06-13"), n("7.35"));
    let bar = clean(day, n("7.95"));
    let patch = MarketPatchSet::from_toml_strs(
        "",
        r#"
[[upsert]]
security_id = "600401.SH"
ex_date = "2014-06-16"
action_kind = "Restructuring"
cash_dividend_per_unit = "0"
share_multiplier = "1"
reason = "fixture"
"#,
        "",
    )
    .unwrap();
    let candidate = RawCorporateActionEvent {
        security_id: sec.security_id,
        ..event(day)
    };
    let dropped = SecurityCorporateActionPatch {
        drops: BTreeMap::from([(day, "fixture".into())]),
        ..Default::default()
    };
    let actions = check_and_apply_corporate_actions(
        &sec,
        &mut [prev.clone(), bar.clone()],
        std::slice::from_ref(&candidate),
        Some(&dropped),
        None,
    )
    .unwrap();
    assert!(actions.is_empty());
    for (events, patch) in [
        (std::slice::from_ref(&candidate), None),
        (&[][..], patch.corporate_action(sec.security_id)),
    ] {
        let err = check_and_apply_corporate_actions(
            &sec,
            &mut [prev.clone(), bar.clone()],
            events,
            patch,
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("exchange reference price reset"));
    }
    let err = check_and_apply_corporate_actions(
        &sec,
        &mut [prev.clone(), clean(day, n("7.94"))],
        &[],
        None,
        None,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("exchange reference price reset requires Trading")
    );
    for (sec, bar) in [(&stock(), bar), (&sec, clean(d("2014-06-17"), n("7.95")))] {
        let err = check_and_apply_corporate_actions(sec, &mut [prev.clone(), bar], &[], None, None)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("official reference gap without event")
        );
    }
}

#[test]
fn suspended_ex_date_requires_matching_resumption() {
    let first = d("2024-06-03");
    let sec = SecuritySeed {
        list_date: first,
        ..stock()
    };
    let ex = d("2024-06-04");
    let resume = d("2024-06-06");
    let suspended = |day| CleanMarketBar {
        trade_status: TradeStatus::Suspended,
        amount: Decimal::ZERO,
        volume: 0,
        multi_source_confirmed: false,
        ..clean(day, 10.into())
    };
    let make_bars = |resume_price| {
        [
            clean(first, 10.into()),
            suspended(ex),
            suspended(d("2024-06-05")),
            clean(resume, resume_price),
        ]
    };
    let mut bars = make_bars(9.into());
    let actions =
        check_and_apply_corporate_actions(&sec, &mut bars, &[event(ex)], None, None).unwrap();
    assert_eq!(actions[0].ex_date, ex);
    assert!(actions[0].cum_adj_factor > Decimal::ONE);
    for b in &bars[1..3] {
        assert_eq!([b.pre_close, b.open, b.high, b.low, b.close], [9.into(); 5]);
    }
    bars[3].amount = 90.into();
    let tmp = Temp::new();
    let store = DataStore::new(&tmp.0);
    let dates = std::iter::once(CALENDAR_START_DATE)
        .chain(bars.iter().map(|b| b.trade_date))
        .collect();
    store
        .publish_trading_calendar(&TradingCalendar::new(dates).unwrap())
        .unwrap();
    let security = SecurityInfo::stock(sec.security_id, sec.board, "fixture", first, None).unwrap();
    store.publish_security_info(&[security]).unwrap();
    let daily = calculate_price_limits(&sec, &bars, &BTreeSet::new(), None).unwrap();
    store
        .publish_market_tables(&actions, &BTreeMap::from([(2024, daily)]), true)
        .unwrap();
    let mut report = store.verify_all_report().unwrap();
    report.issues.retain(|issue| issue.rule != "missing_table");
    assert!(report.issues.is_empty(), "{:?}", report.issues);
    let mut zero_gap = make_bars(10.into());
    let err = check_and_apply_corporate_actions(&sec, &mut zero_gap, &[event(ex)], None, None)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("no event explains official reference price")
    );
    assert_eq!(zero_gap, make_bars(10.into()));
}

#[test]
fn suspended_sub_tick_dividend_accepts_unchanged_resumption_price() {
    let first = d("2017-07-06");
    let ex = d("2017-07-07");
    let sec = SecuritySeed {
        list_date: first,
        ..stock()
    };
    let price = Decimal::from(10);
    let original = [
        clean(first, price),
        CleanMarketBar {
            trade_status: TradeStatus::Suspended,
            amount: Decimal::ZERO,
            volume: 0,
            ..clean(ex, price)
        },
        clean(d("2017-07-10"), price),
    ];
    let mut bars = original.clone();
    let dividend = RawCorporateActionEvent {
        cash_dividend_per_unit: n("0.002"),
        ..event(ex)
    };
    let actions =
        check_and_apply_corporate_actions(&sec, &mut bars, &[dividend], None, None).unwrap();
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].ex_date, ex);
    assert_eq!(actions[0].cash_dividend_per_unit, n("0.002"));
    assert_eq!(bars, original);

    let err =
        check_and_apply_corporate_actions(&sec, &mut bars, &[event(ex)], None, None).unwrap_err();
    assert!(
        err.to_string()
            .contains("no event explains official reference price")
    );
    assert_eq!(bars, original);
}

#[test]
fn fundf10_dividend_defers_to_first_trading_bar_with_matching_gap() {
    let sec = etf();
    let ex = d("2024-06-04");
    let next = d("2024-06-05");
    let div = RawCorporateActionEvent {
        security_id: sec.security_id,
        source: "fundf10".into(),
        cash_dividend_per_unit: n("0.005"),
        ..event(ex)
    };
    let mut bars = [
        clean(d("2024-06-03"), Decimal::ONE),
        clean(ex, Decimal::ONE),
        clean(next, n("0.995")),
    ];
    let actions = check_and_apply_corporate_actions(&sec, &mut bars, &[div], None, None).unwrap();
    assert_eq!(actions[0].ex_date, next);
}

#[test]
fn recode_first_session_uses_the_board_limit() {
    for (code, session, board, up, down) in [
        ("302132.SZ", "2025-02-17", Board::ChiNext, 12, 8),
        ("001872.SZ", "2018-12-26", Board::Main, 11, 9),
    ] {
        let list_date = d(session);
        let sec = SecuritySeed {
            security_id: code.parse().unwrap(),
            board,
            list_date,
            is_recode_continuation: true,
            ..stock()
        };
        let bar = CleanMarketBar {
            trade_date: list_date,
            pre_close: Decimal::TEN,
            open: Decimal::TEN,
            high: Decimal::TEN,
            low: Decimal::TEN,
            close: Decimal::TEN,
            volume: 100,
            amount: Decimal::from(1000),
            trade_status: TradeStatus::Trading,
            risk_status: RiskStatus::Normal,
            multi_source_confirmed: false,
        };
        let rows =
            calculate_price_limits(&sec, std::slice::from_ref(&bar), &Default::default(), None)
                .unwrap();
        assert!(rows[0].has_price_limit);
        assert_eq!(
            (rows[0].limit_up, rows[0].limit_down),
            (Decimal::from(up), Decimal::from(down))
        );
        let unlimited = calculate_price_limits(&sec, &[bar], &[list_date].into(), None).unwrap();
        assert!(!unlimited[0].has_price_limit);
    }
}
