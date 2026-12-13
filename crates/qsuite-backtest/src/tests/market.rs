use std::fs;

use qsuite_core::{
    ActionKind, Board, CALENDAR_START_DATE, IndexConstituent, IndexDailyBar, RiskStatus,
    SecurityIndustry, SecurityInfo, SettlementCycle, ShareCapital, TradeStatus,
};
use qsuite_strategy_sdk::{AdjustMode, Money, Price, SecurityFilter, Symbol, TradingPhase};
use rust_decimal::Decimal;

use super::{ETF, INDEX, STOCK, action, bar, change_manifest, d, day, fixture, id, stock};
use crate::{BacktestError, MarketView, date_int};

#[test]
fn minimal_store_requires_only_three_tables() {
    let date = day("2024-01-02");
    let sec = stock();
    let (_tmp, store) = fixture(
        &[date],
        vec![sec.clone()],
        vec![bar(&sec, date, "10", "10")],
        vec![],
    );
    change_manifest(&store, |manifest| manifest.tables.corporate_action = None);
    let mut market = MarketView::load(&store, date, date, 0).unwrap();
    let sym = Symbol::from_str(STOCK);
    let index = Symbol::from_str(INDEX);
    market
        .set_day_phase(date, TradingPhase::OnBarClose)
        .unwrap();
    assert_eq!(
        market.bar(sym).unwrap().close_opt(),
        Some(Price::from_yuan(10))
    );
    assert_eq!(market.history(sym, 5, AdjustMode::Forward).len(), 1);
    assert!(market.industry(sym).is_none());
    assert!(market.share_capital(sym).is_none());
    assert!(market.bar(sym).unwrap().unit_nav_opt().is_none());
    assert!(market.index_constituents(index).is_empty());
    assert!(market.index_history(index, 1).is_empty());
    assert!(market.index_bar(index).is_none());
    assert!(market.index_close_on(index, date).is_none());
    assert!(market.corporate_actions_on(date).is_empty());
    assert!(
        market
            .set_day_phase(date.next_day().unwrap(), TradingPhase::BeforeTrading)
            .is_err()
    );
    assert!(matches!(
        MarketView::load(
            &store,
            date.next_day().unwrap(),
            date.next_day().unwrap(),
            1
        ),
        Err(BacktestError::EmptyTradingRange)
    ));
    change_manifest(&store, |manifest| manifest.tables.daily_bar = None);
    assert!(matches!(
        MarketView::load(&store, date, date, 0),
        Err(BacktestError::Store(_))
    ));
}

#[test]
fn damaged_optional_table_is_reported() {
    let date = day("2024-01-02");
    let sec = stock();
    let (_tmp, store) = fixture(
        &[date],
        vec![sec.clone()],
        vec![bar(&sec, date, "10", "10")],
        vec![],
    );
    let path = store
        .read_manifest()
        .unwrap()
        .tables
        .corporate_action
        .unwrap()
        .path;
    fs::remove_file(store.root().join(path)).unwrap();
    assert!(matches!(
        MarketView::load(&store, date, date, 0),
        Err(BacktestError::Store(_))
    ));
}

#[test]
fn quote_and_history_visibility_and_slice_stability() {
    let prev = day("2023-12-29");
    let today = day("2024-01-02");
    let future = day("2024-01-03");
    let sec = stock();
    let mut quote = bar(&sec, today, "10", "10.2");
    quote.risk_status = RiskStatus::St;
    quote.has_price_limit = true;
    quote.limit_up = d("10.5");
    quote.limit_down = d("9.5");
    let (_tmp, store) = fixture(
        &[prev, today, future],
        vec![sec.clone()],
        vec![
            bar(&sec, prev, "10", "10"),
            quote.clone(),
            bar(&sec, future, "10.2", "11"),
        ],
        vec![],
    );
    let mut market = MarketView::load(&store, today, future, 1).unwrap();
    let sym = Symbol::from_str(STOCK);
    assert_eq!(market.current_date().0, today.days_since_epoch());
    assert_eq!(market.trading_phase(), TradingPhase::Init);
    let filter = SecurityFilter::stocks_only();
    for (phase, has_open, has_close, count) in [
        (TradingPhase::Init, false, false, 0),
        (TradingPhase::BeforeTrading, false, false, 1),
        (TradingPhase::OnBarOpen, true, false, 1),
        (TradingPhase::OnBarClose, true, true, 2),
        (TradingPhase::AfterTrading, true, true, 2),
        (TradingPhase::Finish, false, false, 0),
    ] {
        market.set_day_phase(today, phase).unwrap();
        let raw = market.history(sym, usize::MAX, AdjustMode::Raw);
        let forward = market.history(sym, usize::MAX, AdjustMode::Forward);
        assert_eq!(raw, forward);
        assert_eq!(raw.len(), count);
        assert!(market.history(sym, 0, AdjustMode::Raw).is_empty());
        if count == 0 {
            assert!(market.bar(sym).is_none());
            assert!(market.all_bars(&filter).is_empty());
            continue;
        }
        assert_eq!(raw[0].trade_date, date_int(prev));
        let tail = market.history(sym, 1, AdjustMode::Raw);
        assert!(std::ptr::eq(tail.first().unwrap(), raw.last().unwrap()));
        let tail = market.history(sym, 1, AdjustMode::Forward);
        assert!(std::ptr::eq(tail.first().unwrap(), forward.last().unwrap()));
        let bar = market.bar(sym).unwrap();
        assert_eq!(bar.pre_close_opt(), Some(Price::from_yuan(10)));
        assert_eq!(bar.open_opt(), has_open.then_some(Price::from_yuan(10)));
        assert_eq!(bar.close_opt(), has_close.then_some(Price(102_000)));
        assert_eq!(bar.high_opt(), has_close.then_some(Price(102_000)));
        assert_eq!(bar.low_opt(), has_close.then_some(Price(100_000)));
        assert_eq!(bar.amount_opt(), has_close.then_some(Money(10_200_000)));
        assert_eq!(bar.volume_opt(), has_close.then_some(100));
        assert_eq!(bar.risk_status, qsuite_strategy_sdk::RiskStatus::St);
        assert_eq!(bar.trade_status, qsuite_strategy_sdk::TradeStatus::Trading);
        assert!(bar.has_price_limit);
        assert_eq!(bar.limit_up_opt(), Some(Price(105_000)));
        assert_eq!(bar.limit_down_opt(), Some(Price(95_000)));
        assert_eq!(market.all_bars(&filter), &[bar]);
        let bars = market.all_bars(&filter);
        let strict = SecurityFilter {
            exclude_st: true,
            ..filter
        };
        assert!(market.all_bars(&strict).is_empty());
        assert!(std::ptr::eq(
            bars.as_ptr(),
            market.all_bars(&filter).as_ptr()
        ));
        assert_eq!(market.all_securities(&filter), &[sym]);
    }
    assert_eq!(market.raw_bar_on(sym, today), Some(&quote));
}

#[test]
fn forward_adjustment_uses_visible_ex_date_and_seed_factor() {
    let seed = day("2023-12-28");
    let prev = day("2023-12-29");
    let before_ex = day("2024-01-02");
    let ex = day("2024-01-03");
    let after_ex = day("2024-01-04");
    let sec = stock();
    let actions = [(seed, "1.5"), (ex, "48"), (after_ex, "96")].map(|(date, factor)| {
        qsuite_core::CorporateAction {
            share_multiplier: d("2"),
            cum_adj_factor: d(factor),
            ..action(&sec, date, ActionKind::Ordinary)
        }
    });
    let (_tmp, store) = fixture(
        &[seed, prev, before_ex, ex, after_ex],
        vec![sec.clone()],
        vec![
            bar(&sec, prev, "10.04", "10.04"),
            bar(&sec, before_ex, "10.04", "10.04"),
            bar(&sec, ex, "0.31", "0.32"),
            bar(&sec, after_ex, "0.16", "0.16"),
        ],
        actions.into(),
    );
    let mut market = MarketView::load(&store, before_ex, after_ex, 1).unwrap();
    let sym = Symbol::from_str(STOCK);
    let history = |market: &MarketView| market.history(sym, 20, AdjustMode::Forward).to_vec();
    market
        .set_day_phase(before_ex, TradingPhase::BeforeTrading)
        .unwrap();
    assert_eq!(history(&market)[0].close, Price(100_400));
    assert!(market.raw_bar_on(sym, seed).is_none());
    market
        .set_day_phase(ex, TradingPhase::BeforeTrading)
        .unwrap();
    let short = market.history(sym, 1, AdjustMode::Forward);
    let long = market.history(sym, 2, AdjustMode::Forward);
    assert_eq!(short, &long[1..]);
    assert!(std::ptr::eq(
        short.as_ptr(),
        market.history(sym, 1, AdjustMode::Forward).as_ptr()
    ));
    assert_eq!(history(&market).len(), 2);
    assert_eq!(history(&market)[0].close, Price(3_138));
    assert_eq!(history(&market)[0].amount, Money(10_040_000));
    assert_eq!(history(&market)[0].volume, 100);
    assert_eq!(
        market.history(sym, 20, AdjustMode::Raw)[0].close,
        Price(100_400)
    );
    assert_eq!(market.corporate_actions_on(ex)[0].cum_adj_factor, d("48"));
    market.set_day_phase(ex, TradingPhase::OnBarClose).unwrap();
    assert_eq!(history(&market).last().unwrap().close, Price(3_200));
    market
        .set_day_phase(after_ex, TradingPhase::OnBarOpen)
        .unwrap();
    assert_eq!(history(&market).last().unwrap().close, Price(1_600));
}

#[test]
fn exchange_calendar_boundaries_use_neighbors_outside_run() {
    let dates = [
        "2023-12-29",
        "2024-01-02",
        "2024-01-05",
        "2024-01-08",
        "2024-01-09",
    ]
    .map(day);
    let [fri_dec, tue, fri, mon, next_tue] = dates;
    let sec = stock();
    let bars = dates.map(|date| bar(&sec, date, "10", "10"));
    let (_tmp, store) = fixture(&dates, vec![sec], bars.into(), vec![]);
    let mut market = MarketView::load(&store, tue.prev_day().unwrap(), mon, 1).unwrap();
    assert_eq!(market.trading_days(), &[tue, fri, mon]);
    assert_eq!(market.data_latest_date(), next_tue);
    assert_eq!(market.trade_day_index(), 0);
    assert_eq!(market.prev_trade_date(0), Some(date_int(tue)));
    assert_eq!(market.prev_trade_date(1), Some(date_int(fri_dec)));
    assert_eq!(
        market.prev_trade_date(2),
        Some(date_int(CALENDAR_START_DATE))
    );
    assert_eq!(market.prev_trade_date(3), None);
    assert!(market.is_week_start());
    assert!(market.is_month_start());
    market
        .set_day_phase(fri, TradingPhase::AfterTrading)
        .unwrap();
    assert!(market.is_week_end());
    assert!(!market.is_month_end());
    market
        .set_day_phase(mon, TradingPhase::BeforeTrading)
        .unwrap();
    assert_eq!(market.trade_day_index(), 2);
    assert!(market.is_week_start());
    assert!(!market.is_week_end());
    assert!(!market.is_month_end());
    let december = MarketView::load(&store, fri_dec, fri_dec, 0).unwrap();
    assert!(december.is_month_end());
}

#[test]
fn point_in_time_membership_industry_and_share_capital() {
    let dates = ["2024-01-02", "2024-01-03", "2024-01-05", "2024-01-08"].map(day);
    let [first, change, new, last] = dates;
    let a = stock();
    let b = SecurityInfo::stock(id("600001.SH"), Board::Main, "new", new, None).unwrap();
    let index = SecurityInfo::index(id(INDEX), "index", first, None).unwrap();
    let mut suspended = bar(&a, last, "12", "12");
    suspended.trade_status = TradeStatus::Suspended;
    suspended.volume = 0;
    suspended.amount = Decimal::ZERO;
    let (_tmp, store) = fixture(
        &dates,
        vec![a.clone(), b.clone(), index.clone()],
        vec![
            bar(&a, first, "10", "10"),
            bar(&a, change, "10", "11"),
            bar(&a, new, "11", "12"),
            suspended,
            bar(&b, new, "20", "20"),
            bar(&b, last, "20", "21"),
        ],
        vec![],
    );
    let bars = dates.map(|trade_date| IndexDailyBar {
        index_id: index.security_id,
        trade_date,
        pre_close: d("4000"),
        open: d("4050"),
        high: d("4100"),
        low: d("4000"),
        close: d("4100"),
        volume: 100,
        amount: d("405000"),
    });
    store
        .publish_index_tables(
            &bars,
            &[
                IndexConstituent::new(index.security_id, a.security_id, first, Some(change))
                    .unwrap(),
                IndexConstituent::new(index.security_id, b.security_id, new, None).unwrap(),
            ],
        )
        .unwrap();
    store
        .publish_security_industry(&[
            SecurityIndustry {
                security_id: a.security_id,
                in_date: first,
                out_date: Some(change),
                sector: "银行".into(),
                industry: "股份制银行".into(),
                subindustry: "股份制银行".into(),
            },
            SecurityIndustry {
                security_id: a.security_id,
                in_date: new,
                out_date: None,
                sector: "电子".into(),
                industry: "半导体设备制造".into(),
                subindustry: "半导体设备制造".into(),
            },
        ])
        .unwrap();
    store
        .publish_share_capital(&[
            ShareCapital {
                security_id: a.security_id,
                change_date: first,
                total_shares: 1000,
                circulating_shares: 0,
            },
            ShareCapital {
                security_id: a.security_id,
                change_date: change,
                total_shares: 1500,
                circulating_shares: 1000,
            },
            ShareCapital {
                security_id: a.security_id,
                change_date: new.next_day().unwrap(),
                total_shares: 2000,
                circulating_shares: 1000,
            },
        ])
        .unwrap();
    let mut market = MarketView::load(&store, first, last, 0).unwrap();
    let (a, b, index) = (
        Symbol::from_str(STOCK),
        Symbol::from_str("600001.SH"),
        Symbol::from_str(INDEX),
    );

    market
        .set_day_phase(first, TradingPhase::OnBarClose)
        .unwrap();
    assert_eq!(market.index_constituents(index), &[a]);
    assert!(market.security_info(b).is_none());
    let sector = market.industry(a).unwrap();
    assert_eq!(sector.sector_str(), "银行");
    assert_eq!(sector.industry_str(), "股份制银行");
    let cap = market.share_capital(a).unwrap();
    assert_eq!(cap.total_shares, 1_000);
    assert_eq!(cap.total_market_cap, Money::from_yuan(10_000));
    assert!(cap.circulating_market_cap.is_none());

    market
        .set_day_phase(change, TradingPhase::BeforeTrading)
        .unwrap();
    assert!(market.index_constituents(index).is_empty());
    assert!(market.industry(a).is_none());
    let cap = market.share_capital(a).unwrap();
    assert_eq!(cap.total_shares, 1500);
    assert!(cap.total_market_cap.is_none());
    let bar = market.index_bar(index).unwrap();
    assert!(bar.open.is_none() && bar.close.is_none() && bar.amount.is_none());
    market
        .set_day_phase(change, TradingPhase::OnBarOpen)
        .unwrap();
    let bar = market.index_bar(index).unwrap();
    assert_eq!(bar.open, Price::from_yuan(4050));
    assert!(bar.high.is_none() && bar.low.is_none() && bar.close.is_none());
    assert_eq!(market.index_history(index, 5).len(), 1);

    market.set_day_phase(new, TradingPhase::OnBarClose).unwrap();
    let members = market.index_constituents(index);
    assert_eq!(members, &[b]);
    assert!(std::ptr::eq(
        members.as_ptr(),
        market.index_constituents(index).as_ptr()
    ));
    assert_eq!(market.industry(a).unwrap().industry_str(), "半导体设备");
    assert_eq!(
        market.share_capital(a).unwrap().circulating_market_cap,
        Money::from_yuan(12_000)
    );
    assert_eq!(market.index_close_on(index, new), Some(d("4100")));
    let history = market.index_history(index, 3);
    let tail = market.index_history(index, 1);
    assert_eq!(history.len(), 3);
    assert!(std::ptr::eq(history.last().unwrap(), tail.first().unwrap()));
    assert_eq!(market.index_bar(index), tail.first().copied());

    market
        .set_day_phase(last, TradingPhase::AfterTrading)
        .unwrap();
    let cap = market.share_capital(a).unwrap();
    assert_eq!(cap.total_shares, 2000);
    assert_eq!(cap.total_market_cap, Money::from_yuan(24_000));
    assert!(cap.circulating_market_cap.is_none());
    assert_eq!(market.last_known_close(a, last), Some(d("12")));
}

#[test]
fn cross_section_filters_asset_lifecycle_regime_and_listing_age() {
    let dates = ["2024-01-02", "2024-01-03", "2024-01-04"].map(day);
    let [first, today, end] = dates;
    let mut old = stock();
    old.delist_date = Some(end);
    let recent = SecurityInfo::stock(id("600001.SH"), Board::Main, "new", today, None).unwrap();
    let etf = SecurityInfo::etf(id(ETF), "etf", first, None, SettlementCycle::TPlus0).unwrap();
    let mut in_delisting = bar(&old, today, "10", "10");
    in_delisting.risk_status = RiskStatus::Delisting;
    let mut suspended = bar(&etf, today, "5", "5");
    suspended.trade_status = TradeStatus::Suspended;
    suspended.volume = 0;
    suspended.amount = Decimal::ZERO;
    let (_tmp, store) = fixture(
        &dates,
        vec![old, recent.clone(), etf],
        vec![
            in_delisting,
            suspended,
            bar(&recent, today, "10", "10"),
            bar(&recent, end, "10", "10"),
        ],
        vec![],
    );
    let mut market = MarketView::load(&store, today, end, 0).unwrap();
    let (old, recent, etf) = (
        Symbol::from_str(STOCK),
        Symbol::from_str("600001.SH"),
        Symbol::from_str(ETF),
    );
    market
        .set_day_phase(today, TradingPhase::BeforeTrading)
        .unwrap();
    let all = SecurityFilter {
        exclude_suspended: false,
        exclude_delisting: false,
        ..SecurityFilter::default()
    };
    assert_eq!(market.all_securities(&all), &[etf, old, recent]);
    assert_eq!(market.all_securities(&SecurityFilter::default()), &[recent]);
    assert_eq!(
        market.all_securities(&SecurityFilter {
            min_list_days: 1,
            ..all
        }),
        &[etf, old]
    );
    assert_eq!(
        market.all_securities(&SecurityFilter {
            exclude_suspended: false,
            ..SecurityFilter::etfs_only()
        }),
        &[etf]
    );
    let info = market.security_info(etf).unwrap();
    assert_eq!(
        info.settlement_cycle,
        qsuite_strategy_sdk::SettlementCycle::T0
    );
    assert_eq!(info.tick_size, Price(10));
    assert!(market.security_info(old).unwrap().delist_date.is_none());
    market
        .set_day_phase(end, TradingPhase::BeforeTrading)
        .unwrap();
    assert_eq!(market.all_securities(&all), &[recent]);
    assert_eq!(
        market.security_info(old).unwrap().delist_date,
        date_int(end)
    );
}

#[test]
fn stock_and_etf_benchmarks_use_prior_close_and_effective_ex_date_factor() {
    let prior = day("2023-12-29");
    let ex = day("2024-01-02");
    let suspended_day = day("2024-01-03");
    let resumed = day("2024-01-04");
    let etf = SecurityInfo::etf(id(ETF), "ETF", prior, None, SettlementCycle::TPlus0).unwrap();
    let stock = stock();
    let mut bars = Vec::new();
    let mut actions = Vec::new();
    for security in [&stock, &etf] {
        let mut suspended = bar(security, suspended_day, "7", "7");
        suspended.trade_status = TradeStatus::Suspended;
        suspended.volume = 0;
        suspended.amount = Decimal::ZERO;
        bars.extend([
            bar(security, prior, "10", "10"),
            bar(security, ex, "8", "8"),
            suspended,
            bar(security, resumed, "8", "8.8"),
        ]);
        actions.push(qsuite_core::CorporateAction {
            cash_dividend_per_unit: d("2"),
            cum_adj_factor: d("1.25"),
            ..action(security, ex, ActionKind::Ordinary)
        });
    }
    let (_tmp, store) = fixture(
        &[prior, ex, suspended_day, resumed],
        vec![stock, etf],
        bars,
        actions,
    );
    for code in [STOCK, ETF] {
        let market =
            MarketView::load_with_benchmark(&store, ex, resumed, 0, Some(id(code))).unwrap();
        let sym = Symbol::from_str(code);
        assert_eq!(market.benchmark_initial_close(sym), Some(d("10")));
        assert_eq!(market.benchmark_value_on(sym, ex), Some(d("10")));
        assert_eq!(market.benchmark_value_on(sym, suspended_day), Some(d("10")));
        assert_eq!(market.benchmark_value_on(sym, resumed), Some(d("11")));
    }
}

#[test]
fn etf_nav_is_visible_after_close_and_unadjusted_in_history() {
    let prev = day("2024-01-02");
    let today = day("2024-01-03");
    let future = day("2024-01-04");
    let sec = SecurityInfo::etf(id(ETF), "ETF", prev, None, SettlementCycle::TPlus1).unwrap();
    let split = qsuite_core::CorporateAction {
        share_multiplier: d("2"),
        cum_adj_factor: d("2"),
        ..action(&sec, today, ActionKind::Ordinary)
    };
    let (_tmp, store) = fixture(
        &[prev, today, future],
        vec![sec.clone()],
        vec![
            bar(&sec, prev, "10", "10"),
            bar(&sec, today, "5", "5"),
            bar(&sec, future, "5", "5"),
        ],
        vec![split],
    );
    let sym = Symbol::from_str(ETF);
    let mut market = MarketView::load(&store, today, future, 1).unwrap();
    market
        .set_day_phase(today, TradingPhase::OnBarClose)
        .unwrap();
    assert_eq!(market.bar(sym).unwrap().unit_nav_opt(), None);

    store
        .publish_etf_nav(
            &[(prev, "1.2345"), (today, "0.6789")].map(|(trade_date, nav)| qsuite_core::EtfNav {
                security_id: sec.security_id,
                trade_date,
                unit_nav: d(nav),
                acc_nav: d("3.1234"),
            }),
        )
        .unwrap();
    let mut market = MarketView::load(&store, today, future, 1).unwrap();
    for (phase, visible) in [
        (TradingPhase::BeforeTrading, false),
        (TradingPhase::OnBarOpen, false),
        (TradingPhase::OnBarClose, true),
        (TradingPhase::AfterTrading, true),
    ] {
        market.set_day_phase(today, phase).unwrap();
        let expected = visible.then_some(Price(6789));
        assert_eq!(market.bar(sym).unwrap().unit_nav_opt(), expected);
        assert_eq!(
            market.all_bars(&SecurityFilter::all_tradable())[0].unit_nav_opt(),
            expected
        );
        for mode in [AdjustMode::Raw, AdjustMode::Forward] {
            let history = market.history(sym, 3, mode);
            assert_eq!(history[0].trade_date, date_int(prev));
            assert_eq!(history[0].unit_nav_opt(), Some(Price(12_345)));
            assert_eq!(history.len(), 1 + usize::from(visible));
            if visible {
                assert_eq!(history[1].unit_nav_opt(), Some(Price(6789)));
            }
        }
        assert_eq!(
            market.history(sym, 3, AdjustMode::Forward)[0].close,
            Price(50_000)
        );
    }
    market
        .set_day_phase(future, TradingPhase::OnBarClose)
        .unwrap();
    assert_eq!(market.bar(sym).unwrap().unit_nav_opt(), None);
}

#[test]
fn monthly_index_changes_reach_the_strategy_only_on_the_next_trading_day() {
    let dates = ["2024-01-31", "2024-02-01", "2024-02-29", "2024-03-01"].map(day);
    let index = id("000688.SH");
    let mut securities: Vec<_> = (0..51)
        .map(|n| {
            let code = format!("688{n:03}.SH");
            SecurityInfo::stock(id(&code), Board::Star, code, dates[0], None).unwrap()
        })
        .collect();
    let weights: Vec<_> = [(dates[0], 0), (dates[1], 1), (dates[2], 1)]
        .into_iter()
        .flat_map(|(trade_date, offset)| {
            securities[offset..offset + 50]
                .iter()
                .map(move |s| qsuite_core::IndexWeight {
                    index_id: index,
                    trade_date,
                    security_id: s.security_id,
                    weight: d("0.02"),
                })
        })
        .collect();
    let bars = securities
        .iter()
        .flat_map(|s| dates.map(|date| bar(s, date, "10", "10")))
        .collect();
    securities.push(SecurityInfo::index(index, "科创50", dates[0], None).unwrap());
    let (_tmp, store) = fixture(&dates, securities, bars, vec![]);
    let index_bars = dates.map(|date| {
        IndexDailyBar::new(
            index,
            date,
            d("100"),
            d("100"),
            d("100"),
            d("100"),
            d("100"),
            0,
            Decimal::ZERO,
        )
        .unwrap()
    });
    store.publish_index_daily_bar(&index_bars).unwrap();
    store.publish_index_weight(&weights).unwrap();
    let mut market = MarketView::load(&store, dates[0], dates[3], 0).unwrap();
    for (i, date) in dates.into_iter().enumerate() {
        market
            .set_day_phase(date, TradingPhase::BeforeTrading)
            .unwrap();
        let members = market.index_constituents(Symbol::from_str("000688.SH"));
        assert_eq!(members.len(), if i == 0 { 0 } else { 50 });
        assert_eq!(
            members.contains(&Symbol::from_str("688000.SH")),
            i == 1 || i == 2
        );
        assert_eq!(members.contains(&Symbol::from_str("688050.SH")), i == 3);
    }
}
