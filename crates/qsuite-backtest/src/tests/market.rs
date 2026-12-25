use std::fs;

use qsuite_core::{
    ActionKind, Board, CALENDAR_START_DATE, IndexConstituent, IndexDailyBar, OwnershipType,
    RiskStatus, SecurityIndustry, SecurityInfo, SecurityOwnership, SettlementCycle, ShareCapital,
    TradeStatus,
};
use qsuite_strategy_sdk::{
    AdjustMode, Money, OwnershipType as SdkOwnershipType, Price, Qty, SecurityFilter, Symbol,
    TradingPhase,
};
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
        Some(Price::cny_yuan(10))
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
        assert_eq!(bar.pre_close_opt(), Some(Price::cny_yuan(10)));
        assert_eq!(bar.open_opt(), has_open.then_some(Price::cny_yuan(10)));
        assert_eq!(
            bar.close_opt(),
            has_close.then_some(Price::cny_raw(102_000))
        );
        assert_eq!(bar.high_opt(), has_close.then_some(Price::cny_raw(102_000)));
        assert_eq!(bar.low_opt(), has_close.then_some(Price::cny_raw(100_000)));
        assert_eq!(
            bar.amount_opt(),
            has_close.then_some(Money::cny_raw(10_200_000))
        );
        assert_eq!(bar.volume_opt(), has_close.then_some(Qty::shares(100)));
        assert_eq!(bar.risk_status, qsuite_strategy_sdk::RiskStatus::St);
        assert_eq!(bar.trade_status, qsuite_strategy_sdk::TradeStatus::Trading);
        assert!(bar.has_price_limit);
        assert_eq!(bar.limit_up_opt(), Some(Price::cny_raw(105_000)));
        assert_eq!(bar.limit_down_opt(), Some(Price::cny_raw(95_000)));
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
    assert_eq!(market.raw_bar_on(sym, today), Some(quote));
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
    assert_eq!(history(&market)[0].close, Price::cny_raw(100_400));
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
    assert_eq!(history(&market)[0].close, Price::cny_raw(3_138));
    assert_eq!(history(&market)[0].amount, Money::cny_raw(10_040_000));
    assert_eq!(history(&market)[0].volume, Qty::shares(100));
    assert_eq!(
        market.history(sym, 20, AdjustMode::Raw)[0].close,
        Price::cny_raw(100_400)
    );
    assert_eq!(market.corporate_actions_on(ex)[0].cum_adj_factor, d("48"));
    market.set_day_phase(ex, TradingPhase::OnBarClose).unwrap();
    assert_eq!(
        history(&market).last().unwrap().close,
        Price::cny_raw(3_200)
    );
    market
        .set_day_phase(after_ex, TradingPhase::OnBarOpen)
        .unwrap();
    assert_eq!(
        history(&market).last().unwrap().close,
        Price::cny_raw(1_600)
    );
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
    assert_eq!(cap.total_shares, Qty::shares(1_000));
    assert_eq!(cap.total_market_cap, Money::cny_yuan(10_000));
    assert!(cap.circulating_market_cap.is_none());

    market
        .set_day_phase(change, TradingPhase::BeforeTrading)
        .unwrap();
    assert!(market.index_constituents(index).is_empty());
    assert!(market.industry(a).is_none());
    let cap = market.share_capital(a).unwrap();
    assert_eq!(cap.total_shares, Qty::shares(1500));
    assert!(cap.total_market_cap.is_none());
    let bar = market.index_bar(index).unwrap();
    assert!(bar.open.is_none() && bar.close.is_none() && bar.amount.is_none());
    market
        .set_day_phase(change, TradingPhase::OnBarOpen)
        .unwrap();
    let bar = market.index_bar(index).unwrap();
    assert_eq!(bar.open, Price::cny_yuan(4050));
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
        Money::cny_yuan(12_000)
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
    assert_eq!(cap.total_shares, Qty::shares(2000));
    assert_eq!(cap.total_market_cap, Money::cny_yuan(24_000));
    assert!(cap.circulating_market_cap.is_none());
    assert_eq!(market.last_known_close(a, last), Some(d("12")));
}

#[test]
fn point_in_time_ownership_lookup_and_security_filter_mask() {
    let dates = ["2024-01-02", "2024-01-03", "2024-01-05"].map(day);
    let [d0, d1, d2] = dates;
    let a = stock();
    let b = SecurityInfo::stock(id("600001.SH"), Board::Main, "priv", d0, None).unwrap();
    let c = SecurityInfo::stock(id("600002.SH"), Board::Main, "miss", d1, None).unwrap();
    let etf = SecurityInfo::etf(id(ETF), "etf", d0, None, SettlementCycle::TPlus0).unwrap();
    let (_tmp, store) = fixture(
        &dates,
        vec![a.clone(), b.clone(), c.clone(), etf.clone()],
        vec![
            bar(&a, d0, "10", "10"),
            bar(&a, d1, "10", "10"),
            bar(&a, d2, "10", "10"),
            bar(&b, d0, "10", "10"),
            bar(&b, d1, "10", "10"),
            bar(&b, d2, "10", "10"),
            bar(&c, d1, "10", "10"),
            bar(&c, d2, "10", "10"),
            bar(&etf, d0, "5", "5"),
            bar(&etf, d1, "5", "5"),
            bar(&etf, d2, "5", "5"),
        ],
        vec![],
    );
    let (sa, sb, sc, se) = (
        Symbol::from_str(STOCK),
        Symbol::from_str("600001.SH"),
        Symbol::from_str("600002.SH"),
        Symbol::from_str(ETF),
    );
    // Absent security_ownership table returns None for all and excludes under non-zero mask.
    let mut absent = MarketView::load(&store, d0, d2, 0).unwrap();
    absent.set_day_phase(d0, TradingPhase::OnBarClose).unwrap();
    assert_eq!(absent.ownership(sa), None);
    assert!(
        absent
            .all_securities(
                &SecurityFilter::stocks_only().with_ownership_mask(SdkOwnershipType::MASK_SOE)
            )
            .is_empty()
    );
    assert_eq!(
        absent.all_securities(&SecurityFilter::stocks_only()),
        &[sa, sb]
    );

    store
        .publish_security_ownership(&[
            SecurityOwnership {
                security_id: a.security_id,
                in_date: d0,
                out_date: Some(d2),
                ownership_type: OwnershipType::LocalSoe,
                controller_name: "市国资委".into(),
            },
            SecurityOwnership {
                security_id: a.security_id,
                in_date: d2,
                out_date: None,
                ownership_type: OwnershipType::NoController,
                controller_name: String::new(),
            },
            SecurityOwnership {
                security_id: b.security_id,
                in_date: d1,
                out_date: None,
                ownership_type: OwnershipType::Private,
                controller_name: "张三".into(),
            },
        ])
        .unwrap();

    let mut market = MarketView::load(&store, d0, d2, 0).unwrap();
    // d0: a is LocalSoe, b has no record yet (in_date=d1), c is pre-list.
    market.set_day_phase(d0, TradingPhase::OnBarClose).unwrap();
    assert_eq!(market.ownership(sa), Some(SdkOwnershipType::LocalSoe));
    assert_eq!(market.ownership(sb), None);
    assert_eq!(market.ownership(sc), None);
    assert_eq!(market.ownership(se), None);
    let soe_filter = SecurityFilter::all_tradable().with_ownership_mask(SdkOwnershipType::MASK_SOE);
    let priv_filter =
        SecurityFilter::all_tradable().with_ownership_mask(SdkOwnershipType::MASK_PRIVATE);
    assert_eq!(market.all_securities(&soe_filter), &[sa]);
    assert_eq!(market.all_bars(&soe_filter).len(), 1);
    assert_eq!(market.all_securities(&priv_filter), &[]);
    assert_eq!(
        market.all_securities(&SecurityFilter::all_tradable()),
        &[se, sa, sb]
    );

    // d1: a is LocalSoe, b becomes Private, c is listed but missing ownership.
    market.set_day_phase(d1, TradingPhase::OnBarClose).unwrap();
    assert_eq!(market.ownership(sb), Some(SdkOwnershipType::Private));
    assert_eq!(market.ownership(sc), None);
    assert_eq!(market.all_securities(&soe_filter), &[sa]);
    assert_eq!(market.all_securities(&priv_filter), &[sb]);
    assert_eq!(
        market.all_securities(
            &SecurityFilter::stocks_only().with_ownership_mask(SdkOwnershipType::MASK_ALL)
        ),
        &[sa, sb]
    );

    // d2: a transitions to NoController (half-open [d0, d2)).
    market.set_day_phase(d2, TradingPhase::OnBarClose).unwrap();
    assert_eq!(market.ownership(sa), Some(SdkOwnershipType::NoController));
    assert_eq!(market.all_securities(&soe_filter), &[]);
    assert_eq!(
        market.all_securities(
            &SecurityFilter::stocks_only()
                .with_ownership_mask(SdkOwnershipType::MASK_NO_CONTROLLER)
        ),
        &[sa]
    );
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
    assert_eq!(info.tick_size, Price::cny_raw(10));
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
        let expected = visible.then_some(Price::cny_raw(6789));
        assert_eq!(market.bar(sym).unwrap().unit_nav_opt(), expected);
        assert_eq!(
            market.all_bars(&SecurityFilter::all_tradable())[0].unit_nav_opt(),
            expected
        );
        for mode in [AdjustMode::Raw, AdjustMode::Forward] {
            let history = market.history(sym, 3, mode);
            assert_eq!(history[0].trade_date, date_int(prev));
            assert_eq!(history[0].unit_nav_opt(), Some(Price::cny_raw(12_345)));
            assert_eq!(history.len(), 1 + usize::from(visible));
            if visible {
                assert_eq!(history[1].unit_nav_opt(), Some(Price::cny_raw(6789)));
            }
        }
        assert_eq!(
            market.history(sym, 3, AdjustMode::Forward)[0].close,
            Price::cny_raw(50_000)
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

#[test]
fn compact_market_base_matches_reference_and_enforces_phase_and_window_bounds() {
    use crate::{BacktestConfig, BacktestEngine, MarketSnapshotBase};
    use qsuite_strategy_sdk::{
        OrderKind, OrderRequest, Side, Strategy, StrategyMeta, StrategyResult,
    };
    use std::collections::BTreeMap;

    let mut dates = Vec::new();
    let mut cursor = day("2023-01-03");
    while dates.len() < 120 {
        let wd = cursor.as_naive_date().format("%u").to_string();
        if wd != "6" && wd != "7" {
            dates.push(cursor);
        }
        cursor = cursor.next_day().unwrap();
    }
    let idx = id(INDEX);
    let etf = id(ETF);
    let stock_a =
        SecurityInfo::stock(id("600000.SH"), Board::Main, "PFYH", dates[0], None).unwrap();
    let mut secs = vec![
        stock_a.clone(),
        SecurityInfo::stock(
            id("600001.SH"),
            Board::Main,
            "HDGT",
            dates[0],
            Some(dates[95]),
        )
        .unwrap(),
        SecurityInfo::etf(etf, "300ETF", dates[0], None, SettlementCycle::TPlus1).unwrap(),
        SecurityInfo::index(idx, "HS300", dates[0], None).unwrap(),
    ];
    secs.sort_by_key(|s| s.security_id);
    let mut bars = Vec::new();
    for (i, &date) in dates.iter().enumerate() {
        for sec in &secs {
            if sec.security_type == qsuite_core::SecurityType::Index
                || sec.delist_date.is_some_and(|end| date >= end)
            {
                continue;
            }
            let px = Decimal::new(1000 + i as i64 * 5, 2);
            let mut b = bar(sec, date, &px.to_string(), &(px + d("0.10")).to_string());
            if i == 25 && sec.security_id == id("600000.SH") {
                b.risk_status = RiskStatus::St;
                b.has_price_limit = true;
                b.limit_up = px + d("0.50");
                b.limit_down = px - d("0.50");
            }
            if i == 30 && sec.security_id == id("600000.SH") {
                b = bar(sec, date, &px.to_string(), &px.to_string());
                b.trade_status = TradeStatus::Suspended;
                b.volume = 0;
                b.amount = Decimal::ZERO;
            }
            bars.push(b);
        }
    }
    let actions = vec![
        qsuite_core::CorporateAction {
            cash_dividend_per_unit: d("0.20"),
            share_multiplier: d("1.1"),
            cum_adj_factor: d("1.15"),
            ..action(&stock_a, dates[40], ActionKind::Ordinary)
        },
        qsuite_core::CorporateAction {
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: Decimal::ONE,
            rights_ratio: d("0.2"),
            rights_price: d("5.00"),
            cum_adj_factor: d("1.25"),
            ..action(&stock_a, dates[70], ActionKind::RightsIssue)
        },
    ];
    let (_tmp, store) = fixture(&dates, secs, bars, actions);
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(i, &date)| {
            let p = Decimal::new(350000 + i as i64 * 100, 2);
            IndexDailyBar::new(idx, date, p, p, p, p, p, 1000, p * d("100")).unwrap()
        })
        .collect();
    store.publish_index_daily_bar(&index_bars).unwrap();
    store
        .publish_index_constituent(&[IndexConstituent {
            index_id: idx,
            security_id: id("600000.SH"),
            in_date: dates[0],
            out_date: None,
        }])
        .unwrap();

    // Load wide superset base covering the entire 120-day range.
    // Non-index securities: 600000.SH (120) + 600001.SH (95) + 510300.SH ETF (120) = 335;
    // plus HS300 index (120) = 455 bar cells total.
    let wide = MarketSnapshotBase::load_range(&store, dates[0], dates[119]).unwrap();
    let total_cells = 120 * 3 + 95;
    // ABI v3 self-describing Price/Money/Qty (16 B each) + time_ms add ~70 B/cell over ABI v2.
    assert!(
        wide.heap_bytes() / total_cells <= 185,
        "compact base bytes/cell too large: {} / {}",
        wide.heap_bytes(),
        total_cells
    );

    let sub_start = dates[50];
    let sub_end = dates[105];
    let lookback = 5;
    for bench in [None, Some(idx), Some(etf)] {
        let mut exact =
            MarketView::load_with_benchmark(&store, sub_start, sub_end, lookback, bench).unwrap();
        let mut from_wide =
            MarketView::from_base(wide.clone(), &store, sub_start, sub_end, lookback, bench)
                .unwrap();
        assert_eq!(exact.trading_days(), from_wide.trading_days());
        let filter = SecurityFilter::all_tradable();
        let s1 = Symbol::from_str("600000.SH");
        let s2 = Symbol::from_str("600001.SH");
        let idx_sym = Symbol::from_str(INDEX);
        if let Some(b) = bench.map(crate::symbol_from_security_id) {
            assert_eq!(
                exact.benchmark_initial_close(b),
                from_wide.benchmark_initial_close(b)
            );
        }
        for &date in exact.trading_days().to_vec().iter() {
            for phase in [
                TradingPhase::BeforeTrading,
                TradingPhase::OnBarOpen,
                TradingPhase::OnBarClose,
                TradingPhase::AfterTrading,
            ] {
                exact.set_day_phase(date, phase).unwrap();
                from_wide.set_day_phase(date, phase).unwrap();
                assert_eq!(
                    exact.all_securities(&filter),
                    from_wide.all_securities(&filter)
                );
                assert_eq!(exact.all_bars(&filter), from_wide.all_bars(&filter));
                assert_eq!(exact.index_bar(idx_sym), from_wide.index_bar(idx_sym));
                assert_eq!(
                    exact.index_history(idx_sym, 500),
                    from_wide.index_history(idx_sym, 500)
                );
                assert_eq!(
                    exact.index_constituents(idx_sym),
                    from_wide.index_constituents(idx_sym)
                );
                for sym in [s1, s2] {
                    assert_eq!(exact.bar(sym), from_wide.bar(sym));
                    // Request more than lookback_days to prove window_first hard clipping.
                    assert_eq!(
                        exact.history(sym, 500, AdjustMode::Raw),
                        from_wide.history(sym, 500, AdjustMode::Raw)
                    );
                    assert_eq!(
                        exact.history(sym, 500, AdjustMode::Forward),
                        from_wide.history(sym, 500, AdjustMode::Forward)
                    );
                    assert_eq!(exact.raw_bar_on(sym, date), from_wide.raw_bar_on(sym, date));
                    assert_eq!(
                        exact.last_known_close(sym, date),
                        from_wide.last_known_close(sym, date)
                    );
                }
                assert_eq!(
                    exact.raw_bar_on(s1, dates[10]),
                    from_wide.raw_bar_on(s1, dates[10])
                );
                assert_eq!(
                    exact.corporate_actions_on(dates[40]),
                    from_wide.corporate_actions_on(dates[40])
                );
                assert_eq!(
                    exact.corporate_actions_on(dates[70]),
                    from_wide.corporate_actions_on(dates[70])
                );
            }
        }
    }

    // 4 concurrent backtests sharing one Arc<MarketSnapshotBase> must match serial runs exactly.
    struct HoldStrategy {
        target: Symbol,
        qty: i64,
        bought: bool,
    }
    impl Strategy for HoldStrategy {
        type Params = qsuite_strategy_sdk::NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "hold".into(),
                version: "1".into(),
                description: "test".into(),
            }
        }
        fn on_bar_open(
            &mut self,
            ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
        ) -> StrategyResult<()> {
            use qsuite_strategy_sdk::TradingContext;
            if !self.bought {
                let _ = ctx.submit_order(&OrderRequest {
                    symbol: self.target,
                    side: Side::Buy,
                    qty: Qty::shares(self.qty),
                    order_kind: OrderKind::Market,
                    limit_price: Price::NONE,
                    tag: [0; 32],
                    tag_len: 0,
                    reduce_only: false,
                    post_only: false,
                    subportfolio_index: 0,
                    position_side: qsuite_strategy_sdk::PositionSide::Long,
                    position_effect: qsuite_strategy_sdk::PositionEffect::Auto,
                });
                self.bought = true;
            }
            Ok(())
        }
    }
    let qtys = [100i64, 200, 300, 400];
    let run_cfg = |_qty: i64| {
        let mut cfg = BacktestConfig::new(dates[10], dates[105]);
        cfg.lookback_days = 5;
        cfg.benchmark = Some(idx);
        cfg
    };
    let serial: Vec<_> = qtys
        .iter()
        .map(|&qty| {
            let cfg = run_cfg(qty);
            let mut s = HoldStrategy {
                target: Symbol::from_str("600000.SH"),
                qty,
                bought: false,
            };
            BacktestEngine::run_with_options::<_, std::io::Sink>(
                &store,
                cfg,
                &mut s,
                &BTreeMap::new(),
                None,
                None,
            )
            .unwrap()
        })
        .collect();
    let concurrent: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = qtys
            .iter()
            .map(|&qty| {
                let wide = wide.clone();
                let store = &store;
                scope.spawn(move || {
                    let cfg = run_cfg(qty);
                    let market = MarketView::from_base(
                        wide,
                        store,
                        cfg.start_date,
                        cfg.end_date,
                        cfg.lookback_days,
                        cfg.benchmark,
                    )
                    .unwrap();
                    let mut s = HoldStrategy {
                        target: Symbol::from_str("600000.SH"),
                        qty,
                        bought: false,
                    };
                    BacktestEngine::run_with_market_view::<_, std::io::Sink>(
                        market,
                        cfg,
                        &mut s,
                        &BTreeMap::new(),
                        None,
                        None,
                    )
                    .unwrap()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for (a, b) in serial.iter().zip(&concurrent) {
        assert_eq!(a.equity_curve, b.equity_curve);
        assert_eq!(a.fills, b.fills);
        assert_eq!(a.settlement_events, b.settlement_events);
        assert_eq!(a.metrics, b.metrics);
    }
}

#[test]
fn resolve_window_counts_exact_trading_days_on_sparse_calendar() {
    let first = day("2024-01-02").days_since_epoch();
    let dates: Vec<_> = (0..150)
        .map(|i| {
            qsuite_core::TradeDate::from_days_since_epoch(first + i + (i + 1) / 5 * 2).unwrap()
        })
        .collect();
    let sec = stock();
    let bars = vec![
        bar(&sec, dates[0], "10", "10"),
        bar(&sec, dates[149], "10", "10"),
    ];
    let (_tmp, store) = fixture(&dates, vec![sec], bars, vec![]);
    let window =
        crate::MarketSnapshotBase::resolve_window(&store, dates[40], dates[149], 250).unwrap();
    // fixture prepends CALENDAR_START_DATE (1990-12-19) -> 1 anchor + 150 dates in 2024 = 151.
    assert_eq!(window.first_date, CALENDAR_START_DATE);
    assert_eq!(window.last_date, dates[149]);
    assert_eq!(window.loaded_trading_days, 151);
    assert_eq!(window.eval_trading_days, 110);
}

#[test]
fn pre_open_share_capital_exposes_prev_market_caps_and_masks_close_caps() {
    let prev = day("2024-01-02");
    let today = day("2024-01-03");
    let sec = stock();
    let (_tmp, store) = fixture(
        &[prev, today],
        vec![sec.clone()],
        vec![bar(&sec, prev, "10", "10"), bar(&sec, today, "10", "15")],
        vec![],
    );
    store
        .publish_share_capital(&[ShareCapital {
            security_id: sec.security_id,
            change_date: prev,
            total_shares: 1_000,
            circulating_shares: 600,
        }])
        .unwrap();
    let sym = Symbol::from_str(STOCK);
    let mut market = MarketView::load(&store, today, today, 1).unwrap();

    for phase in [TradingPhase::BeforeTrading, TradingPhase::OnBarOpen] {
        market.set_day_phase(today, phase).unwrap();
        let cap = market.share_capital(sym).unwrap();
        // Zero-lookahead: pre_close (10) * shares (1000 / 600)
        assert_eq!(cap.prev_total_market_cap, Money::cny_yuan(10_000));
        assert_eq!(cap.prev_circulating_market_cap, Money::cny_yuan(6_000));
        // Today's close market caps remain masked before close.
        assert!(cap.total_market_cap.is_none());
        assert!(cap.circulating_market_cap.is_none());
    }

    market
        .set_day_phase(today, TradingPhase::OnBarClose)
        .unwrap();
    let cap = market.share_capital(sym).unwrap();
    assert_eq!(cap.prev_total_market_cap, Money::cny_yuan(10_000));
    assert_eq!(cap.prev_circulating_market_cap, Money::cny_yuan(6_000));
    assert_eq!(cap.total_market_cap, Money::cny_yuan(15_000));
    assert_eq!(cap.circulating_market_cap, Money::cny_yuan(9_000));
}
