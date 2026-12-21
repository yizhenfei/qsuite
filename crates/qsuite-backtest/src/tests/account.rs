use qsuite_core::{ActionKind, Board, CorporateAction, SecurityInfo, SettlementCycle, TradeStatus};
use qsuite_strategy_sdk::{Money, Price, Symbol};
use rust_decimal::Decimal;

use super::{ETF, STOCK, action, bar, d, day, fixture, id, stock};
use crate::{
    Account, CorporateActionEvent, DividendTaxMode, FillFees, MarketView, SettlementEvent,
};

fn buy(
    account: &mut Account,
    security: &SecurityInfo,
    date: qsuite_core::TradeDate,
    qty: i64,
    price: &str,
) {
    account
        .apply_buy_fill(
            security,
            date,
            qty,
            d(price),
            FillFees::default(),
            Decimal::ZERO,
        )
        .unwrap();
}

fn assert_pnl_identity(account: &Account) {
    let view = account.account_view();
    assert_eq!(
        view.total_equity.raw() - view.initial_cash.raw(),
        view.realized_pnl.raw() + view.unrealized_pnl.raw(),
    );
}

fn apply_action(
    sec: &SecurityInfo,
    action: CorporateAction,
    qty: i64,
    cash: &str,
    pre_close: &str,
) -> (Account, CorporateActionEvent) {
    let first = day("2024-01-02");
    let ex = action.ex_date;
    let (_tmp, store) = fixture(
        &[first, ex],
        vec![sec.clone()],
        vec![
            bar(sec, first, "10", "10"),
            bar(sec, ex, pre_close, pre_close),
        ],
        vec![action],
    );
    let market = MarketView::load(&store, first, ex, 0).unwrap();
    let mut account = Account::new(d(cash)).unwrap();
    buy(&mut account, sec, first, qty, "10");
    let events = account
        .settle_before_trading(&market, ex, Decimal::ONE, DividendTaxMode::None)
        .unwrap();
    let [SettlementEvent::CorporateAction(event)] = events.as_slice() else {
        panic!("expected one corporate action: {events:?}");
    };
    account.mark_to_market(&market, ex);
    assert_pnl_identity(&account);
    assert!(
        account
            .settle_before_trading(&market, ex, Decimal::ONE, DividendTaxMode::None)
            .unwrap()
            .is_empty()
    );
    (account, event.clone())
}

#[test]
fn ex_date_bonus_shares_are_sellable_but_new_buys_are_locked() {
    let ex = day("2024-01-03");
    for (code, original, adjusted) in [("603183.SH", 5900, 8260), ("000001.SZ", 1100, 1540)] {
        let sec =
            SecurityInfo::stock(id(code), Board::Main, "stock", day("2020-01-02"), None).unwrap();
        let sym = Symbol::from_str(code);
        let bonus = CorporateAction {
            share_multiplier: d("1.4"),
            ..action(&sec, ex, ActionKind::Ordinary)
        };
        let (mut account, _) = apply_action(&sec, bonus, original, "100000", "7.14");
        let view = account.position_views()[0];
        assert_eq!(view.total_qty.raw(), adjusted);
        assert_eq!(view.sellable_qty.raw(), adjusted);
        account
            .apply_sell_fill(sym, adjusted, d("7.14"), FillFees::default(), false)
            .unwrap();
        assert!(account.position_views().is_empty());
        buy(&mut account, &sec, ex, 100, "7.14");
        assert_eq!(account.position_views()[0].sellable_qty.raw(), 0);
    }
}

#[test]
fn fills_reservations_fees_and_partial_sell_cost() {
    let mut account = Account::new(d("1000")).unwrap();
    let first = day("2024-01-02");
    let next = day("2024-01-03");
    let sec = stock();
    let sym = Symbol::from_str(STOCK);
    let (_tmp, store) = fixture(
        &[first, next],
        vec![sec.clone()],
        vec![bar(&sec, first, "10", "10"), bar(&sec, next, "10", "12")],
        vec![],
    );
    let market = MarketView::load(&store, first, next, 0).unwrap();
    account.freeze_cash(d("100")).unwrap();
    let fees = FillFees {
        commission: d("1.23445"),
        transfer_fee: d("0.01"),
        slippage_cost: d("0.3"),
        ..FillFees::default()
    };
    let before = account.clone();
    assert!(
        account
            .apply_buy_fill(&sec, first, 1000, d("10"), fees, d("100"))
            .is_err()
    );
    assert_eq!(account, before);
    account
        .apply_buy_fill(&sec, first, 3, d("10"), fees, d("40"))
        .unwrap();
    assert_eq!(account.frozen_cash, d("60"));
    assert_eq!(account.available_cash, d("908.7555"));
    assert_eq!(account.total_commission, d("1.2345"));
    assert_eq!(account.positions[&sym].total_cost, d("31.2445"));
    account.unfreeze_cash(d("60")).unwrap();
    assert!(account.unfreeze_cash(d("1")).is_err());
    assert!(account.freeze_shares(sym, 1).is_err());
    assert!(
        account
            .apply_sell_fill(sym, 1, d("11"), FillFees::default(), false)
            .is_err()
    );
    account
        .settle_before_trading(&market, next, Decimal::ONE, DividendTaxMode::None)
        .unwrap();
    account.freeze_shares(sym, 2).unwrap();
    account.unfreeze_shares(sym, 1).unwrap();
    let fees = FillFees {
        stamp_duty: d("0.2"),
        slippage_cost: d("0.1"),
        ..FillFees::default()
    };
    account
        .apply_sell_fill(sym, 1, d("11"), fees, true)
        .unwrap();
    account.mark_to_market(&market, next);
    let pos = &account.positions[&sym];
    assert_eq!(pos.total_cost, d("20.8297"));
    assert_eq!(pos.frozen_sell_qty, 0);
    assert_eq!(pos.sellable_qty, 2);
    assert_eq!(account.realized_pnl, d("0.3852"));
    assert_eq!(account.total_stamp_duty, d("0.2"));
    assert_eq!(account.total_transfer_fee, d("0.01"));
    assert_eq!(account.total_slippage_cost, d("0.4"));
    let view = account.position_views()[0];
    assert_eq!(view.avg_cost, Price::cny_raw(104_149));
    assert_eq!(view.last_price, Price::cny_yuan(12));
    assert_eq!(view.market_value, Money::cny_yuan(24));
    assert_pnl_identity(&account);
    account
        .apply_sell_fill(sym, 2, d("12"), FillFees::default(), false)
        .unwrap();
    assert!(account.positions.is_empty());
    assert_eq!(account.realized_pnl, d("3.5555"));
    assert_pnl_identity(&account);
}

#[test]
fn t1_unlock_is_once_per_day_and_t0_is_immediately_sellable() {
    let first = day("2024-01-02");
    let next = day("2024-01-03");
    let stock = stock();
    let etf = SecurityInfo::etf(id(ETF), "etf", first, None, SettlementCycle::TPlus0).unwrap();
    let (_tmp, store) = fixture(
        &[first, next],
        vec![stock.clone(), etf.clone()],
        vec![bar(&stock, first, "10", "10"), bar(&etf, first, "10", "10")],
        vec![],
    );
    let market = MarketView::load(&store, first, next, 0).unwrap();
    let mut account = Account::new(d("100")).unwrap();
    account
        .settle_before_trading(&market, first, Decimal::ONE, DividendTaxMode::None)
        .unwrap();
    buy(&mut account, &stock, first, 4, "10");
    buy(&mut account, &etf, first, 3, "10");
    let (a, b) = (Symbol::from_str(STOCK), Symbol::from_str(ETF));
    account
        .settle_before_trading(&market, first, Decimal::ONE, DividendTaxMode::None)
        .unwrap();
    assert_eq!(account.positions[&a].today_bought_qty, 4);
    assert_eq!(account.positions[&a].sellable_qty, 0);
    assert_eq!(account.positions[&b].today_bought_qty, 0);
    assert_eq!(account.positions[&b].sellable_qty, 3);
    account
        .apply_sell_fill(b, 2, d("10"), FillFees::default(), false)
        .unwrap();
    account
        .settle_before_trading(&market, next, Decimal::ONE, DividendTaxMode::None)
        .unwrap();
    assert_eq!(account.positions[&a].today_bought_qty, 0);
    assert_eq!(account.positions[&a].sellable_qty, 4);
    assert_eq!(account.positions[&b].sellable_qty, 1);
    assert!(
        account
            .settle_before_trading(&market, first, Decimal::ONE, DividendTaxMode::None)
            .is_err()
    );
    assert_pnl_identity(&account);
}

#[test]
fn delist_uses_last_traded_close_and_funds_same_day_rights() {
    let first = day("2024-01-04");
    let suspended_day = day("2024-01-05");
    let delist = day("2024-01-06");
    let today = day("2024-01-08");
    let mut old = stock();
    old.delist_date = Some(delist);
    let new = SecurityInfo::stock(id("600001.SH"), Board::Main, "rights", first, None).unwrap();
    let mut suspended = bar(&old, suspended_day, "8", "8");
    suspended.trade_status = TradeStatus::Suspended;
    suspended.volume = 0;
    suspended.amount = Decimal::ZERO;
    let rights = CorporateAction {
        rights_ratio: d("1"),
        rights_price: d("1"),
        ..action(&new, today, ActionKind::RightsIssue)
    };
    let (_tmp, store) = fixture(
        &[first, suspended_day, today],
        vec![old.clone(), new.clone()],
        vec![
            bar(&old, first, "10", "10.01"),
            suspended,
            bar(&new, first, "10", "10"),
            bar(&new, today, "5", "5"),
        ],
        vec![rights],
    );
    let market = MarketView::load(&store, first, today, 0).unwrap();
    for (ratio, subscribed, proceeds, pnl) in
        [("0.125", 1, "1.2513", "-8.7487"), ("0", 0, "0", "-10")]
    {
        let mut account = Account::new(d("20")).unwrap();
        buy(&mut account, &old, first, 1, "10");
        buy(&mut account, &new, first, 1, "10");
        account.mark_to_market(&market, suspended_day);
        assert_eq!(
            account.positions[&Symbol::from_str(STOCK)].last_price,
            d("10.01")
        );
        let events = account
            .settle_before_trading(&market, today, d(ratio), DividendTaxMode::None)
            .unwrap();
        let [
            SettlementEvent::Delist(event),
            SettlementEvent::CorporateAction(rights),
        ] = events.as_slice()
        else {
            panic!("expected delist before rights subscription");
        };
        assert_eq!(event.delist_date, delist);
        assert_eq!(event.date, today);
        assert_eq!(event.last_close, Some(d("10.01")));
        assert_eq!(event.settlement_price, d(proceeds));
        assert_eq!(event.proceeds, d(proceeds));
        assert_eq!(event.realized_pnl, d(pnl));
        assert_eq!(account.realized_pnl, d(pnl));
        assert_eq!(rights.rights_subscribed_qty, subscribed);
        assert!(!account.positions.contains_key(&Symbol::from_str(STOCK)));
        assert_eq!(
            account.available_cash,
            d(proceeds) - Decimal::from(subscribed)
        );
        assert_pnl_identity(&account);
    }
}

#[test]
fn ordinary_dividend_rounds_and_preserves_signed_cost_basis() {
    let sec = stock();
    let today = day("2024-01-03");
    let sym = Symbol::from_str(STOCK);
    let action = CorporateAction {
        cash_dividend_per_unit: d("10.12345"),
        ..action(&sec, today, ActionKind::Ordinary)
    };
    let (mut account, event) = apply_action(&sec, action, 1, "10", "1");
    assert_eq!(event.cash_dividend, d("10.1235"));
    assert_eq!(event.cash_in_lieu, Decimal::ZERO);
    assert_eq!(event.qty_after, 1);
    assert_eq!(account.available_cash, d("10.1235"));
    assert_eq!(account.positions[&sym].total_cost, d("-0.1235"));
    assert_eq!(account.positions[&sym].avg_cost, d("-0.1235"));
    account
        .apply_sell_fill(sym, 1, d("1"), FillFees::default(), false)
        .unwrap();
    assert_eq!(account.realized_pnl, d("1.1235"));
    assert_pnl_identity(&account);
}

#[test]
fn ordinary_and_share_reform_cash_in_lieu_use_different_references() {
    let sec = stock();
    let today = day("2024-01-03");
    let sym = Symbol::from_str(STOCK);
    for (kind, price, expected) in [
        (ActionKind::Ordinary, "6.33", "3.165"),
        (ActionKind::ShareReform, "10", "3.1667"),
    ] {
        let action = CorporateAction {
            cash_dividend_per_unit: d("0.5"),
            share_multiplier: d("1.5"),
            ..action(&sec, today, kind)
        };
        let (account, event) = apply_action(&sec, action, 3, "30", price);
        assert_eq!(event.cash_dividend, d("1.5"));
        assert_eq!(event.cash_in_lieu, d(expected));
        assert_eq!(event.qty_after, 4);
        assert_eq!(account.available_cash, d("1.5") + d(expected));
        assert_eq!(account.positions[&sym].sellable_qty, 4);
        assert_eq!(account.positions[&sym].total_cost, d("28.5"));
        assert_eq!(account.positions[&sym].avg_cost, d("7.125"));
    }
}

#[test]
fn etf_split_and_reverse_merge_settle_integer_and_fractional_shares() {
    let today = day("2024-01-03");
    let etf = SecurityInfo::etf(
        id(ETF),
        "etf",
        today.prev_day().unwrap(),
        None,
        SettlementCycle::TPlus0,
    )
    .unwrap();
    let sym = Symbol::from_str(ETF);
    for (qty, multiplier, price, qty_after, cash_in_lieu) in [
        (3, "2", "5", 6, "0"),
        (3, "0.5", "20", 1, "10"),
        (1, "0.5", "20", 0, "10"),
    ] {
        let action = CorporateAction {
            share_multiplier: d(multiplier),
            ..action(&etf, today, ActionKind::EtfSplit)
        };
        let (account, event) = apply_action(&etf, action, qty, "40", price);
        assert_eq!(event.qty_after, qty_after);
        assert_eq!(event.cash_in_lieu, d(cash_in_lieu));
        assert_eq!(
            account.available_cash,
            d("40") - d("10") * Decimal::from(qty) + d(cash_in_lieu)
        );
        assert_eq!(
            account.positions.get(&sym).map(|p| p.sellable_qty),
            (qty_after > 0).then_some(qty_after)
        );
        assert_eq!(account.account_view().total_equity, Money::cny_yuan(40));
    }
}

#[test]
fn discounted_rights_use_original_shares_and_cash_after_dividend() {
    let today = day("2024-01-03");
    let sec = stock();
    for (initial, rights_price, subscribed, cost) in [
        ("120", "4", 5, "20"),
        ("105", "4", 2, "8"),
        ("150", "7", 0, "0"),
        ("150", "8", 0, "0"),
    ] {
        let action = CorporateAction {
            cash_dividend_per_unit: d("0.5"),
            share_multiplier: d("1.1"),
            rights_ratio: d("0.5"),
            rights_price: d(rights_price),
            ..action(&sec, today, ActionKind::RightsIssue)
        };
        let (account, event) = apply_action(&sec, action, 10, initial, "7");
        assert_eq!(event.rights_entitlement_qty, 5);
        assert_eq!(event.rights_subscribed_qty, subscribed);
        assert_eq!(event.rights_cost, d(cost));
        assert_eq!(event.qty_after, 11 + subscribed);
        let position = &account.positions[&Symbol::from_str(STOCK)];
        assert_eq!(position.sellable_qty, 11 + subscribed);
        assert_eq!(position.lots[0].qty, 11);
        if subscribed > 0 {
            assert_eq!(
                position.lots[1],
                crate::PositionLot {
                    buy_date: today,
                    qty: subscribed
                }
            );
        }
        assert_eq!(position.total_cost, d("95") + d(cost));
        assert_eq!(account.available_cash, d(initial) - d("95") - d(cost));
    }
}

#[test]
fn restructuring_without_allocation_records_market_loss() {
    let today = day("2024-01-03");
    let sec = stock();
    let (account, event) = apply_action(
        &sec,
        action(&sec, today, ActionKind::Restructuring),
        10,
        "100",
        "6",
    );
    assert_eq!(event.qty_before, event.qty_after);
    assert_eq!(event.total_cost_before, event.total_cost_after);
    assert_eq!(account.available_cash, Decimal::ZERO);
    assert_eq!(account.account_view().unrealized_pnl, Money::cny_yuan(-40));
    assert_eq!(account.realized_pnl, Decimal::ZERO);
}

#[test]
fn failed_preopen_settlement_leaves_account_unchanged() {
    let first = day("2024-01-02");
    let today = day("2024-01-03");
    let sec = stock();
    let action = CorporateAction {
        share_multiplier: d("1.5"),
        ..action(&sec, today, ActionKind::Ordinary)
    };
    let (_tmp, store) = fixture(
        &[first, today],
        vec![sec.clone()],
        vec![bar(&sec, first, "10", "10")],
        vec![action],
    );
    let market = MarketView::load(&store, first, today, 0).unwrap();
    let mut account = Account::new(d("100")).unwrap();
    buy(&mut account, &sec, first, 1, "10");
    let before = account.clone();
    assert!(
        account
            .settle_before_trading(&market, today, Decimal::ONE, DividendTaxMode::None)
            .is_err()
    );
    assert_eq!(account, before);
}

#[test]
fn share_reform_uses_preceding_daily_close_even_during_suspension() {
    let first = day("2024-01-02");
    let previous = day("2024-01-03");
    let today = day("2024-01-04");
    let sec = stock();
    let mut suspended = bar(&sec, previous, "8", "8");
    suspended.trade_status = TradeStatus::Suspended;
    suspended.volume = 0;
    suspended.amount = Decimal::ZERO;
    let events = [
        CorporateAction {
            cash_dividend_per_unit: d("2"),
            ..action(&sec, previous, ActionKind::Ordinary)
        },
        CorporateAction {
            share_multiplier: d("1.5"),
            ..action(&sec, today, ActionKind::ShareReform)
        },
    ];
    let (_tmp, store) = fixture(
        &[first, previous, today],
        vec![sec.clone()],
        vec![
            bar(&sec, first, "10", "10"),
            suspended,
            bar(&sec, today, "8", "8"),
        ],
        events.into(),
    );
    let market = MarketView::load(&store, first, today, 0).unwrap();
    let mut account = Account::new(d("10")).unwrap();
    buy(&mut account, &sec, first, 1, "10");
    account
        .settle_before_trading(&market, previous, Decimal::ONE, DividendTaxMode::None)
        .unwrap();
    let events = account
        .settle_before_trading(&market, today, Decimal::ONE, DividendTaxMode::None)
        .unwrap();
    let [SettlementEvent::CorporateAction(event)] = events.as_slice() else {
        panic!("expected one corporate action");
    };
    assert_eq!(event.cash_in_lieu, d("2.6667"));
    assert_eq!(account.available_cash, d("4.6667"));
    assert_pnl_identity(&account);
}

#[test]
fn statutory_dividend_tax_uses_calendar_day_boundaries_and_exempts_etfs() {
    use qsuite_core::{FeeType, TradeDate};

    let ex = day("2025-01-02");
    for (fee_type, mode, days, expected_tax) in [
        (FeeType::Stock, DividendTaxMode::Statutory, 30, "0.1001"),
        (FeeType::Stock, DividendTaxMode::Statutory, 31, "0.0500"),
        (FeeType::Stock, DividendTaxMode::Statutory, 365, "0.0500"),
        (FeeType::Stock, DividendTaxMode::Statutory, 366, "0"),
        (FeeType::Stock, DividendTaxMode::None, 30, "0"),
        (FeeType::Etf, DividendTaxMode::Statutory, 30, "0"),
        (FeeType::MoneyMarketEtf, DividendTaxMode::Statutory, 30, "0"),
    ] {
        let bought = TradeDate::from_days_since_epoch(ex.days_since_epoch() - days).unwrap();
        let sec = if fee_type == FeeType::Stock {
            stock()
        } else {
            SecurityInfo::etf_with_fee_type(
                id(ETF),
                "ETF",
                bought,
                None,
                SettlementCycle::TPlus0,
                fee_type,
            )
            .unwrap()
        };
        let action = CorporateAction {
            cash_dividend_per_unit: d("0.50025"),
            ..action(&sec, ex, ActionKind::Ordinary)
        };
        let (_tmp, store) = fixture(
            &[bought, ex],
            vec![sec.clone()],
            vec![bar(&sec, bought, "10", "10"), bar(&sec, ex, "9.5", "9.5")],
            vec![action],
        );
        let market = MarketView::load(&store, bought, ex, 0).unwrap();
        let mut account = Account::new(d("100")).unwrap();
        account
            .apply_buy_fill(&sec, bought, 1, d("10"), FillFees::default(), Decimal::ZERO)
            .unwrap();
        let events = account
            .settle_before_trading(&market, ex, Decimal::ONE, mode)
            .unwrap();
        let [SettlementEvent::CorporateAction(event)] = events.as_slice() else {
            panic!("expected one corporate action: {events:?}");
        };
        let tax = d(expected_tax);
        let net = d("0.5003") - tax;
        assert_eq!(event.cash_dividend, d("0.5003"));
        assert_eq!(event.dividend_tax, tax);
        assert_eq!(account.total_dividend_tax, tax);
        assert_eq!(account.available_cash, d("90") + net);
        assert_eq!(event.total_cost_after, d("10") - net);
        assert_pnl_identity(&account);
    }
}

#[test]
fn fifo_partial_sale_and_split_preserve_lot_dates_for_dividend_tax() {
    use crate::PositionLot;

    let dates = [
        day("2023-12-30"),
        day("2024-02-01"),
        day("2024-12-30"),
        day("2025-01-02"),
        day("2025-01-03"),
    ];
    let [old, middle, recent, sell_day, ex] = dates;
    let sec = stock();
    let action = CorporateAction {
        cash_dividend_per_unit: d("0.12345"),
        share_multiplier: d("1.5"),
        ..action(&sec, ex, ActionKind::Ordinary)
    };
    let mut bars = dates[..4]
        .iter()
        .map(|&day| bar(&sec, day, "10", "10"))
        .collect::<Vec<_>>();
    bars.push(bar(&sec, ex, "6.58", "6.58"));
    let (_tmp, store) = fixture(&dates, vec![sec.clone()], bars, vec![action]);
    let market = MarketView::load(&store, old, ex, 0).unwrap();
    let sym = Symbol::from_str(STOCK);
    let mut account = Account::new(d("1000")).unwrap();
    let mode = DividendTaxMode::Statutory;
    for bought in [old, middle, recent, recent] {
        account
            .settle_before_trading(&market, bought, Decimal::ONE, mode)
            .unwrap();
        account
            .apply_buy_fill(&sec, bought, 5, d("10"), FillFees::default(), Decimal::ZERO)
            .unwrap();
    }
    account
        .settle_before_trading(&market, sell_day, Decimal::ONE, mode)
        .unwrap();
    account
        .apply_sell_fill(sym, 7, d("10"), FillFees::default(), false)
        .unwrap();
    assert_eq!(
        account.positions[&sym].lots,
        [
            PositionLot {
                buy_date: middle,
                qty: 3
            },
            PositionLot {
                buy_date: recent,
                qty: 10
            },
        ]
    );
    let events = account
        .settle_before_trading(&market, ex, Decimal::ONE, mode)
        .unwrap();
    let [SettlementEvent::CorporateAction(event)] = events.as_slice() else {
        panic!("expected one corporate action: {events:?}");
    };
    assert_eq!(event.cash_dividend, d("1.6049"));
    assert_eq!(event.dividend_tax, d("0.2839"));
    assert_eq!(account.total_dividend_tax, d("0.2839"));
    assert_eq!(account.positions[&sym].total_qty, 19);
    assert_eq!(
        account.positions[&sym].lots,
        [
            PositionLot {
                buy_date: middle,
                qty: 4
            },
            PositionLot {
                buy_date: recent,
                qty: 15
            },
        ]
    );
    assert_pnl_identity(&account);
}
