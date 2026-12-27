use std::collections::BTreeMap;

use proptest::prelude::*;
use qsuite_backtest::{Account, FillFees, symbol_from_security_id};
use qsuite_core::{
    Board, Exchange, PRICE_SCALE, SecurityId, SecurityInfo, SettlementCycle, TradeDate,
    to_scaled_i64,
};
use qsuite_strategy_sdk::Symbol;
use rust_decimal::Decimal;

#[derive(Debug, Clone)]
enum Op {
    FreezeCash(i64),
    UnfreezeCash(i64),
    BuyFill {
        sec: usize,
        qty: i64,
        price_raw: i64,
        commission_raw: i64,
        transfer_raw: i64,
        slippage_raw: i64,
        release_raw: i64,
    },
    FreezeShares {
        sec: usize,
        qty: i64,
    },
    UnfreezeShares {
        sec: usize,
        qty: i64,
    },
    SellFill {
        sec: usize,
        qty: i64,
        price_raw: i64,
        commission_raw: i64,
        stamp_raw: i64,
        transfer_raw: i64,
        slippage_raw: i64,
        from_frozen: bool,
    },
}

fn arb_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (1..=50_000_000_i64).prop_map(Op::FreezeCash),
        (1..=50_000_000_i64).prop_map(Op::UnfreezeCash),
        (
            0..2_usize,
            1..=500_i64,
            1_000..=500_000_i64,
            0..=50_000_i64,
            0..=5_000_i64,
            0..=10_000_i64,
            0..=50_000_000_i64,
        )
            .prop_map(
                |(sec, qty, price_raw, commission_raw, transfer_raw, slippage_raw, release_raw)| {
                    Op::BuyFill {
                        sec,
                        qty,
                        price_raw,
                        commission_raw,
                        transfer_raw,
                        slippage_raw,
                        release_raw,
                    }
                }
            ),
        (0..2_usize, 1..=500_i64).prop_map(|(sec, qty)| Op::FreezeShares { sec, qty }),
        (0..2_usize, 1..=500_i64).prop_map(|(sec, qty)| Op::UnfreezeShares { sec, qty }),
        (
            0..2_usize,
            1..=500_i64,
            1_000..=500_000_i64,
            0..=50_000_i64,
            0..=50_000_i64,
            0..=5_000_i64,
            0..=10_000_i64,
            any::<bool>(),
        )
            .prop_map(
                |(
                    sec,
                    qty,
                    price_raw,
                    commission_raw,
                    stamp_raw,
                    transfer_raw,
                    slippage_raw,
                    from_frozen,
                )| {
                    Op::SellFill {
                        sec,
                        qty,
                        price_raw,
                        commission_raw,
                        stamp_raw,
                        transfer_raw,
                        slippage_raw,
                        from_frozen,
                    }
                }
            ),
    ]
}

fn securities() -> [SecurityInfo; 2] {
    let list_date = TradeDate::from_ymd(2020, 1, 2).unwrap();
    let t0 = SecurityInfo::etf(
        SecurityId::new("510300", Exchange::Sse).unwrap(),
        "CSI300 ETF",
        list_date,
        None,
        SettlementCycle::TPlus0,
    )
    .unwrap();
    let t1 = SecurityInfo::stock(
        SecurityId::new("600000", Exchange::Sse).unwrap(),
        Board::Main,
        "SPD Bank",
        list_date,
        None,
    )
    .unwrap();
    [t0, t1]
}

struct ExpectedLedger {
    initial_cash: Decimal,
    buy_outflow: Decimal,
    sell_inflow: Decimal,
    cum_comm: Decimal,
    cum_stamp: Decimal,
    cum_transfer: Decimal,
    cum_slippage: Decimal,
}

fn assert_invariants(account: &Account, expected: &ExpectedLedger) {
    assert!(account.available_cash >= Decimal::ZERO);
    assert!(account.frozen_cash >= Decimal::ZERO);
    let total_cash = account.available_cash + account.frozen_cash;
    assert_eq!(
        total_cash,
        expected.initial_cash - expected.buy_outflow + expected.sell_inflow
    );

    let total_cost: Decimal = account.positions.values().map(|p| p.total_cost).sum();
    assert_eq!(
        total_cash + total_cost,
        expected.initial_cash + account.realized_pnl
    );

    let total_mv: Decimal = account.positions.values().map(|p| p.market_value()).sum();
    let total_upnl: Decimal = account.positions.values().map(|p| p.unrealized_pnl()).sum();
    assert_eq!(
        total_cash + total_mv,
        expected.initial_cash + account.realized_pnl + total_upnl
    );

    let view = account.account_view();
    assert_eq!(
        view.available_cash.raw(),
        to_scaled_i64(account.available_cash, PRICE_SCALE).unwrap()
    );
    assert_eq!(
        view.total_equity.raw(),
        to_scaled_i64(total_cash + total_mv, PRICE_SCALE).unwrap()
    );

    assert_eq!(account.total_commission, expected.cum_comm);
    assert_eq!(account.total_stamp_duty, expected.cum_stamp);
    assert_eq!(account.total_transfer_fee, expected.cum_transfer);
    assert_eq!(account.total_slippage_cost, expected.cum_slippage);

    for pos in account.positions.values() {
        assert!(pos.total_qty > 0);
        assert!(pos.sellable_qty >= 0);
        assert!(pos.today_bought_qty >= 0);
        assert!(pos.frozen_sell_qty >= 0);
        assert_eq!(
            pos.total_qty,
            pos.sellable_qty + pos.today_bought_qty + pos.frozen_sell_qty
        );
        let lot_sum: i64 = pos.lots.iter().map(|lot| lot.qty).sum();
        assert_eq!(pos.total_qty, lot_sum);
    }
}

fn raw_to_dec(raw: i64) -> Decimal {
    Decimal::new(raw, 4)
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn account_ledger_conserves_cash_cost_and_lots(
        initial_raw in 100_000_000_i64..=10_000_000_000_i64,
        ops in prop::collection::vec(arb_op(), 1..=40),
    ) {
        let initial_cash = raw_to_dec(initial_raw);
        let secs = securities();
        let syms: [Symbol; 2] = [
            symbol_from_security_id(secs[0].security_id),
            symbol_from_security_id(secs[1].security_id),
        ];
        let trade_date = TradeDate::from_ymd(2025, 3, 3).unwrap();
        let mut account = Account::new(initial_cash).unwrap();

        let mut buy_outflow = Decimal::ZERO;
        let mut sell_inflow = Decimal::ZERO;
        let mut cum_comm = Decimal::ZERO;
        let mut cum_stamp = Decimal::ZERO;
        let mut cum_transfer = Decimal::ZERO;
        let mut cum_slippage = Decimal::ZERO;
        let mut expected_frozen_cash = Decimal::ZERO;
        let mut expected_frozen_shares: BTreeMap<Symbol, i64> = BTreeMap::new();

        for op in ops {
            match op {
                Op::FreezeCash(raw) => {
                    let amt = raw_to_dec(raw).min(account.available_cash);
                    if amt > Decimal::ZERO {
                        account.freeze_cash(amt).unwrap();
                        expected_frozen_cash += amt;
                    }
                }
                Op::UnfreezeCash(raw) => {
                    let amt = raw_to_dec(raw).min(account.frozen_cash);
                    if amt > Decimal::ZERO {
                        account.unfreeze_cash(amt).unwrap();
                        expected_frozen_cash -= amt;
                    }
                }
                Op::BuyFill {
                    sec,
                    qty,
                    price_raw,
                    commission_raw,
                    transfer_raw,
                    slippage_raw,
                    release_raw,
                } => {
                    let price = raw_to_dec(price_raw);
                    let fees = FillFees {
                        commission: raw_to_dec(commission_raw),
                        stamp_duty: Decimal::ZERO,
                        transfer_fee: raw_to_dec(transfer_raw),
                        slippage_cost: raw_to_dec(slippage_raw),
                    };
                    let release = raw_to_dec(release_raw).min(account.frozen_cash);
                    let tx_cost = fees.commission + fees.transfer_fee;
                    let gross = (price * Decimal::from(qty)).round_dp_with_strategy(
                        4,
                        rust_decimal::RoundingStrategy::MidpointAwayFromZero,
                    );
                    let total_needed = gross + tx_cost;
                    if total_needed <= account.available_cash + release {
                        account
                            .apply_buy_fill(&secs[sec], trade_date, qty, price, fees, release)
                            .unwrap();
                        buy_outflow += total_needed;
                        cum_comm += fees.commission;
                        cum_transfer += fees.transfer_fee;
                        cum_slippage += fees.slippage_cost;
                        expected_frozen_cash -= release;
                    }
                }
                Op::FreezeShares { sec, qty } => {
                    let sym = syms[sec];
                    let sellable = account.positions.get(&sym).map_or(0, |p| p.sellable_qty);
                    let take = qty.min(sellable);
                    if take > 0 {
                        account.freeze_shares(sym, take).unwrap();
                        *expected_frozen_shares.entry(sym).or_default() += take;
                    }
                }
                Op::UnfreezeShares { sec, qty } => {
                    let sym = syms[sec];
                    let frozen = account.positions.get(&sym).map_or(0, |p| p.frozen_sell_qty);
                    let release = qty.min(frozen);
                    if release > 0 {
                        account.unfreeze_shares(sym, release).unwrap();
                        *expected_frozen_shares.entry(sym).or_default() -= release;
                    }
                }
                Op::SellFill {
                    sec,
                    qty,
                    price_raw,
                    commission_raw,
                    stamp_raw,
                    transfer_raw,
                    slippage_raw,
                    from_frozen,
                } => {
                    let sym = syms[sec];
                    let avail = account.positions.get(&sym).map_or(0, |p| {
                        if from_frozen {
                            p.frozen_sell_qty
                        } else {
                            p.sellable_qty
                        }
                    });
                    let take = qty.min(avail);
                    if take > 0 {
                        let price = raw_to_dec(price_raw);
                        let fees = FillFees {
                            commission: raw_to_dec(commission_raw),
                            stamp_duty: raw_to_dec(stamp_raw),
                            transfer_fee: raw_to_dec(transfer_raw),
                            slippage_cost: raw_to_dec(slippage_raw),
                        };
                        let gross = (price * Decimal::from(take)).round_dp_with_strategy(
                            4,
                            rust_decimal::RoundingStrategy::MidpointAwayFromZero,
                        );
                        let proceeds =
                            gross - (fees.commission + fees.stamp_duty + fees.transfer_fee);
                        if account.available_cash + proceeds >= Decimal::ZERO {
                            let prior_realized = account.realized_pnl;
                            let fill_realized = account
                                .apply_sell_fill(sym, take, price, fees, from_frozen)
                                .unwrap();
                            prop_assert_eq!(fill_realized, account.realized_pnl - prior_realized);
                            sell_inflow += proceeds;
                            cum_comm += fees.commission;
                            cum_stamp += fees.stamp_duty;
                            cum_transfer += fees.transfer_fee;
                            cum_slippage += fees.slippage_cost;
                            if from_frozen {
                                *expected_frozen_shares.entry(sym).or_default() -= take;
                            }
                        }
                    }
                }
            }

            prop_assert_eq!(account.frozen_cash, expected_frozen_cash);
            assert_invariants(
                &account,
                &ExpectedLedger {
                    initial_cash,
                    buy_outflow,
                    sell_inflow,
                    cum_comm,
                    cum_stamp,
                    cum_transfer,
                    cum_slippage,
                },
            );
        }

        if account.frozen_cash > Decimal::ZERO {
            let fc = account.frozen_cash;
            account.unfreeze_cash(fc).unwrap();
        }
        for sym in syms {
            let fs = account.positions.get(&sym).map_or(0, |p| p.frozen_sell_qty);
            if fs > 0 {
                account.unfreeze_shares(sym, fs).unwrap();
            }
        }
        prop_assert_eq!(account.frozen_cash, Decimal::ZERO);
        for pos in account.positions.values() {
            prop_assert_eq!(pos.frozen_sell_qty, 0);
        }
    }
}
