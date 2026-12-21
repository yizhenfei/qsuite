use proptest::prelude::*;
use qsuite_core::{
    ActionKind, CoreError, CorporateAction, DIVIDEND_SCALE, PRICE_SCALE, SecurityInfo,
    SettlementCycle, TradeDate,
};
use rust_decimal::Decimal;

use super::{ETF, bar, d, day, fixture, id, stock};
use crate::{
    BacktestError, DividendTaxMode, MarketView, Position, PositionLot,
    corporate_action::apply_corporate_action, symbol,
};

fn arb_position_spec() -> impl Strategy<Value = (Vec<(i32, i64)>, i64, i64, usize, usize)> {
    (
        prop::collection::vec((0..=500_i32, 1..=2_000_i64), 1..=5),
        1_000..=500_000_000_i64,
        0..=1_000_000_000_i64,
        0..=10_000_usize,
        0..=10_000_usize,
    )
}

#[derive(Debug, Clone)]
enum ActionParams {
    CashDividend { div_raw: i64 },
    BonusSplit { div_raw: i64, mult_raw: i64 },
    ShareReform { div_raw: i64, mult_raw: i64 },
    RightsIssue { ratio_raw: i64, price_raw: i64 },
}

fn arb_action_params() -> impl Strategy<Value = ActionParams> {
    prop_oneof![
        (0..=500_000_i64).prop_map(|div_raw| ActionParams::CashDividend { div_raw }),
        (0..=300_000_i64, 1..=3_000_000_i64)
            .prop_map(|(div_raw, mult_raw)| ActionParams::BonusSplit { div_raw, mult_raw }),
        // prev_close is 12.50, so div < 11.00 strictly satisfies prev > div.
        (0..=11_000_000_i64, 100_000..=2_500_000_i64)
            .prop_map(|(div_raw, mult_raw)| ActionParams::ShareReform { div_raw, mult_raw }),
        (10_000..=1_000_000_i64, 10_000..=150_000_i64).prop_map(|(ratio_raw, price_raw)| {
            ActionParams::RightsIssue {
                ratio_raw,
                price_raw,
            }
        }),
    ]
}

fn build_fixture() -> (
    tempfile::TempDir,
    MarketView,
    SecurityInfo,
    SecurityInfo,
    TradeDate,
) {
    let prev = day("2024-06-03");
    let ex = day("2024-06-04");
    let sec_stock = stock();
    let sec_etf = SecurityInfo::etf(
        id(ETF),
        "etf",
        day("2020-01-02"),
        None,
        SettlementCycle::TPlus0,
    )
    .unwrap();
    let (tmp, store) = fixture(
        &[prev, ex],
        vec![sec_stock.clone(), sec_etf.clone()],
        vec![
            bar(&sec_stock, prev, "12.00", "12.50"),
            bar(&sec_stock, ex, "10.00", "10.20"),
            bar(&sec_etf, prev, "12.00", "12.50"),
            bar(&sec_etf, ex, "10.00", "10.20"),
        ],
        vec![],
    );
    let market = MarketView::load(&store, prev, ex, 0).unwrap();
    (tmp, market, sec_stock, sec_etf, ex)
}

#[test]
fn apply_corporate_action_all_kinds_conserve_lots_cash_and_accounting() {
    let (_tmp, market, sec_stock, sec_etf, ex) = build_fixture();
    let pre_close = d("10.00");

    let mut runner = proptest::test_runner::TestRunner::new(proptest::test_runner::Config {
        failure_persistence: None,
        ..Default::default()
    });
    runner
        .run(
            &(
                arb_position_spec(),
                any::<bool>(),
                any::<bool>(),
                arb_action_params(),
            ),
            |((lot_specs, cost_raw, cash_raw, sell_pick, frozen_pick), is_etf, use_tax, params)| {
                let sec = if is_etf { &sec_etf } else { &sec_stock };
                let tax_mode = if use_tax {
                    DividendTaxMode::Statutory
                } else {
                    DividendTaxMode::None
                };

                let lots: Vec<PositionLot> = lot_specs
                    .iter()
                    .map(|&(days_ago, qty)| PositionLot {
                        buy_date: TradeDate::from_days_since_epoch(
                            ex.days_since_epoch() - days_ago,
                        )
                        .unwrap(),
                        qty,
                    })
                    .collect();
                let total_qty: i64 = lots.iter().map(|l| l.qty).sum();
                let sellable_before = (sell_pick as i64) % (total_qty + 1);
                let frozen_before = (frozen_pick as i64) % (sellable_before + 1);
                let total_cost_before = Decimal::new(cost_raw, PRICE_SCALE);
                let mut position = Position {
                    symbol: symbol(sec.security_id),
                    security_id: sec.security_id,
                    settlement_cycle: sec.settlement_cycle.unwrap_or(SettlementCycle::TPlus1),
                    total_qty,
                    sellable_qty: sellable_before,
                    today_bought_qty: 0,
                    frozen_sell_qty: frozen_before,
                    avg_cost: total_cost_before / Decimal::from(total_qty),
                    total_cost: total_cost_before,
                    last_price: pre_close,
                    lots,
                };
                let cash_before = Decimal::new(cash_raw, PRICE_SCALE);
                let mut cash = cash_before;

                let action = match params {
                    ActionParams::CashDividend { div_raw } => CorporateAction {
                        security_id: sec.security_id,
                        ex_date: ex,
                        action_kind: ActionKind::Ordinary,
                        cash_dividend_per_unit: Decimal::new(div_raw, DIVIDEND_SCALE),
                        share_multiplier: Decimal::ONE,
                        rights_ratio: Decimal::ZERO,
                        rights_price: Decimal::ZERO,
                        cum_adj_factor: Decimal::ONE,
                    },
                    ActionParams::BonusSplit { div_raw, mult_raw } => CorporateAction {
                        security_id: sec.security_id,
                        ex_date: ex,
                        action_kind: if is_etf {
                            ActionKind::EtfSplit
                        } else {
                            ActionKind::Ordinary
                        },
                        cash_dividend_per_unit: if is_etf {
                            Decimal::ZERO
                        } else {
                            Decimal::new(div_raw, DIVIDEND_SCALE)
                        },
                        share_multiplier: Decimal::new(mult_raw, DIVIDEND_SCALE),
                        rights_ratio: Decimal::ZERO,
                        rights_price: Decimal::ZERO,
                        cum_adj_factor: Decimal::ONE,
                    },
                    ActionParams::ShareReform { div_raw, mult_raw } => CorporateAction {
                        security_id: sec.security_id,
                        ex_date: ex,
                        action_kind: ActionKind::ShareReform,
                        cash_dividend_per_unit: Decimal::new(div_raw, DIVIDEND_SCALE),
                        share_multiplier: Decimal::new(mult_raw, DIVIDEND_SCALE),
                        rights_ratio: Decimal::ZERO,
                        rights_price: Decimal::ZERO,
                        cum_adj_factor: Decimal::ONE,
                    },
                    ActionParams::RightsIssue {
                        ratio_raw,
                        price_raw,
                    } => CorporateAction {
                        security_id: sec.security_id,
                        ex_date: ex,
                        action_kind: ActionKind::RightsIssue,
                        cash_dividend_per_unit: Decimal::ZERO,
                        share_multiplier: Decimal::ONE,
                        rights_ratio: Decimal::new(ratio_raw, DIVIDEND_SCALE),
                        rights_price: Decimal::new(price_raw, PRICE_SCALE),
                        cum_adj_factor: Decimal::ONE,
                    },
                };

                let event =
                    apply_corporate_action(&mut position, &mut cash, &market, &action, tax_mode)
                        .expect("valid corporate action should succeed");

                // 1. Lot conservation
                let lot_sum: i64 = position.lots.iter().map(|l| l.qty).sum();
                prop_assert_eq!(lot_sum, position.total_qty);
                prop_assert_eq!(position.total_qty, event.qty_after);
                prop_assert!(position.lots.iter().all(|l| l.qty > 0));
                if event.qty_after == 0 {
                    prop_assert!(position.lots.is_empty());
                }

                // 2. Cash conservation
                prop_assert_eq!(
                    cash - cash_before,
                    event.cash_dividend - event.dividend_tax + event.cash_in_lieu
                        - event.rights_cost
                );
                prop_assert!(cash >= Decimal::ZERO);

                // 3. Accounting identity
                prop_assert_eq!(
                    event.realized_pnl - event.total_cost_after,
                    event.cash_in_lieu
                        - (event.total_cost_before - (event.cash_dividend - event.dividend_tax)
                            + event.rights_cost)
                );
                if event.qty_after == 0 {
                    prop_assert_eq!(event.total_cost_after, Decimal::ZERO);
                } else {
                    prop_assert_eq!(event.realized_pnl, event.cash_in_lieu);
                }

                // 4. Non-negativity and bounds
                prop_assert!(event.cash_dividend >= Decimal::ZERO);
                prop_assert!(event.dividend_tax >= Decimal::ZERO);
                prop_assert!(event.dividend_tax <= event.cash_dividend);
                prop_assert!(event.cash_in_lieu >= Decimal::ZERO);
                prop_assert!(event.rights_cost >= Decimal::ZERO);
                prop_assert!(event.rights_subscribed_qty >= 0);
                prop_assert!(
                    i128::from(event.rights_subscribed_qty) <= event.rights_entitlement_qty
                );

                // 5. Tax scope
                if is_etf
                    || tax_mode == DividendTaxMode::None
                    || action.cash_dividend_per_unit == Decimal::ZERO
                {
                    prop_assert_eq!(event.dividend_tax, Decimal::ZERO);
                }

                // 6. Rights threshold and affordability
                if action.action_kind == ActionKind::RightsIssue {
                    if action.rights_price >= pre_close {
                        prop_assert_eq!(event.rights_subscribed_qty, 0);
                        prop_assert_eq!(event.rights_cost, Decimal::ZERO);
                    } else {
                        prop_assert!(
                            i128::from(event.rights_subscribed_qty) == event.rights_entitlement_qty
                                || cash < action.rights_price
                        );
                    }
                }

                // 7. Sellable / frozen transition
                if action.share_multiplier != Decimal::ONE {
                    prop_assert_eq!(position.sellable_qty, position.total_qty);
                    prop_assert_eq!(position.frozen_sell_qty, 0);
                } else {
                    prop_assert_eq!(
                        position.sellable_qty,
                        sellable_before + event.rights_subscribed_qty
                    );
                }
                Ok(())
            },
        )
        .unwrap();
}

#[test]
fn share_reform_rejects_dividend_at_or_above_previous_close_without_mutation() {
    let (_tmp, market, sec_stock, _sec_etf, ex) = build_fixture();
    let initial_pos = Position {
        symbol: symbol(sec_stock.security_id),
        security_id: sec_stock.security_id,
        settlement_cycle: sec_stock
            .settlement_cycle
            .unwrap_or(SettlementCycle::TPlus1),
        total_qty: 100,
        sellable_qty: 100,
        today_bought_qty: 0,
        frozen_sell_qty: 0,
        avg_cost: d("10.00"),
        total_cost: d("1000.00"),
        last_price: d("10.00"),
        lots: vec![PositionLot {
            buy_date: day("2024-06-03"),
            qty: 100,
        }],
    };
    for div_str in ["12.50", "13.00"] {
        let mut position = initial_pos.clone();
        let mut cash = d("500.00");
        let action = CorporateAction {
            security_id: sec_stock.security_id,
            ex_date: ex,
            action_kind: ActionKind::ShareReform,
            cash_dividend_per_unit: d(div_str),
            // 1.333333 * 100 produces a non-zero fractional share.
            share_multiplier: d("1.333333"),
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: Decimal::ONE,
        };
        let err = apply_corporate_action(
            &mut position,
            &mut cash,
            &market,
            &action,
            DividendTaxMode::None,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            BacktestError::Core(CoreError::InvalidCorporateAction(_))
        ));
        assert_eq!(position, initial_pos);
        assert_eq!(cash, d("500.00"));
    }
}

#[test]
fn rights_issue_enforces_exact_one_unit_cash_boundary() {
    let (_tmp, market, sec_stock, _sec_etf, ex) = build_fixture();
    let mut position = Position {
        symbol: symbol(sec_stock.security_id),
        security_id: sec_stock.security_id,
        settlement_cycle: sec_stock
            .settlement_cycle
            .unwrap_or(SettlementCycle::TPlus1),
        total_qty: 100,
        sellable_qty: 100,
        today_bought_qty: 0,
        frozen_sell_qty: 0,
        avg_cost: d("10.00"),
        total_cost: d("1000.00"),
        last_price: d("10.00"),
        lots: vec![PositionLot {
            buy_date: day("2024-06-03"),
            qty: 100,
        }],
    };
    // 49.9999 with price 5.00 is 1 scaled unit below 10 shares; kills off-by-one `+ 1` mutation.
    let mut cash = d("49.9999");
    let action = CorporateAction {
        security_id: sec_stock.security_id,
        ex_date: ex,
        action_kind: ActionKind::RightsIssue,
        cash_dividend_per_unit: Decimal::ZERO,
        share_multiplier: Decimal::ONE,
        rights_ratio: d("0.50"),
        rights_price: d("5.00"),
        cum_adj_factor: Decimal::ONE,
    };
    let event = apply_corporate_action(
        &mut position,
        &mut cash,
        &market,
        &action,
        DividendTaxMode::None,
    )
    .unwrap();
    assert_eq!(event.rights_entitlement_qty, 50);
    assert_eq!(event.rights_subscribed_qty, 9);
    assert_eq!(event.rights_cost, d("45.00"));
    assert_eq!(cash, d("4.9999"));
}
