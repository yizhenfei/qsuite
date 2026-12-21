use std::collections::BTreeMap;

use qsuite_core::{CRYPTO_PRICE_SCALE, CRYPTO_QTY_SCALE, CryptoInstrumentId, round_half_up};
use qsuite_strategy_sdk::{AccountView, Currency, Money, PositionView, Qty, Symbol};
use rust_decimal::Decimal;

use crate::{
    BacktestError, account::ledger_error, crypto::crypto_symbol, decimal_to_qty, usdt_money,
    usdt_price,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoSpotPosition {
    pub symbol: Symbol,
    pub instrument_id: CryptoInstrumentId,
    pub qty: Decimal,
    pub avg_cost: Decimal,
    pub total_cost: Decimal,
    pub last_price: Decimal,
}

impl CryptoSpotPosition {
    pub fn market_value(&self) -> Decimal {
        round_half_up(self.qty * self.last_price, CRYPTO_QTY_SCALE).unwrap_or(Decimal::ZERO)
    }

    pub fn unrealized_pnl(&self) -> Decimal {
        self.market_value() - self.total_cost
    }

    fn view(&self) -> PositionView {
        let q = decimal_to_qty(self.qty, CRYPTO_QTY_SCALE as u8).unwrap_or(Qty::NONE);
        PositionView {
            symbol: self.symbol,
            total_qty: q,
            sellable_qty: q,
            today_bought_qty: Qty::from_raw(0, CRYPTO_QTY_SCALE as u8),
            frozen_sell_qty: Qty::from_raw(0, CRYPTO_QTY_SCALE as u8),
            avg_cost: usdt_price(self.avg_cost),
            last_price: usdt_price(self.last_price),
            market_value: usdt_money(self.market_value()),
            unrealized_pnl: usdt_money(self.unrealized_pnl()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoPerpPosition {
    pub symbol: Symbol,
    pub instrument_id: CryptoInstrumentId,
    /// Signed base quantity: positive = long, negative = short.
    pub qty: Decimal,
    pub entry_price: Decimal,
    pub mark_price: Decimal,
}

impl CryptoPerpPosition {
    pub fn notional(&self) -> Decimal {
        round_half_up(self.qty.abs() * self.mark_price, CRYPTO_QTY_SCALE).unwrap_or(Decimal::ZERO)
    }

    pub fn unrealized_pnl(&self) -> Decimal {
        round_half_up(
            self.qty * (self.mark_price - self.entry_price),
            CRYPTO_QTY_SCALE,
        )
        .unwrap_or(Decimal::ZERO)
    }

    fn view(&self) -> PositionView {
        let q = decimal_to_qty(self.qty, CRYPTO_QTY_SCALE as u8).unwrap_or(Qty::NONE);
        PositionView {
            symbol: self.symbol,
            total_qty: q,
            sellable_qty: q,
            today_bought_qty: Qty::from_raw(0, CRYPTO_QTY_SCALE as u8),
            frozen_sell_qty: Qty::from_raw(0, CRYPTO_QTY_SCALE as u8),
            avg_cost: usdt_price(self.entry_price),
            last_price: usdt_price(self.mark_price),
            market_value: usdt_money(self.notional()),
            unrealized_pnl: usdt_money(self.unrealized_pnl()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiquidationEvent {
    pub time_ms: i64,
    pub symbol: Symbol,
    pub qty_closed: Decimal,
    pub liquidation_mark_price: Decimal,
    pub liquidation_fee: Decimal,
    pub realized_pnl: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoAccount {
    pub initial_cash: Decimal,
    pub cash: Decimal,
    pub max_leverage: Decimal,
    pub total_fee: Decimal,
    pub total_slippage_cost: Decimal,
    pub total_funding_pnl: Decimal,
    pub realized_pnl: Decimal,
    pub liquidation_count: usize,
    pub spot_positions: BTreeMap<Symbol, CryptoSpotPosition>,
    pub perp_positions: BTreeMap<Symbol, CryptoPerpPosition>,
}

impl CryptoAccount {
    pub fn new(initial_cash: Decimal, max_leverage: u32) -> Result<Self, BacktestError> {
        if initial_cash <= Decimal::ZERO {
            return Err(ledger_error("initial cash must be positive"));
        }
        if max_leverage == 0 {
            return Err(ledger_error("max_leverage must be positive"));
        }
        Ok(Self {
            initial_cash: round_half_up(initial_cash, CRYPTO_QTY_SCALE)?,
            cash: round_half_up(initial_cash, CRYPTO_QTY_SCALE)?,
            max_leverage: Decimal::from(max_leverage),
            total_fee: Decimal::ZERO,
            total_slippage_cost: Decimal::ZERO,
            total_funding_pnl: Decimal::ZERO,
            realized_pnl: Decimal::ZERO,
            liquidation_count: 0,
            spot_positions: BTreeMap::new(),
            perp_positions: BTreeMap::new(),
        })
    }

    pub fn spot_market_value(&self) -> Decimal {
        self.spot_positions
            .values()
            .map(CryptoSpotPosition::market_value)
            .sum()
    }

    pub fn perp_unrealized_pnl(&self) -> Decimal {
        self.perp_positions
            .values()
            .map(CryptoPerpPosition::unrealized_pnl)
            .sum()
    }

    pub fn total_unrealized_pnl(&self) -> Decimal {
        let spot_upnl: Decimal = self
            .spot_positions
            .values()
            .map(CryptoSpotPosition::unrealized_pnl)
            .sum();
        spot_upnl + self.perp_unrealized_pnl()
    }

    pub fn total_equity(&self) -> Decimal {
        self.cash + self.spot_market_value() + self.perp_unrealized_pnl()
    }

    pub fn margin_equity(&self) -> Decimal {
        self.cash + self.perp_unrealized_pnl()
    }

    pub fn initial_margin_used(&self) -> Decimal {
        let notional: Decimal = self
            .perp_positions
            .values()
            .map(CryptoPerpPosition::notional)
            .sum();
        round_half_up(notional / self.max_leverage, CRYPTO_QTY_SCALE).unwrap_or(Decimal::ZERO)
    }

    pub fn available_margin(&self) -> Decimal {
        (self.margin_equity() - self.initial_margin_used()).max(Decimal::ZERO)
    }

    pub fn total_position_notional(&self) -> Decimal {
        let perp: Decimal = self
            .perp_positions
            .values()
            .map(CryptoPerpPosition::notional)
            .sum();
        self.spot_market_value() + perp
    }

    pub fn can_buy_spot(&self, amount: Decimal, fee: Decimal) -> bool {
        let cash_after = self.cash - amount - fee;
        if cash_after < Decimal::ZERO {
            return false;
        }
        let margin_eq_after = cash_after + self.perp_unrealized_pnl();
        margin_eq_after >= self.initial_margin_used()
    }

    pub fn apply_spot_buy(
        &mut self,
        instrument_id: CryptoInstrumentId,
        qty: Decimal,
        price: Decimal,
        fee: Decimal,
        slippage_cost: Decimal,
    ) -> Result<Decimal, BacktestError> {
        let sym = crypto_symbol(instrument_id);
        let value = round_half_up(qty * price, CRYPTO_QTY_SCALE)?;
        if !self.can_buy_spot(value, fee) {
            return Err(ledger_error("insufficient cash or margin for spot buy"));
        }
        let cost = value + fee;
        let entry = self
            .spot_positions
            .entry(sym)
            .or_insert_with(|| CryptoSpotPosition {
                symbol: sym,
                instrument_id,
                qty: Decimal::ZERO,
                avg_cost: Decimal::ZERO,
                total_cost: Decimal::ZERO,
                last_price: price,
            });
        entry.qty += qty;
        entry.total_cost += cost;
        entry.avg_cost = round_half_up(entry.total_cost / entry.qty, CRYPTO_PRICE_SCALE)?;
        entry.last_price = price;
        self.cash -= cost;
        self.total_fee += fee;
        self.total_slippage_cost += slippage_cost;
        Ok(Decimal::ZERO)
    }

    pub fn apply_spot_sell(
        &mut self,
        sym: Symbol,
        qty: Decimal,
        price: Decimal,
        fee: Decimal,
        slippage_cost: Decimal,
    ) -> Result<Decimal, BacktestError> {
        let pos = self
            .spot_positions
            .get_mut(&sym)
            .ok_or_else(|| ledger_error(format!("no spot position for {sym}")))?;
        if qty <= Decimal::ZERO || qty > pos.qty {
            return Err(ledger_error("insufficient spot quantity"));
        }
        let proceeds = round_half_up(qty * price, CRYPTO_QTY_SCALE)? - fee;
        let cost = if qty == pos.qty {
            pos.total_cost
        } else {
            round_half_up(pos.total_cost * qty / pos.qty, CRYPTO_QTY_SCALE)?
        };
        let pnl = proceeds - cost;
        pos.qty -= qty;
        pos.total_cost -= cost;
        pos.last_price = price;
        if pos.qty.is_zero() {
            self.spot_positions.remove(&sym);
        } else {
            pos.avg_cost = round_half_up(pos.total_cost / pos.qty, CRYPTO_PRICE_SCALE)?;
        }
        self.cash += proceeds;
        self.realized_pnl += pnl;
        self.total_fee += fee;
        self.total_slippage_cost += slippage_cost;
        Ok(pnl)
    }

    /// Checks whether applying a signed perp fill (`signed_qty > 0` for buy, `< 0` for sell)
    /// satisfies initial margin requirements. Pure reductions are always permitted.
    pub fn can_fill_perp(
        &self,
        instrument_id: CryptoInstrumentId,
        signed_qty: Decimal,
        price: Decimal,
        mark_price: Decimal,
        fee: Decimal,
    ) -> bool {
        let sym = crypto_symbol(instrument_id);
        let cur_qty = self
            .perp_positions
            .get(&sym)
            .map_or(Decimal::ZERO, |p| p.qty);
        let new_qty = cur_qty + signed_qty;
        // Pure reduction or exact close never triggers an IM rejection.
        if (cur_qty.is_sign_positive() && signed_qty.is_sign_negative() && new_qty >= Decimal::ZERO)
            || (cur_qty.is_sign_negative()
                && signed_qty.is_sign_positive()
                && new_qty <= Decimal::ZERO)
        {
            return true;
        }
        let mut trial = self.clone();
        if trial
            .apply_perp_fill_unchecked(
                instrument_id,
                signed_qty,
                price,
                mark_price,
                fee,
                Decimal::ZERO,
            )
            .is_err()
        {
            return false;
        }
        trial.margin_equity() >= trial.initial_margin_used()
    }

    pub fn apply_perp_fill(
        &mut self,
        instrument_id: CryptoInstrumentId,
        signed_qty: Decimal,
        price: Decimal,
        mark_price: Decimal,
        fee: Decimal,
        slippage_cost: Decimal,
    ) -> Result<Decimal, BacktestError> {
        if !self.can_fill_perp(instrument_id, signed_qty, price, mark_price, fee) {
            return Err(ledger_error("insufficient margin for perp fill"));
        }
        self.apply_perp_fill_unchecked(
            instrument_id,
            signed_qty,
            price,
            mark_price,
            fee,
            slippage_cost,
        )
    }

    fn apply_perp_fill_unchecked(
        &mut self,
        instrument_id: CryptoInstrumentId,
        signed_qty: Decimal,
        price: Decimal,
        mark_price: Decimal,
        fee: Decimal,
        slippage_cost: Decimal,
    ) -> Result<Decimal, BacktestError> {
        if signed_qty.is_zero() {
            return Ok(Decimal::ZERO);
        }
        let sym = crypto_symbol(instrument_id);
        let mut realized = Decimal::ZERO;
        let existing = self.perp_positions.remove(&sym);
        match existing {
            None => {
                self.perp_positions.insert(
                    sym,
                    CryptoPerpPosition {
                        symbol: sym,
                        instrument_id,
                        qty: signed_qty,
                        entry_price: price,
                        mark_price,
                    },
                );
            }
            Some(mut pos) => {
                let same_dir = pos.qty.is_sign_positive() == signed_qty.is_sign_positive();
                if same_dir {
                    let total_abs = pos.qty.abs() + signed_qty.abs();
                    let weighted = pos.qty.abs() * pos.entry_price + signed_qty.abs() * price;
                    pos.entry_price = round_half_up(weighted / total_abs, CRYPTO_PRICE_SCALE)?;
                    pos.qty += signed_qty;
                    pos.mark_price = mark_price;
                    self.perp_positions.insert(sym, pos);
                } else {
                    let closed_abs = pos.qty.abs().min(signed_qty.abs());
                    let closed_signed = if pos.qty.is_sign_positive() {
                        closed_abs
                    } else {
                        -closed_abs
                    };
                    realized =
                        round_half_up(closed_signed * (price - pos.entry_price), CRYPTO_QTY_SCALE)?;
                    let remainder = pos.qty + signed_qty;
                    if !remainder.is_zero() {
                        let flipped = remainder.is_sign_positive() != pos.qty.is_sign_positive();
                        let entry_price = if flipped { price } else { pos.entry_price };
                        self.perp_positions.insert(
                            sym,
                            CryptoPerpPosition {
                                symbol: sym,
                                instrument_id,
                                qty: remainder,
                                entry_price,
                                mark_price,
                            },
                        );
                    }
                }
            }
        }
        self.cash += realized - fee;
        self.realized_pnl += realized - fee;
        self.total_fee += fee;
        self.total_slippage_cost += slippage_cost;
        Ok(realized)
    }

    pub fn settle_funding(
        &mut self,
        sym: Symbol,
        mark_price: Decimal,
        funding_rate: Decimal,
    ) -> Result<Decimal, BacktestError> {
        let Some(pos) = self.perp_positions.get(&sym) else {
            return Ok(Decimal::ZERO);
        };
        if pos.qty.is_zero() {
            return Ok(Decimal::ZERO);
        }
        // Long pays positive funding rate; short receives positive funding rate.
        let delta = round_half_up(-pos.qty * mark_price * funding_rate, CRYPTO_QTY_SCALE)?;
        self.cash += delta;
        self.total_funding_pnl += delta;
        Ok(delta)
    }

    /// Checks whether the worst mark prices within the bar breach maintenance margin,
    /// and if so linearly interpolates exact liquidation mark price(s) from `open_marks`
    /// to `worst_marks`, closes all perpetual positions, charges liquidation fee,
    /// and floors cash at zero.
    pub fn check_and_liquidate(
        &mut self,
        open_marks: &BTreeMap<Symbol, Decimal>,
        worst_marks: &BTreeMap<Symbol, Decimal>,
        mmr: Decimal,
        liq_fee_rate: Decimal,
        time_ms: i64,
    ) -> Result<Vec<LiquidationEvent>, BacktestError> {
        if self.perp_positions.is_empty() {
            return Ok(Vec::new());
        }
        let equity_at = |marks: &BTreeMap<Symbol, Decimal>| -> (Decimal, Decimal) {
            let mut upnl = Decimal::ZERO;
            let mut mm = Decimal::ZERO;
            for (&sym, pos) in &self.perp_positions {
                let p = marks.get(&sym).copied().unwrap_or(pos.mark_price);
                upnl += pos.qty * (p - pos.entry_price);
                mm += mmr * pos.qty.abs() * p;
            }
            (self.cash + upnl, mm)
        };
        let (eq_worst, mm_worst) = equity_at(worst_marks);
        if eq_worst > mm_worst {
            return Ok(Vec::new());
        }
        let (eq_open, mm_open) = equity_at(open_marks);
        let gap_open = eq_open - mm_open;
        let gap_worst = eq_worst - mm_worst;
        let alpha = if gap_open <= Decimal::ZERO || gap_open == gap_worst {
            Decimal::ZERO
        } else {
            (gap_open / (gap_open - gap_worst))
                .max(Decimal::ZERO)
                .min(Decimal::ONE)
        };
        let symbols: Vec<_> = self.perp_positions.keys().copied().collect();
        let mut events = Vec::with_capacity(symbols.len());
        for sym in symbols {
            let pos = self
                .perp_positions
                .remove(&sym)
                .expect("symbol from perp_positions");
            let p_open = open_marks.get(&sym).copied().unwrap_or(pos.mark_price);
            let p_worst = worst_marks.get(&sym).copied().unwrap_or(pos.mark_price);
            let liq_px = round_half_up(p_open + alpha * (p_worst - p_open), CRYPTO_PRICE_SCALE)?;
            let pnl = round_half_up(pos.qty * (liq_px - pos.entry_price), CRYPTO_QTY_SCALE)?;
            let liq_fee = round_half_up(pos.qty.abs() * liq_px * liq_fee_rate, CRYPTO_QTY_SCALE)?;
            self.cash += pnl - liq_fee;
            self.realized_pnl += pnl - liq_fee;
            self.total_fee += liq_fee;
            events.push(LiquidationEvent {
                time_ms,
                symbol: sym,
                qty_closed: pos.qty,
                liquidation_mark_price: liq_px,
                liquidation_fee: liq_fee,
                realized_pnl: pnl,
            });
        }
        if self.cash < Decimal::ZERO {
            self.cash = Decimal::ZERO;
        }
        self.liquidation_count += 1;
        Ok(events)
    }

    pub fn account_view(&self) -> AccountView {
        let eq = self.total_equity();
        let notional = self.total_position_notional();
        let eff_lev_bps = if eq > Decimal::ZERO {
            let scaled =
                round_half_up(notional * Decimal::from(10_000) / eq, 0).unwrap_or(Decimal::ZERO);
            scaled.mantissa().clamp(i64::MIN as i128, i64::MAX as i128) as i64
        } else {
            0
        };
        AccountView {
            initial_cash: usdt_money(self.initial_cash),
            available_cash: usdt_money(self.cash),
            frozen_cash: Money::zero(Currency::Usdt, 4),
            market_value: usdt_money(self.spot_market_value()),
            total_equity: usdt_money(eq),
            realized_pnl: usdt_money(self.realized_pnl),
            unrealized_pnl: usdt_money(self.total_unrealized_pnl()),
            margin_used: usdt_money(self.initial_margin_used()),
            available_margin: usdt_money(self.available_margin()),
            effective_leverage_bps: eff_lev_bps,
            cumulative_funding: usdt_money(self.total_funding_pnl),
        }
    }

    pub fn position_views(&self) -> Vec<PositionView> {
        let mut views: Vec<_> = self
            .spot_positions
            .values()
            .map(CryptoSpotPosition::view)
            .chain(self.perp_positions.values().map(CryptoPerpPosition::view))
            .collect();
        views.sort_by_key(|p| p.symbol);
        views
    }
}
