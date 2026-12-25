use std::collections::BTreeMap;

use qsuite_core::{
    BarInterval, BarTime, CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, CryptoFundingRate, CryptoInstrument,
    CryptoInstrumentId, CryptoKline, CryptoMarkIndexKline, CryptoOiMetrics, CryptoProductKind,
    CryptoTradeStatus, DAY_MS, round_half_up, to_scaled_i64,
};
use qsuite_store::CryptoDataStore;
use qsuite_strategy_sdk::{
    BarIntervalView, BarView, Board, CryptoQuoteView, Currency, DATE_NONE, DateInt, Exchange,
    FeeType, HistoryBar, Money, Price, Qty, RATE_NONE, RiskStatus, SecurityFilter,
    SecurityInfoView, SecurityType, SettlementCycle, Symbol, TradeStatus, TradingPhase,
};
use rust_decimal::Decimal;

use crate::{
    BacktestError,
    crypto::{CryptoBacktestConfig, crypto_symbol},
    decimal_to_qty, usdt_money, usdt_price,
};

fn interval_view(interval: BarInterval) -> BarIntervalView {
    match interval {
        BarInterval::M1 => BarIntervalView::M1,
        BarInterval::M15 => BarIntervalView::M15,
        BarInterval::H1 => BarIntervalView::H1,
        BarInterval::H4 => BarIntervalView::H4,
        BarInterval::D1 => BarIntervalView::D1,
        BarInterval::M5 => unreachable!("validated at CryptoBacktestConfig::validate"),
    }
}

fn bar_date(time_ms: i64) -> DateInt {
    DateInt(i32::try_from(time_ms.div_euclid(DAY_MS)).unwrap_or(0))
}

fn year_range_for(start_ms: i64, end_ms: i64) -> (i32, i32) {
    let y0 = BarTime::from_millis(start_ms).year_utc().unwrap_or(2017);
    let y1 = BarTime::from_millis(end_ms).year_utc().unwrap_or(2030);
    (y0, y1)
}

pub(crate) struct CryptoLegData {
    pub info: CryptoInstrument,
    pub security_view: SecurityInfoView,
    pub klines: Vec<CryptoKline>,
    pub history: Vec<HistoryBar>,
    pub mark_index: BTreeMap<i64, CryptoMarkIndexKline>,
    pub funding: Vec<CryptoFundingRate>,
    pub oi: Vec<CryptoOiMetrics>,
    pub intrabar_1m: BTreeMap<i64, CryptoKline>,
    pub intrabar_mark_1m: BTreeMap<i64, CryptoMarkIndexKline>,
}

impl CryptoLegData {
    pub fn bar_index(&self, time_ms: i64) -> Option<usize> {
        self.klines
            .binary_search_by_key(&time_ms, |b| b.open_time_ms)
            .ok()
    }

    pub fn raw_bar_on(&self, time_ms: i64) -> Option<&CryptoKline> {
        self.bar_index(time_ms).map(|i| &self.klines[i])
    }

    pub fn last_known_close(&self, time_ms: i64) -> Option<Decimal> {
        let idx = self
            .klines
            .partition_point(|b| b.open_time_ms <= time_ms)
            .checked_sub(1)?;
        Some(self.klines[idx].close)
    }

    pub fn mark_ohlc_on(&self, time_ms: i64) -> Option<(Decimal, Decimal, Decimal, Decimal)> {
        if let Some(m) = self.mark_index.get(&time_ms) {
            return Some((m.mark_open, m.mark_high, m.mark_low, m.mark_close));
        }
        let k = self.raw_bar_on(time_ms)?;
        Some((k.open, k.high, k.low, k.close))
    }

    pub fn last_known_mark_close(&self, time_ms: i64) -> Option<Decimal> {
        if let Some(m) = self.mark_index.range(..=time_ms).next_back() {
            return Some(m.1.mark_close);
        }
        self.last_known_close(time_ms)
    }

    pub fn funding_at(&self, time_ms: i64) -> Option<&CryptoFundingRate> {
        self.funding
            .binary_search_by_key(&time_ms, |f| f.funding_time_ms)
            .ok()
            .map(|i| &self.funding[i])
    }

    pub fn funding_in(
        &self,
        start_exclusive_ms: i64,
        end_inclusive_ms: i64,
    ) -> &[CryptoFundingRate] {
        let lo = self
            .funding
            .partition_point(|f| f.funding_time_ms <= start_exclusive_ms);
        let hi = self
            .funding
            .partition_point(|f| f.funding_time_ms <= end_inclusive_ms);
        &self.funding[lo..hi]
    }
}

pub struct CryptoMarketView {
    pub interval: BarInterval,
    pub times: Vec<i64>,
    pub day: usize,
    pub phase: TradingPhase,
    pub(crate) legs: BTreeMap<Symbol, CryptoLegData>,
    pub(crate) latest_time_ms: i64,
    cached_symbols: Vec<Symbol>,
    cached_spot_symbols: Vec<Symbol>,
    cached_perp_symbols: Vec<Symbol>,
    cached_bars: Vec<BarView>,
    cached_spot_bars: Vec<BarView>,
    cached_perp_bars: Vec<BarView>,
}

impl CryptoMarketView {
    pub fn load(
        store: &CryptoDataStore,
        config: &CryptoBacktestConfig,
    ) -> Result<Self, BacktestError> {
        config.validate()?;
        let manifest = store.read_manifest()?;
        let instruments = store.read_instruments(&manifest)?;
        if instruments.is_empty() {
            return Err(BacktestError::EmptyTradingRange);
        }
        let step = config.interval.millis();
        let grid_start = config.start_time_ms.div_euclid(step) * step;
        let grid_end = config.end_time_ms.div_euclid(step) * step;
        if grid_start > grid_end {
            return Err(BacktestError::EmptyTradingRange);
        }
        let mut times = Vec::new();
        let mut t = grid_start;
        while t <= grid_end {
            times.push(t);
            t += step;
        }
        let history_start = grid_start.saturating_sub(config.lookback_bars as i64 * step);
        let years = year_range_for(history_start, grid_end + step);

        let all_klines = store.read_klines(&manifest, config.interval, Some(years))?;
        let all_marks = store.read_mark_index(&manifest, config.interval, Some(years))?;
        let all_funding = store.read_funding_rates(&manifest)?;
        let all_oi = store.read_oi_metrics(&manifest, config.interval, Some(years))?;

        let (k1m, m1m) = if config.intrabar_1m && config.interval != BarInterval::M1 {
            let y1 = year_range_for(grid_start, grid_end + step);
            (
                store.read_klines(&manifest, BarInterval::M1, Some(y1))?,
                store.read_mark_index(&manifest, BarInterval::M1, Some(y1))?,
            )
        } else {
            (Vec::new(), Vec::new())
        };

        let mut legs = BTreeMap::new();
        for info in instruments {
            let sym = crypto_symbol(info.instrument_id);
            let is_perp = info.product_kind == CryptoProductKind::UsdtPerp;
            let security_view = SecurityInfoView {
                symbol: sym,
                security_type: if is_perp {
                    SecurityType::CryptoPerp
                } else {
                    SecurityType::CryptoSpot
                },
                exchange: Exchange::Binance,
                board: if is_perp {
                    Board::CryptoPerp
                } else {
                    Board::CryptoSpot
                },
                quote_currency: Currency::Usdt,
                list_date: bar_date(info.list_time_ms),
                delist_date: info.delist_time_ms.map_or(DateInt(DATE_NONE), bar_date),
                tick_size: usdt_price(info.tick_size),
                min_order_qty: decimal_to_qty(info.min_order_qty, CRYPTO_QTY_SCALE as u8)
                    .unwrap_or(Qty::from_raw(1, CRYPTO_QTY_SCALE as u8)),
                order_qty_step: decimal_to_qty(info.order_qty_step, CRYPTO_QTY_SCALE as u8)
                    .unwrap_or(Qty::from_raw(1, CRYPTO_QTY_SCALE as u8)),
                settlement_cycle: SettlementCycle::T0,
                fee_type: if is_perp {
                    FeeType::CryptoPerp
                } else {
                    FeeType::CryptoSpot
                },
            };
            legs.insert(
                sym,
                CryptoLegData {
                    info,
                    security_view,
                    klines: Vec::new(),
                    history: Vec::new(),
                    mark_index: BTreeMap::new(),
                    funding: Vec::new(),
                    oi: Vec::new(),
                    intrabar_1m: BTreeMap::new(),
                    intrabar_mark_1m: BTreeMap::new(),
                },
            );
        }

        for k in all_klines {
            if k.open_time_ms < history_start || k.open_time_ms > grid_end {
                continue;
            }
            let sym = crypto_symbol(k.instrument_id);
            if let Some(leg) = legs.get_mut(&sym) {
                leg.klines.push(k);
            }
        }
        for m in all_marks {
            if m.open_time_ms < history_start || m.open_time_ms > grid_end {
                continue;
            }
            let sym = crypto_symbol(m.instrument_id);
            if let Some(leg) = legs.get_mut(&sym) {
                leg.mark_index.insert(m.open_time_ms, m);
            }
        }
        for f in all_funding {
            let sym = crypto_symbol(f.instrument_id);
            if let Some(leg) = legs.get_mut(&sym) {
                leg.funding.push(f);
            }
        }
        for o in all_oi {
            if o.sample_time_ms < history_start || o.sample_time_ms > grid_end {
                continue;
            }
            let sym = crypto_symbol(o.instrument_id);
            if let Some(leg) = legs.get_mut(&sym) {
                leg.oi.push(o);
            }
        }
        for k in k1m {
            if k.open_time_ms < grid_start || k.open_time_ms >= grid_end + step {
                continue;
            }
            let sym = crypto_symbol(k.instrument_id);
            if let Some(leg) = legs.get_mut(&sym) {
                leg.intrabar_1m.insert(k.open_time_ms, k);
            }
        }
        for m in m1m {
            if m.open_time_ms < grid_start || m.open_time_ms >= grid_end + step {
                continue;
            }
            let sym = crypto_symbol(m.instrument_id);
            if let Some(leg) = legs.get_mut(&sym) {
                leg.intrabar_mark_1m.insert(m.open_time_ms, m);
            }
        }

        let mut latest_time_ms = grid_start;
        for leg in legs.values_mut() {
            leg.klines.sort_by_key(|k| k.open_time_ms);
            leg.funding.sort_by_key(|f| f.funding_time_ms);
            leg.oi.sort_by_key(|o| o.sample_time_ms);
            if let Some(last) = leg.klines.last() {
                latest_time_ms = latest_time_ms.max(last.open_time_ms);
            }
            let mut prev_close = Decimal::ZERO;
            for k in &leg.klines {
                let pc = if prev_close.is_zero() {
                    k.open
                } else {
                    prev_close
                };
                prev_close = k.close;
                leg.history.push(HistoryBar {
                    trade_date: bar_date(k.open_time_ms),
                    time_ms: k.open_time_ms,
                    pre_close: usdt_price(pc),
                    open: usdt_price(k.open),
                    high: usdt_price(k.high),
                    low: usdt_price(k.low),
                    close: usdt_price(k.close),
                    volume: decimal_to_qty(k.volume, CRYPTO_QTY_SCALE as u8).unwrap_or(Qty::NONE),
                    amount: usdt_money(k.quote_amount),
                    trade_status: match k.trade_status {
                        CryptoTradeStatus::Trading => TradeStatus::Trading,
                        CryptoTradeStatus::Halted => TradeStatus::Halted,
                    },
                    unit_nav: Price::NONE,
                });
            }
        }

        let cached_symbols: Vec<_> = legs.keys().copied().collect();
        let cached_spot_symbols: Vec<_> = legs
            .iter()
            .filter(|(_, l)| l.info.product_kind == CryptoProductKind::Spot)
            .map(|(&s, _)| s)
            .collect();
        let cached_perp_symbols: Vec<_> = legs
            .iter()
            .filter(|(_, l)| l.info.product_kind == CryptoProductKind::UsdtPerp)
            .map(|(&s, _)| s)
            .collect();
        Ok(Self {
            interval: config.interval,
            times,
            day: 0,
            phase: TradingPhase::Init,
            legs,
            latest_time_ms,
            cached_symbols,
            cached_spot_symbols,
            cached_perp_symbols,
            cached_bars: Vec::new(),
            cached_spot_bars: Vec::new(),
            cached_perp_bars: Vec::new(),
        })
    }

    pub fn current_time_ms(&self) -> i64 {
        self.times[self.day]
    }

    pub fn bar_interval(&self) -> BarIntervalView {
        interval_view(self.interval)
    }

    pub fn set_phase(&mut self, day: usize, phase: TradingPhase) {
        self.day = day;
        self.phase = phase;
        self.cached_bars.clear();
        self.cached_spot_bars.clear();
        self.cached_perp_bars.clear();
        for &sym in &self.cached_symbols {
            if let Some(bar) = self.bar(sym) {
                self.cached_bars.push(bar);
                match self.legs[&sym].info.product_kind {
                    CryptoProductKind::Spot => self.cached_spot_bars.push(bar),
                    CryptoProductKind::UsdtPerp => self.cached_perp_bars.push(bar),
                }
            }
        }
    }

    pub fn security_info(&self, sym: Symbol) -> Option<SecurityInfoView> {
        self.legs.get(&sym).map(|l| l.security_view)
    }

    pub fn all_securities(&self, filter: &SecurityFilter) -> &[Symbol] {
        if filter.ownership_mask != 0 {
            return &[];
        }
        let spot = filter.security_type_mask & SecurityType::CryptoSpot as u8 != 0;
        let perp = filter.security_type_mask & SecurityType::CryptoPerp as u8 != 0;
        match (spot, perp) {
            (true, true) => &self.cached_symbols,
            (true, false) => &self.cached_spot_symbols,
            (false, true) => &self.cached_perp_symbols,
            (false, false) => &[],
        }
    }

    pub fn bar(&self, sym: Symbol) -> Option<BarView> {
        let include_close = matches!(
            self.phase,
            TradingPhase::OnBarClose | TradingPhase::AfterTrading
        );
        let hide_open = matches!(self.phase, TradingPhase::BeforeTrading | TradingPhase::Init);
        if self.phase == TradingPhase::Init {
            return None;
        }
        let leg = self.legs.get(&sym)?;
        let time_ms = self.current_time_ms();
        let idx = leg.bar_index(time_ms)?;
        let h = &leg.history[idx];
        Some(BarView {
            symbol: sym,
            trade_date: h.trade_date,
            time_ms,
            pre_close: h.pre_close,
            open: if hide_open { Price::NONE } else { h.open },
            high: if include_close { h.high } else { Price::NONE },
            low: if include_close { h.low } else { Price::NONE },
            close: if include_close { h.close } else { Price::NONE },
            volume: if include_close { h.volume } else { Qty::NONE },
            amount: if include_close { h.amount } else { Money::NONE },
            trade_status: h.trade_status,
            risk_status: RiskStatus::Normal,
            has_price_limit: false,
            limit_up: Price::NONE,
            limit_down: Price::NONE,
            unit_nav: Price::NONE,
        })
    }

    pub fn all_bars(&self, filter: &SecurityFilter) -> &[BarView] {
        if filter.ownership_mask != 0 {
            return &[];
        }
        let spot = filter.security_type_mask & SecurityType::CryptoSpot as u8 != 0;
        let perp = filter.security_type_mask & SecurityType::CryptoPerp as u8 != 0;
        match (spot, perp) {
            (true, true) => &self.cached_bars,
            (true, false) => &self.cached_spot_bars,
            (false, true) => &self.cached_perp_bars,
            (false, false) => &[],
        }
    }

    pub fn history(&self, sym: Symbol, count: usize) -> &[HistoryBar] {
        let Some(leg) = self.legs.get(&sym) else {
            return &[];
        };
        let include_today = matches!(
            self.phase,
            TradingPhase::OnBarClose | TradingPhase::AfterTrading | TradingPhase::Finish
        );
        if self.phase == TradingPhase::Init {
            return &[];
        }
        let t = self.current_time_ms();
        let end = leg
            .klines
            .partition_point(|k| k.open_time_ms < t || (include_today && k.open_time_ms == t));
        let start = end.saturating_sub(count);
        &leg.history[start..end]
    }

    pub fn crypto_quote(&self, sym: Symbol) -> Option<CryptoQuoteView> {
        let leg = self.legs.get(&sym)?;
        if leg.info.product_kind != CryptoProductKind::UsdtPerp {
            return None;
        }
        let t = self.current_time_ms();
        let use_close = matches!(
            self.phase,
            TradingPhase::OnBarClose | TradingPhase::AfterTrading | TradingPhase::Finish
        );
        let (mark_px, index_px) = if let Some(m) = leg.mark_index.get(&t) {
            if use_close {
                (m.mark_close, m.index_close)
            } else {
                (m.mark_open, m.index_open)
            }
        } else {
            let k = leg.raw_bar_on(t)?;
            (if use_close { k.close } else { k.open }, None)
        };
        // Strict zero-lookahead: only funding/OI events with timestamp <= current_time_ms (or < t+step at close).
        let cutoff = if use_close {
            t + self.interval.millis() - 1
        } else {
            t
        };
        let funding_1e8 = leg
            .funding
            .partition_point(|f| f.funding_time_ms <= cutoff)
            .checked_sub(1)
            .and_then(|i| to_scaled_i64(leg.funding[i].funding_rate, CRYPTO_RATE_SCALE).ok())
            .unwrap_or(RATE_NONE);
        let oi_qty = leg
            .oi
            .partition_point(|o| o.sample_time_ms <= cutoff)
            .checked_sub(1)
            .and_then(|i| decimal_to_qty(leg.oi[i].open_interest, CRYPTO_QTY_SCALE as u8).ok())
            .unwrap_or(Qty::NONE);
        Some(CryptoQuoteView {
            symbol: sym,
            time_ms: t,
            mark_price: usdt_price(mark_px),
            index_price: index_px.map_or(Price::NONE, usdt_price),
            funding_rate_1e8: funding_1e8,
            open_interest: oi_qty,
        })
    }

    pub fn benchmark_value_on(&self, id: CryptoInstrumentId, time_ms: i64) -> Option<Decimal> {
        let sym = crypto_symbol(id);
        self.legs.get(&sym)?.last_known_close(time_ms)
    }

    pub(crate) fn slipped_price(base: Decimal, bps: Decimal, is_buy: bool) -> Decimal {
        if bps.is_zero() {
            return base;
        }
        let mult = if is_buy {
            Decimal::ONE + bps / Decimal::from(10_000)
        } else {
            Decimal::ONE - bps / Decimal::from(10_000)
        };
        round_half_up(base * mult, qsuite_core::CRYPTO_PRICE_SCALE).unwrap_or(base)
    }
}
