pub use qsuite_backtest_types::{DailyEquityRow, RejectStats};
use qsuite_core::TradeDate;
use qsuite_strategy_sdk::{
    FillView, LiquidityRole, LogLevel, Money, OrderId, OrderKind, OrderRequest, OrderStatus,
    OrderType, OrderView, PositionEffect, PositionSide, Price, Qty, RejectReason, Side, Symbol,
    TradingPhase,
};
use rust_decimal::Decimal;

use crate::{cny_money, cny_price, date_int, date_time_ms};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderRecord {
    pub order_id: OrderId,
    pub submitted_date: TradeDate,
    pub submitted_phase: TradingPhase,
    pub target_date: Option<TradeDate>,
    pub symbol: Symbol,
    pub side: Side,
    pub order_kind: OrderKind,
    pub limit_price: Option<Decimal>,
    pub order_qty: i64,
    pub filled_qty: i64,
    pub avg_fill_price: Option<Decimal>,
    pub status: OrderStatus,
    pub reject_reason: RejectReason,
    pub subportfolio_index: u8,
    pub position_side: PositionSide,
    pub position_effect: PositionEffect,
    pub tag: String,
}

impl OrderRecord {
    pub fn to_view(&self) -> OrderView {
        let tag = OrderRequest::new(
            self.symbol,
            self.side,
            Qty::shares(self.order_qty),
            OrderType::Market,
        )
        .with_tag(&self.tag);
        OrderView {
            order_id: self.order_id,
            symbol: self.symbol,
            side: self.side,
            order_kind: self.order_kind,
            limit_price: price_view(self.limit_price),
            order_qty: Qty::shares(self.order_qty),
            filled_qty: Qty::shares(self.filled_qty),
            avg_fill_price: price_view(self.avg_fill_price),
            status: self.status,
            reject_reason: self.reject_reason as u8,
            reduce_only: false,
            post_only: false,
            subportfolio_index: self.subportfolio_index,
            position_side: self.position_side,
            position_effect: self.position_effect,
            tag: tag.tag,
            tag_len: tag.tag_len,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillRecord {
    pub order_id: OrderId,
    pub trade_date: TradeDate,
    pub symbol: Symbol,
    pub side: Side,
    pub qty: i64,
    pub price: Decimal,
    pub amount: Decimal,
    pub commission: Decimal,
    pub stamp_duty: Decimal,
    pub transfer_fee: Decimal,
    pub slippage_cost: Decimal,
    pub realized_pnl: Option<Decimal>,
}

impl FillRecord {
    pub fn to_view(&self) -> FillView {
        FillView {
            order_id: self.order_id,
            trade_date: date_int(self.trade_date),
            time_ms: date_time_ms(self.trade_date),
            symbol: self.symbol,
            side: self.side,
            qty: Qty::shares(self.qty),
            price: price_view(Some(self.price)),
            amount: cny_money(self.amount),
            commission: cny_money(self.commission),
            stamp_duty: cny_money(self.stamp_duty),
            transfer_fee: cny_money(self.transfer_fee),
            liquidity_role: LiquidityRole::Unknown,
            realized_pnl: self.realized_pnl.map_or(Money::NONE, cny_money),
        }
    }
}

fn price_view(value: Option<Decimal>) -> Price {
    value.map_or(Price::NONE, cny_price)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrategyLogEntry {
    pub trade_date: TradeDate,
    pub phase: TradingPhase,
    pub level: LogLevel,
    pub message: String,
}

impl StrategyLogEntry {
    pub fn format_line(&self) -> String {
        let level = match self.level {
            LogLevel::Debug => "DEBUG",
            LogLevel::Info => "INFO",
            LogLevel::Warn => "WARN",
            LogLevel::Error => "ERROR",
        };
        format!(
            "[{} {:?} {level}] {}",
            self.trade_date, self.phase, self.message
        )
    }
}

pub trait RejectStatsExt {
    fn count(&self, reason: RejectReason) -> usize;
    fn breakdown(&self) -> impl Iterator<Item = (RejectReason, usize)> + '_;
}
impl RejectStatsExt for RejectStats {
    fn count(&self, reason: RejectReason) -> usize {
        let mut stats = self.clone();
        stats.counter(reason).map_or(0, |count| *count)
    }

    fn breakdown(&self) -> impl Iterator<Item = (RejectReason, usize)> + '_ {
        (1..=RejectReason::SubPortfolioMismatch as u8)
            .filter_map(RejectReason::from_u8)
            .map(|reason| (reason, self.count(reason)))
    }
}
pub(crate) trait RejectCounters {
    fn record(&mut self, order: &OrderRecord);
    fn counter(&mut self, reason: RejectReason) -> Option<&mut usize>;
}
impl RejectCounters for RejectStats {
    fn record(&mut self, order: &OrderRecord) {
        match order.status {
            OrderStatus::Rejected => {
                if let Some(count) = self.counter(order.reject_reason) {
                    *count += 1;
                }
                self.total_rejected += 1;
            }
            OrderStatus::PartiallyFilled => self.partial_fill_count += 1,
            _ => {}
        }
    }

    fn counter(&mut self, reason: RejectReason) -> Option<&mut usize> {
        Some(match reason {
            RejectReason::None => return None,
            RejectReason::NotListedOrDelisted => &mut self.not_listed_or_delisted,
            RejectReason::Suspended => &mut self.suspended,
            RejectReason::InvalidLotSize => &mut self.invalid_lot_size,
            RejectReason::InsufficientSellableQty => &mut self.insufficient_sellable_qty,
            RejectReason::InsufficientCash => &mut self.insufficient_cash,
            RejectReason::LimitUpBlocked => &mut self.limit_up_blocked,
            RejectReason::LimitDownBlocked => &mut self.limit_down_blocked,
            RejectReason::PriceOutOfLimit => &mut self.price_out_of_limit,
            RejectReason::ZeroVolume => &mut self.zero_volume,
            RejectReason::InvalidPhase => &mut self.invalid_phase,
            RejectReason::CurrencyMismatch => &mut self.currency_mismatch,
            RejectReason::ReduceOnlyRejected => &mut self.reduce_only_rejected,
            RejectReason::PostOnlyRejected => &mut self.post_only_rejected,
            RejectReason::InsufficientMargin => &mut self.insufficient_margin,
            RejectReason::SubPortfolioMismatch => &mut self.subportfolio_mismatch,
        })
    }
}
