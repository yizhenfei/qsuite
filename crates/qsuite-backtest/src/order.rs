use qsuite_core::TradeDate;
use qsuite_strategy_sdk::{
    FillView, LogLevel, MONEY_NONE, Money, OrderId, OrderKind, OrderRequest, OrderStatus,
    OrderType, OrderView, PRICE_NONE, Price, Qty, RejectReason, Side, Symbol, TradingPhase,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{date_int, sdk_raw};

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
    pub order_qty: Qty,
    pub filled_qty: Qty,
    pub avg_fill_price: Option<Decimal>,
    pub status: OrderStatus,
    pub reject_reason: RejectReason,
    pub tag: String,
}

impl OrderRecord {
    pub fn to_view(&self) -> OrderView {
        let tag = OrderRequest::new(self.symbol, self.side, self.order_qty, OrderType::Market)
            .with_tag(&self.tag);
        OrderView {
            order_id: self.order_id,
            symbol: self.symbol,
            side: self.side,
            order_kind: self.order_kind,
            limit_price: price_view(self.limit_price),
            order_qty: self.order_qty,
            filled_qty: self.filled_qty,
            avg_fill_price: price_view(self.avg_fill_price),
            status: self.status,
            reject_reason: self.reject_reason as u8,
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
    pub qty: Qty,
    pub price: Decimal,
    pub amount: Decimal,
    pub commission: Decimal,
    pub stamp_duty: Decimal,
    pub transfer_fee: Decimal,
    pub slippage_cost: Decimal,
}

impl FillRecord {
    pub fn to_view(&self) -> FillView {
        let money = |value| Money(sdk_raw(value).unwrap_or(MONEY_NONE));
        FillView {
            order_id: self.order_id,
            trade_date: date_int(self.trade_date),
            symbol: self.symbol,
            side: self.side,
            qty: self.qty,
            price: price_view(Some(self.price)),
            amount: money(self.amount),
            commission: money(self.commission),
            stamp_duty: money(self.stamp_duty),
            transfer_fee: money(self.transfer_fee),
        }
    }
}

fn price_view(value: Option<Decimal>) -> Price {
    Price(
        value
            .and_then(|value| sdk_raw(value).ok())
            .unwrap_or(PRICE_NONE),
    )
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DailyEquityRow {
    #[serde(with = "crate::metrics::iso_date")]
    pub trade_date: TradeDate,
    #[serde(with = "crate::metrics::exact_decimal")]
    pub cash: Decimal,
    #[serde(with = "crate::metrics::exact_decimal")]
    pub market_value: Decimal,
    #[serde(with = "crate::metrics::exact_decimal")]
    pub total_equity: Decimal,
    pub daily_return: Option<f64>,
    #[serde(serialize_with = "serialize_optional_decimal")]
    pub benchmark_close: Option<Decimal>,
    pub benchmark_nav: Option<f64>,
    pub drawdown: f64,
    pub position_count: usize,
    #[serde(with = "crate::metrics::exact_decimal")]
    pub turnover_amount: Decimal,
}

fn serialize_optional_decimal<S: serde::Serializer>(
    value: &Option<Decimal>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    value.map(|value| value.to_string()).serialize(serializer)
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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectStats {
    pub not_listed_or_delisted: usize,
    pub suspended: usize,
    pub invalid_lot_size: usize,
    pub insufficient_sellable_qty: usize,
    pub insufficient_cash: usize,
    pub limit_up_blocked: usize,
    pub limit_down_blocked: usize,
    pub price_out_of_limit: usize,
    pub zero_volume: usize,
    pub invalid_phase: usize,
    pub total_rejected: usize,
    pub partial_fill_count: usize,
}

impl RejectStats {
    pub fn count(&self, reason: RejectReason) -> usize {
        let mut stats = self.clone();
        stats.counter(reason).map_or(0, |count| *count)
    }

    pub fn breakdown(&self) -> impl Iterator<Item = (RejectReason, usize)> + '_ {
        (1..=RejectReason::InvalidPhase as u8)
            .filter_map(RejectReason::from_u8)
            .map(|reason| (reason, self.count(reason)))
    }

    pub(crate) fn record(&mut self, order: &OrderRecord) {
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
        })
    }
}
