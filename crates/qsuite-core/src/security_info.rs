use crate::{
    Board, CoreError, Decimal, Exchange, FeeType, PRICE_SCALE, SecurityId, SecurityType,
    SettlementCycle, TradeDate,
};

pub const STOCK_TICK_SIZE_RAW: i64 = 100;
pub const ETF_TICK_SIZE_RAW: i64 = 10;
pub const MAIN_MIN_ORDER_QTY: i32 = 100;
pub const MAIN_ORDER_QTY_STEP: i32 = 100;
pub const STAR_MIN_ORDER_QTY: i32 = 200;
pub const STAR_ORDER_QTY_STEP: i32 = 1;
pub const ETF_MIN_ORDER_QTY: i32 = 100;
pub const ETF_ORDER_QTY_STEP: i32 = 100;
const BOARD_PREFIX_LEN: usize = 3;

pub fn stock_tick_size() -> Decimal {
    Decimal::new(STOCK_TICK_SIZE_RAW, PRICE_SCALE)
}

pub fn etf_tick_size() -> Decimal {
    Decimal::new(ETF_TICK_SIZE_RAW, PRICE_SCALE)
}

pub fn infer_stock_board(id: SecurityId) -> Result<Board, CoreError> {
    match (id.exchange(), &id.code()[..BOARD_PREFIX_LEN]) {
        (Exchange::Sse, "688" | "689") => Ok(Board::Star),
        (Exchange::Sse, "600" | "601" | "603" | "605") => Ok(Board::Main),
        (Exchange::Szse, "300" | "301" | "302") => Ok(Board::ChiNext),
        (Exchange::Szse, "000" | "001" | "002" | "003" | "004") => Ok(Board::Main),
        _ => Err(CoreError::InvalidSecurityInfo(format!(
            "unknown stock board for {id}"
        ))),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityInfo {
    pub security_id: SecurityId,
    pub security_type: SecurityType,
    pub exchange: Exchange,
    pub board: Board,
    pub display_name: String,
    pub list_date: TradeDate,
    pub delist_date: Option<TradeDate>,
    pub tick_size: Option<Decimal>,
    pub min_order_qty: Option<i32>,
    pub order_qty_step: Option<i32>,
    pub settlement_cycle: Option<SettlementCycle>,
    pub fee_type: Option<FeeType>,
}

fn stock_quantities(id: SecurityId, board: Board) -> Result<(i32, i32), CoreError> {
    match (id.exchange(), board) {
        (_, Board::Main) | (Exchange::Szse, Board::ChiNext) => {
            Ok((MAIN_MIN_ORDER_QTY, MAIN_ORDER_QTY_STEP))
        }
        (Exchange::Sse, Board::Star) => Ok((STAR_MIN_ORDER_QTY, STAR_ORDER_QTY_STEP)),
        _ => Err(CoreError::InvalidSecurityInfo(format!(
            "invalid stock board {board} for {id}"
        ))),
    }
}

impl SecurityInfo {
    pub fn stock(
        security_id: SecurityId,
        board: Board,
        display_name: impl Into<String>,
        list_date: TradeDate,
        delist_date: Option<TradeDate>,
    ) -> Result<Self, CoreError> {
        let (min, step) = stock_quantities(security_id, board)?;
        Self {
            security_id,
            security_type: SecurityType::Stock,
            exchange: security_id.exchange(),
            board,
            display_name: display_name.into(),
            list_date,
            delist_date,
            tick_size: Some(stock_tick_size()),
            min_order_qty: Some(min),
            order_qty_step: Some(step),
            settlement_cycle: Some(SettlementCycle::TPlus1),
            fee_type: Some(FeeType::Stock),
        }
        .validated()
    }

    pub fn etf(
        security_id: SecurityId,
        display_name: impl Into<String>,
        list_date: TradeDate,
        delist_date: Option<TradeDate>,
        settlement_cycle: SettlementCycle,
    ) -> Result<Self, CoreError> {
        Self::etf_with_fee_type(
            security_id,
            display_name,
            list_date,
            delist_date,
            settlement_cycle,
            FeeType::Etf,
        )
    }

    pub fn etf_with_fee_type(
        security_id: SecurityId,
        display_name: impl Into<String>,
        list_date: TradeDate,
        delist_date: Option<TradeDate>,
        settlement_cycle: SettlementCycle,
        fee_type: FeeType,
    ) -> Result<Self, CoreError> {
        Self {
            security_id,
            security_type: SecurityType::Etf,
            exchange: security_id.exchange(),
            board: Board::Etf,
            display_name: display_name.into(),
            list_date,
            delist_date,
            tick_size: Some(etf_tick_size()),
            min_order_qty: Some(ETF_MIN_ORDER_QTY),
            order_qty_step: Some(ETF_ORDER_QTY_STEP),
            settlement_cycle: Some(settlement_cycle),
            fee_type: Some(fee_type),
        }
        .validated()
    }

    pub fn index(
        security_id: SecurityId,
        display_name: impl Into<String>,
        list_date: TradeDate,
        delist_date: Option<TradeDate>,
    ) -> Result<Self, CoreError> {
        Self {
            security_id,
            security_type: SecurityType::Index,
            exchange: security_id.exchange(),
            board: Board::Index,
            display_name: display_name.into(),
            list_date,
            delist_date,
            tick_size: None,
            min_order_qty: None,
            order_qty_step: None,
            settlement_cycle: None,
            fee_type: None,
        }
        .validated()
    }

    fn validated(self) -> Result<Self, CoreError> {
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        let invalid =
            |message| CoreError::InvalidSecurityInfo(format!("{}: {message}", self.security_id));
        if self.exchange != self.security_id.exchange() {
            return Err(invalid("exchange differs from security_id"));
        }
        if self.display_name.trim().is_empty() {
            return Err(invalid("empty display_name"));
        }
        if self.delist_date.is_some_and(|d| d <= self.list_date) {
            return Err(invalid("delist_date must follow list_date"));
        }
        let valid = match self.security_type {
            SecurityType::Stock => {
                let (min, step) = stock_quantities(self.security_id, self.board)?;
                self.tick_size == Some(stock_tick_size())
                    && self.min_order_qty == Some(min)
                    && self.order_qty_step == Some(step)
                    && self.settlement_cycle == Some(SettlementCycle::TPlus1)
                    && self.fee_type == Some(FeeType::Stock)
            }
            SecurityType::Etf => {
                self.board == Board::Etf
                    && self.tick_size == Some(etf_tick_size())
                    && self.min_order_qty == Some(ETF_MIN_ORDER_QTY)
                    && self.order_qty_step == Some(ETF_ORDER_QTY_STEP)
                    && self.settlement_cycle.is_some()
                    && matches!(self.fee_type, Some(FeeType::Etf | FeeType::MoneyMarketEtf))
            }
            SecurityType::Index => {
                self.board == Board::Index
                    && self.tick_size.is_none()
                    && self.min_order_qty.is_none()
                    && self.order_qty_step.is_none()
                    && self.settlement_cycle.is_none()
                    && self.fee_type.is_none()
            }
            SecurityType::IndexFuture => false,
        };
        if !valid {
            return Err(invalid(
                "board or trading fields inconsistent with security_type",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CALENDAR_START_DATE as LISTED;

    fn id(s: &str) -> SecurityId {
        s.parse().unwrap()
    }

    #[test]
    fn board_prefixes_are_exchange_specific() {
        for (exchange, board, prefixes) in [
            (Exchange::Sse, Board::Star, &["688", "689"][..]),
            (Exchange::Sse, Board::Main, &["600", "601", "603", "605"]),
            (Exchange::Szse, Board::ChiNext, &["300", "301", "302"]),
            (
                Exchange::Szse,
                Board::Main,
                &["000", "001", "002", "003", "004"],
            ),
        ] {
            for prefix in prefixes {
                let code = format!("{prefix}123");
                assert_eq!(
                    infer_stock_board(SecurityId::new(&code, exchange).unwrap()),
                    Ok(board)
                );
                let other = if exchange == Exchange::Sse {
                    Exchange::Szse
                } else {
                    Exchange::Sse
                };
                assert!(infer_stock_board(SecurityId::new(&code, other).unwrap()).is_err());
            }
        }
    }

    #[test]
    fn constructors_and_listing_invariants() {
        let delisted = Some(LISTED.next_day().unwrap());
        for (key, board, qty, step) in [
            (
                "600000.SH",
                Board::Main,
                MAIN_MIN_ORDER_QTY,
                MAIN_ORDER_QTY_STEP,
            ),
            (
                "300001.SZ",
                Board::ChiNext,
                MAIN_MIN_ORDER_QTY,
                MAIN_ORDER_QTY_STEP,
            ),
            (
                "688001.SH",
                Board::Star,
                STAR_MIN_ORDER_QTY,
                STAR_ORDER_QTY_STEP,
            ),
        ] {
            for end in [None, delisted] {
                let row = SecurityInfo::stock(id(key), board, "股票", LISTED, end).unwrap();
                assert_eq!(
                    (row.min_order_qty, row.order_qty_step),
                    (Some(qty), Some(step))
                );
                assert_eq!(row.delist_date, end);
                assert_eq!(row.tick_size, Some(stock_tick_size()));
            }
        }
        for (key, board) in [
            ("300001.SZ", Board::Star),
            ("688001.SH", Board::ChiNext),
            ("600000.SH", Board::Etf),
        ] {
            assert!(SecurityInfo::stock(id(key), board, "stock", LISTED, None).is_err());
        }
        for end in [Some(LISTED), Some(LISTED.prev_day().unwrap())] {
            assert!(SecurityInfo::index(id("000300.SH"), "index", LISTED, end).is_err());
        }
        assert!(SecurityInfo::index(id("000300.SH"), "  ", LISTED, None).is_err());
    }

    #[test]
    fn reject_inconsistent_trading_fields() {
        let stock =
            SecurityInfo::stock(id("688001.SH"), Board::Star, "stock", LISTED, None).unwrap();
        let etf = SecurityInfo::etf(
            id("510300.SH"),
            "ETF",
            LISTED,
            None,
            SettlementCycle::TPlus0,
        )
        .unwrap();
        let index = SecurityInfo::index(id("000300.SH"), "index", LISTED, None).unwrap();
        let invalid = [
            SecurityInfo {
                exchange: Exchange::Szse,
                ..stock.clone()
            },
            SecurityInfo {
                board: Board::ChiNext,
                ..stock.clone()
            },
            SecurityInfo {
                tick_size: Some(etf_tick_size()),
                ..stock.clone()
            },
            SecurityInfo {
                min_order_qty: Some(MAIN_MIN_ORDER_QTY),
                ..stock.clone()
            },
            SecurityInfo {
                order_qty_step: Some(MAIN_ORDER_QTY_STEP),
                ..stock.clone()
            },
            SecurityInfo {
                settlement_cycle: Some(SettlementCycle::TPlus0),
                ..stock.clone()
            },
            SecurityInfo {
                fee_type: Some(FeeType::Etf),
                ..stock.clone()
            },
            SecurityInfo {
                board: Board::Main,
                ..etf.clone()
            },
            SecurityInfo {
                tick_size: Some(stock_tick_size()),
                ..etf.clone()
            },
            SecurityInfo {
                min_order_qty: None,
                ..etf.clone()
            },
            SecurityInfo {
                order_qty_step: Some(STAR_ORDER_QTY_STEP),
                ..etf.clone()
            },
            SecurityInfo {
                settlement_cycle: None,
                ..etf.clone()
            },
            SecurityInfo {
                fee_type: Some(FeeType::Stock),
                ..etf.clone()
            },
            SecurityInfo {
                board: Board::Etf,
                ..index.clone()
            },
            SecurityInfo {
                tick_size: Some(stock_tick_size()),
                ..index.clone()
            },
            SecurityInfo {
                min_order_qty: Some(MAIN_MIN_ORDER_QTY),
                ..index.clone()
            },
            SecurityInfo {
                order_qty_step: Some(MAIN_ORDER_QTY_STEP),
                ..index.clone()
            },
            SecurityInfo {
                settlement_cycle: Some(SettlementCycle::TPlus1),
                ..index.clone()
            },
            SecurityInfo {
                fee_type: Some(FeeType::Stock),
                ..index.clone()
            },
        ];
        for row in invalid {
            assert!(
                matches!(row.validate(), Err(CoreError::InvalidSecurityInfo(_))),
                "{row:?}"
            );
        }
    }
}
