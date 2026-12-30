//! Bounded streaming of position archives. A batch may end in the middle of
//! a CSV record or a trading day. Only that unfinished day travels forward.
mod market;
use super::{KernelSession, check_stop};
use crate::{
    BACKTEST_CHUNK_SIZE, ComputeResponse, PortfolioCne5Output, PortfolioCne5Request, ProtoError,
    verify_blob_sha256,
};
use flate2::bufread::GzDecoder;
use qsuite_core::{Decimal, FutureContractId, TradeDate, TradingCalendar};
use qsuite_risk_cne5::portfolio::{Holding, Market, attribute_day};
use std::{io::Read, sync::atomic::AtomicBool};

const HEADER: &str =
    "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight";
const MAX_DAY: usize = 16 * 1024 * 1024;

impl KernelSession<'_> {
    pub(super) fn portfolio_cne5(
        &mut self,
        req: PortfolioCne5Request,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        check_stop(stop)?;
        let _lease = self.lease_external(1, stop)?;
        let pin = self.data.verify_pinned_manifest()?;
        if pin.as_str() != req.market_manifest {
            return Err(ProtoError::ManifestMismatch(format!(
                "expected market manifest {}, got {}",
                req.market_manifest,
                pin.as_str()
            )));
        }
        let store = self.data.open_pinned_store(pin.as_str())?;
        let calendar = store
            .read_trading_calendar()
            .map_err(|e| ProtoError::Storage(e.to_string()))?;
        if let (Some(first), Some(last)) = (req.curve.first(), req.curve.last()) {
            store
                .read_manifest()
                .map_err(|e| ProtoError::Storage(e.to_string()))?
                .cne5_sessions(&calendar, first.trade_date, last.trade_date)
                .map_err(ProtoError::Config)?;
        }
        let mut market =
            market::Snapshot::new(&store, req.unlocked_end).map_err(ProtoError::Storage)?;
        let output = run(&req, &calendar, &mut market, stop)?;
        Ok(ComputeResponse::PortfolioAttributed(Box::new(output)))
    }
}

fn parse_record(line: &str, columns: usize, date: TradeDate) -> Result<Holding, ProtoError> {
    let invalid = || ProtoError::Parse(format!("{date} 日终持仓记录无效"));
    // Engine emits the first eight numeric/identifier fields unquoted. Only
    // sector_code and sector_name may contain escaped commas or newlines.
    let mut fields = line.splitn(9, ',');
    if fields.next().and_then(|v| v.parse::<TradeDate>().ok()) != Some(date) {
        return Err(invalid());
    }
    let symbol = fields.next().ok_or_else(invalid)?;
    let qty = fields
        .next()
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|&q| q != 0)
        .ok_or_else(invalid)?;
    let last_price = fields
        .nth(2)
        .and_then(|v| v.parse::<Decimal>().ok())
        .filter(|&v| v > Decimal::ZERO)
        .ok_or_else(invalid)?;
    let value = fields
        .next()
        .and_then(|v| v.parse::<Decimal>().ok())
        .filter(|&v| v >= Decimal::ZERO)
        .ok_or_else(invalid)?;
    if fields.next().is_none() {
        return Err(invalid());
    }
    match (columns, fields.next()) {
        (8, None) => {}
        (10, Some(tail)) => {
            let mut quoted = false;
            let mut separators = 0;
            for byte in tail.bytes() {
                match byte {
                    b'"' => quoted = !quoted,
                    b',' if !quoted => separators += 1,
                    _ => {}
                }
            }
            if quoted || separators != 1 {
                return Err(invalid());
            }
        }
        _ => return Err(invalid()),
    }
    if let Ok(id) = symbol.parse::<FutureContractId>() {
        Ok(Holding::Future(id, qty, last_price))
    } else if qty > 0 {
        Ok(Holding::CashSecurity(
            symbol.parse().map_err(|_| invalid())?,
            value,
        ))
    } else {
        Err(invalid())
    }
}

struct Reader<'a> {
    req: &'a PortfolioCne5Request,
    out: PortfolioCne5Output,
    market: &'a mut dyn Market,
    stop: &'a AtomicBool,
    holdings: Vec<Holding>,
    value: Decimal,
    day: String,
    quoted: bool,
    line_start: usize,
}
impl Reader<'_> {
    fn settle(&mut self) -> Result<(), ProtoError> {
        while let Some(row) = self.req.curve.get(self.out.next_row) {
            let t = row.trade_date;
            if self.holdings.len() < row.position_count {
                break;
            }
            check_stop(self.stop)?;
            if self.holdings.len() != row.position_count || self.value != row.market_value {
                return Err(ProtoError::Parse(format!(
                    "{t} 持仓数量或市值与净值记录不一致"
                )));
            }
            self.out.next_row += 1;
            if let Some(next) = self.req.curve.get(self.out.next_row) {
                self.market
                    .prepare(t, next.trade_date)
                    .map_err(ProtoError::Parse)?;
                let day = attribute_day(
                    self.market,
                    &self.holdings,
                    row.total_equity,
                    next.total_equity,
                    self.req.benchmark,
                )
                .map_err(|e| ProtoError::Parse(format!("{} {e}", next.trade_date)))?;
                self.out.days.push((next.trade_date, day));
            }
            self.holdings.clear();
            self.value = Decimal::ZERO;
            self.day.clear();
            self.line_start = 0;
        }
        Ok(())
    }

    fn record(&mut self) -> Result<(), ProtoError> {
        let line = self.day[self.line_start..].trim_end_matches(['\r', '\n']);
        if self.out.columns == 0 {
            self.out.columns = if line == HEADER {
                8
            } else if line.strip_prefix(HEADER) == Some(",sector_code,sector_name") {
                10
            } else {
                return Err(ProtoError::Invalid("invalid positions.csv header"));
            };
            self.day.clear();
        } else {
            let row = self
                .req
                .curve
                .get(self.out.next_row)
                .ok_or(ProtoError::Invalid("unexpected positions.csv row"))?;
            let holding = parse_record(line, self.out.columns, row.trade_date)?;
            if let Holding::CashSecurity(_, v) = holding {
                self.value = self
                    .value
                    .checked_add(v)
                    .ok_or(ProtoError::Invalid("position market value overflow"))?;
            }
            self.holdings.push(holding);
        }
        self.line_start = self.day.len();
        self.settle()
    }

    fn feed(&mut self, chunk: &str) -> Result<(), ProtoError> {
        let mut start = 0;
        // Two consecutive quotes toggle twice, including across gzip boundaries.
        for (offset, byte) in chunk.bytes().enumerate() {
            if byte == b'"' {
                self.quoted = !self.quoted;
            }
            if byte == b'\n' && !self.quoted {
                self.day.push_str(&chunk[start..=offset]);
                if self.day.len() > MAX_DAY {
                    return Err(ProtoError::TooLarge);
                }
                self.record()?;
                start = offset + 1;
            }
        }
        self.day.push_str(&chunk[start..]);
        if self.day.len() > MAX_DAY {
            return Err(ProtoError::TooLarge);
        }
        Ok(())
    }
}

fn run(
    req: &PortfolioCne5Request,
    calendar: &TradingCalendar,
    market: &mut dyn Market,
    stop: &AtomicBool,
) -> Result<PortfolioCne5Output, ProtoError> {
    let first = req
        .curve
        .first()
        .ok_or(ProtoError::Invalid("empty equity curve"))?;
    if !calendar.contains(first.trade_date)
        || req.curve.iter().any(|d| d.trade_date > req.unlocked_end)
        || req.next_row > req.curve.len()
        || req.chunks.is_empty()
        || req.prefix_size > req.blobs.len()
        || (req.first_part == 0 && (req.prefix_size != 0 || req.columns != 0 || req.next_row != 0))
        || (req.first_part != 0 && !matches!(req.columns, 8 | 10))
    {
        return Err(ProtoError::Invalid("invalid portfolio attribution range"));
    }
    let mut out = PortfolioCne5Output {
        run_id: req.run_id,
        next_row: req.next_row,
        columns: req.columns,
        days: Vec::new(),
        pending: Vec::new(),
    };
    if req.first_part == 0 {
        if req.benchmark.is_some() {
            let prev = calendar
                .prev_trade_date(first.trade_date)
                .ok_or(ProtoError::Invalid("missing prior benchmark session"))?;
            market
                .prepare(prev, first.trade_date)
                .map_err(ProtoError::Parse)?;
        }
        let day = attribute_day(
            market,
            &[],
            req.initial_cash,
            first.total_equity,
            req.benchmark,
        )
        .map_err(|e| ProtoError::Parse(format!("{} {e}", first.trade_date)))?;
        out.days.push((first.trade_date, day));
    }
    let mut reader = Reader {
        req,
        out,
        market,
        stop,
        holdings: Vec::new(),
        value: Decimal::ZERO,
        day: String::new(),
        quoted: false,
        line_start: 0,
    };
    let mut text = String::new();
    if req.prefix_size > 0 {
        zstd::Decoder::new(&req.blobs[..req.prefix_size])?
            .take((MAX_DAY + 1) as u64)
            .read_to_string(&mut text)?;
        if text.len() > MAX_DAY {
            return Err(ProtoError::TooLarge);
        }
        reader.feed(&text)?;
    }
    for (i, (hash, chunk)) in req.chunks.iter().enumerate() {
        check_stop(stop)?;
        let bytes = chunk.bytes(&req.blobs)?;
        verify_blob_sha256(bytes, hash).map_err(|e| {
            ProtoError::Parse(format!("持仓归档块 {} 校验失败，{e}", req.first_part + i))
        })?;
        text.clear();
        let mut decoder = GzDecoder::new(bytes);
        decoder
            .by_ref()
            .take((BACKTEST_CHUNK_SIZE + 1) as u64)
            .read_to_string(&mut text)?;
        if text.len() > BACKTEST_CHUNK_SIZE || !decoder.into_inner().is_empty() {
            return Err(ProtoError::Parse(format!(
                "持仓归档块 {} 长度无效",
                req.first_part + i
            )));
        }
        reader.feed(&text)?;
    }
    if req.last_batch {
        if !reader.quoted && reader.line_start < reader.day.len() {
            reader.record()?;
        }
        if reader.quoted || !reader.day.is_empty() || reader.out.next_row != req.curve.len() {
            return Err(ProtoError::Parse(format!(
                "持仓归档不完整，交易日 {}",
                req.curve
                    .get(reader.out.next_row)
                    .unwrap_or(first)
                    .trade_date
            )));
        }
    } else if !reader.day.is_empty() {
        reader.out.pending = zstd::encode_all(reader.day.as_bytes(), 1)?;
    }
    if !reader.out.matches_request(req) {
        return Err(ProtoError::Invalid(
            "inconsistent portfolio attribution output",
        ));
    }
    Ok(reader.out)
}

#[cfg(test)]
mod tests;
