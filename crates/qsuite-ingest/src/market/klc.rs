use super::{RawMarketBar, Result, daily_bar_sources::fixed, invalid};
use qsuite_core::{Decimal, TradeDate};
struct Bits {
    symbols: Vec<u8>,
    pos: usize,
}
impl Bits {
    fn read(&mut self, width: usize, signed: bool) -> Result<i64> {
        if width > 62 || self.pos + width > self.symbols.len() * 6 {
            return Err(invalid("truncated KLC field"));
        }
        let mut n = 0;
        for i in 0..width {
            n |= i64::from((self.symbols[self.pos / 6] >> (self.pos % 6)) & 1) << i;
            self.pos += 1
        }
        if signed && width > 0 && n & (1 << (width - 1)) != 0 {
            n -= 1 << width
        }
        Ok(n)
    }
    fn unsigned(&mut self, n: usize) -> Result<usize> {
        Ok(self.read(n, false)? as usize)
    }
}
pub fn decode_sina_klc_bars(bytes: &[u8]) -> Result<Vec<RawMarketBar>> {
    let s = std::str::from_utf8(bytes).map_err(|e| invalid(e.to_string()))?;
    let data = s
        .split_once('=')
        .and_then(|(_, s)| {
            let s = s.trim_start();
            let q = s.chars().next()?;
            if !matches!(q, '"' | '\'') {
                return None;
            }
            s[1..].split_once(q).map(|p| p.0)
        })
        .ok_or_else(|| invalid("missing KLC payload"))?;
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    if data.is_empty() {
        return Ok(vec![]);
    }
    let symbols = data
        .bytes()
        .map(|b| {
            alphabet
                .iter()
                .position(|v| *v == b)
                .map(|i| i as u8)
                .ok_or_else(|| invalid("invalid KLC character"))
        })
        .collect::<Result<_>>()?;
    let mut b = Bits { symbols, pos: 0 };
    if b.unsigned(12)? != 1479 || b.unsigned(6)? != 63 {
        return Err(invalid("unsupported KLC format"));
    }
    let precision = b.unsigned(6)? as u32;
    if precision > 28 {
        return Err(invalid("invalid KLC precision"));
    }
    let mut day = b.read(18, true)? - 1;
    let base = [b.unsigned(3)?, b.unsigned(3)?];
    let (mut widths, mut prev, mut volume) = ([0; 2], 0i64, 0i64);
    let mut bars = vec![];
    // The low nibble selects which of OHLCV needs one extra three-bit group.
    const MASK: [usize; 16] = [0, 3, 5, 6, 9, 10, 12, 15, 17, 18, 20, 23, 24, 27, 29, 30];
    while b.symbols.len() * 6 - b.pos >= 6 {
        let flags = b.unsigned(6)?;
        let mut current = widths;
        let mut skip = 1;
        if flags & 32 != 0 {
            loop {
                let ctl = b.unsigned(6)?;
                if ctl & 32 != 0 {
                    // Width controls either update the running widths or override this bar.
                    let persistent = ctl & 16 != 0;
                    if ctl | 16 == 63 {
                        current = [base[0] + b.unsigned(3)?, base[1] + b.unsigned(3)?];
                        if persistent {
                            widths = current
                        }
                    } else {
                        let i = usize::from(ctl & 8 == 0);
                        current[i] = base[i] + (ctl & 7);
                        if persistent {
                            widths[i] = current[i]
                        }
                    }
                    break;
                }
                skip = match ctl & 15 {
                    0 => b.unsigned(6)?,
                    1 => {
                        day = b.read(18, false)?;
                        0
                    }
                    n => n,
                };
                if ctl & 16 == 0 {
                    break;
                }
            }
        }
        for _ in 0..skip {
            day += 1;
            // The encoded day counter skips the two weekend residues.
            let weekday = day % 7;
            if matches!(weekday, 3 | 4) {
                day += 5 - weekday
            }
        }
        let mut mask = MASK[flags & 15];
        if current[1] & 1 != 0 {
            mask = 31 - mask
        }
        let mut deltas = [0; 5];
        for (i, v) in deltas.iter_mut().enumerate() {
            let volume = i == 4;
            let w = current[usize::from(volume)]
                + usize::from(volume && flags & 16 != 0) * 2
                + ((mask >> (4 - i)) & 1);
            *v = b.read(w * 3, matches!(i, 0 | 3 | 4))?
        }
        let open = prev
            .checked_add(deltas[0])
            .ok_or_else(|| invalid("price overflow"))?;
        let price = |n| fixed(Decimal::new(n, precision), 4);
        let plus = |v| open.checked_add(v).ok_or_else(|| invalid("price overflow"));
        prev = plus(deltas[3])?;
        volume = volume
            .checked_add(deltas[4])
            .ok_or_else(|| invalid("volume overflow"))?;
        bars.push(RawMarketBar {
            trade_date: TradeDate::from_days_since_epoch(
                (7657 + day)
                    .try_into()
                    .map_err(|_| invalid("date overflow"))?,
            )?,
            open: price(open)?,
            high: price(plus(deltas[1])?)?,
            low: price(plus(-deltas[2])?)?,
            close: price(prev)?,
            volume,
            pre_close: None,
            amount: None,
            trade_status: None,
            is_st: None,
        })
    }
    Ok(bars)
}
