//! Canonical CNE5D1 column-major daily signal curves.
use qsuite_core::{TradeDate, cne5::Cne5Day};
use std::io::Read;

const HEADER: &[u8; 8] = b"CNE5D1\0\x01";
const NULL: u32 = 0x7fc0_0000;
const MAX_DAYS: usize = 100_000;
const STRIDE: usize = 60;
const ERROR: &str = "invalid CNE5D1 daily signal curve";

pub fn encode_daily(days: &[Cne5Day]) -> Result<Vec<u8>, String> {
    if days.len() > MAX_DAYS || days.windows(2).any(|w| w[0].date >= w[1].date) {
        return Err(ERROR.into());
    }
    let mut bytes = Vec::with_capacity(days.len() * STRIDE);
    for d in days {
        let (y, m, day) = d.date.to_ymd();
        bytes.extend_from_slice(&(y * 10000 + i32::from(m) * 100 + i32::from(day)).to_le_bytes());
    }
    for col in 0..14 {
        for day in days {
            let v = match col {
                0..=9 => Some(day.styles[col]),
                10 => Some(day.r2_total),
                11 => day.raw_ic_1d,
                12 => day.pure_ic_1d,
                _ => day.fm_ret,
            };
            if v.is_some_and(|x| !x.is_finite()) {
                return Err(ERROR.into());
            }
            bytes.extend_from_slice(&v.map_or(NULL, f32::to_bits).to_le_bytes());
        }
    }
    let mut out = HEADER.to_vec();
    out.extend_from_slice(&(days.len() as u32).to_le_bytes());
    zstd::stream::copy_encode(bytes.as_slice(), &mut out, 3).map_err(|e| e.to_string())?;
    Ok(out)
}

pub fn decode_daily(data: &[u8], start: TradeDate, end: TradeDate) -> Result<Vec<Cne5Day>, String> {
    if data.len() <= 12 || !data.starts_with(HEADER) || end < start {
        return Err(ERROR.into());
    }
    let n = u32::from_le_bytes(data[8..12].try_into().unwrap()) as usize;
    let span = end.days_since_epoch() - start.days_since_epoch() + 1;
    if n > MAX_DAYS || n > span as usize {
        return Err(ERROR.into());
    }
    let mut decoder = zstd::stream::read::Decoder::new(&data[12..]).map_err(|e| e.to_string())?;
    decoder.window_log_max(23).map_err(|e| e.to_string())?;
    let mut buf = Vec::with_capacity(n * STRIDE);
    decoder
        .take((n * STRIDE + 1) as u64)
        .read_to_end(&mut buf)
        .map_err(|e| e.to_string())?;
    if buf.len() != n * STRIDE {
        return Err(ERROR.into());
    }
    let mut days = Vec::with_capacity(n);
    let mut prev = None;
    for i in 0..n {
        let bits = |col: usize| {
            let pos = (col * n + i) * 4;
            u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap())
        };
        let d = bits(0) as i32;
        let date = TradeDate::from_ymd(d / 10000, ((d / 100) % 100) as u8, (d % 100) as u8)
            .map_err(|_| ERROR)?;
        if date < start || date > end || prev >= Some(date) {
            return Err(ERROR.into());
        }
        prev = Some(date);
        let styles = std::array::from_fn(|k| f32::from_bits(bits(1 + k)));
        let r2_total = f32::from_bits(bits(11));
        if !r2_total.is_finite() || styles.iter().any(|x| !x.is_finite()) {
            return Err(ERROR.into());
        }
        let optional = |col| match bits(col) {
            NULL => Ok(None),
            raw if f32::from_bits(raw).is_finite() => Ok(Some(f32::from_bits(raw))),
            _ => Err(ERROR),
        };
        days.push(Cne5Day {
            date,
            styles,
            r2_total,
            raw_ic_1d: optional(12)?,
            pure_ic_1d: optional(13)?,
            fm_ret: optional(14)?,
        });
    }
    Ok(days)
}
