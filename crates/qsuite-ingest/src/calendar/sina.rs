use std::collections::BTreeSet;

use qsuite_core::{CALENDAR_START_DATE, TradeDate};

use crate::error::IngestError;

const SINA_SOURCE: &str = "sina";
const SINA_DISPATCH_CALENDAR: u32 = 139;
const SINA_MAX_VERSION: u32 = 1;
const SINA_VER_XOR_MASK: u32 = 63;
const BITS_PER_SYMBOL: u8 = 6;
const HEADER_DISPATCH_BITS: usize = 12;
const HEADER_VERSION_BITS: usize = 6;
const DATE_OFFSET_BITS: usize = 18;
const RUN_LEN_BIT_STEP: i32 = 3;
const MAX_RUN_BITS_L: i32 = 10;
const DAYS_PER_WEEK: i32 = 7;
const SATURDAY_MOD: i32 = 3;
const SUNDAY_MOD: i32 = 4;
const MONDAY_MOD: i32 = 5;

fn base64_index(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

struct BitReader {
    symbols: Vec<u8>,
    idx: usize,
    bit_pos: u8,
}

impl BitReader {
    fn read_bit(&mut self) -> bool {
        if self.idx >= self.symbols.len() {
            return false;
        }
        let bit = (self.symbols[self.idx] & (1_u8 << self.bit_pos)) != 0;
        self.bit_pos += 1;
        if self.bit_pos >= BITS_PER_SYMBOL {
            self.bit_pos = 0;
            self.idx += 1;
        }
        bit
    }

    fn read_bits(&mut self, count: usize) -> Option<u32> {
        if count == 0 {
            return Some(0);
        }
        if self.idx >= self.symbols.len() {
            return None;
        }
        let mut rem = count;
        let mut acc = 0_u32;
        while rem > 0 && self.idx < self.symbols.len() {
            let avail = usize::from(BITS_PER_SYMBOL - self.bit_pos);
            let take = rem.min(avail);
            let mask = (1_u32 << take) - 1;
            let chunk = (u32::from(self.symbols[self.idx] >> self.bit_pos)) & mask;
            acc |= chunk << (count - rem);
            self.bit_pos += take as u8;
            if self.bit_pos >= BITS_PER_SYMBOL {
                self.bit_pos = 0;
                self.idx += 1;
            }
            rem -= take;
        }
        Some(acc)
    }

    fn read_signed_unary(&mut self) -> i32 {
        let sign = if self.read_bit() { 1_i32 } else { -1_i32 };
        let mut mag = 1_i32;
        while self.read_bit() {
            mag += 1;
        }
        mag * sign
    }
}

fn parse_err(detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: SINA_SOURCE.into(),
        detail: detail.into(),
    }
}

fn extract_quoted_payload(raw_bytes: &[u8]) -> Result<&str, IngestError> {
    let text = std::str::from_utf8(raw_bytes).map_err(|e| parse_err(e.to_string()))?;
    let (_, after_eq) = text
        .split_once('=')
        .ok_or_else(|| parse_err("missing '='"))?;
    let inner = after_eq
        .trim_start()
        .strip_prefix('"')
        .and_then(|s| s.split_once('"'))
        .map(|(p, _)| p)
        .filter(|p| !p.is_empty())
        .ok_or_else(|| parse_err("missing or empty datelist payload"))?;
    Ok(inner)
}

/// Decodes Sina `klc_td_sh.txt` bit-packed trading dates starting from `1990-12-19`.
pub fn decode_sina_calendar(raw_bytes: &[u8]) -> Result<BTreeSet<TradeDate>, IngestError> {
    let payload = extract_quoted_payload(raw_bytes)?;
    let symbols = payload
        .bytes()
        .map(|b| base64_index(b).ok_or_else(|| parse_err(format!("invalid symbol byte {b}"))))
        .collect::<Result<Vec<u8>, _>>()?;
    let mut reader = BitReader {
        symbols,
        idx: 0,
        bit_pos: 0,
    };

    let dispatch = reader
        .read_bits(HEADER_DISPATCH_BITS)
        .ok_or_else(|| parse_err("truncated dispatch header"))?;
    let ver_raw = reader
        .read_bits(HEADER_VERSION_BITS)
        .ok_or_else(|| parse_err("truncated version header"))?;
    let version = SINA_VER_XOR_MASK ^ ver_raw;
    if dispatch != SINA_DISPATCH_CALENDAR || version > SINA_MAX_VERSION {
        return Err(parse_err(format!(
            "unsupported header dispatch={dispatch} version={version}"
        )));
    }

    let start_off = reader
        .read_bits(DATE_OFFSET_BITS)
        .ok_or_else(|| parse_err("truncated start date offset"))? as i32;
    let end_off = reader
        .read_bits(DATE_OFFSET_BITS)
        .ok_or_else(|| parse_err("truncated end date offset"))? as i32;

    let base_epoch = CALENDAR_START_DATE.days_since_epoch();
    let mut d = start_off - 1;
    let mut l = 0_i32;
    let mut n = -1_i32;
    let mut dates = BTreeSet::new();

    while d < end_off {
        d += 1;
        let rem = d.rem_euclid(DAYS_PER_WEEK);
        if rem == SATURDAY_MOD || rem == SUNDAY_MOD {
            d += MONDAY_MOD - rem;
        }
        let date = TradeDate::from_days_since_epoch(base_epoch + d)?;
        if n <= 0 {
            if reader.read_bit() {
                l += reader.read_signed_unary();
            }
            if !(0..=MAX_RUN_BITS_L).contains(&l) {
                return Err(parse_err(format!(
                    "run-length bit width out of bounds: {l}"
                )));
            }
            n = reader
                .read_bits((l * RUN_LEN_BIT_STEP) as usize)
                .unwrap_or(0) as i32
                + 1;
            if dates.is_empty() {
                dates.insert(date);
                n -= 1;
            }
        } else {
            dates.insert(date);
        }
        n -= 1;
    }

    if dates.is_empty() {
        return Err(parse_err("decoded zero trading dates"));
    }
    Ok(dates)
}
