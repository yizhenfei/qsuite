use crate::IngestError;
use chrono::{Datelike, Weekday};
use qsuite_core::{Decimal, SecurityId, TradeDate, TradeStatus, parse_decimal_exact};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    sync::{Mutex, OnceLock},
    thread,
    time::{Duration, Instant},
};

fn invalid(detail: impl Into<String>) -> IngestError {
    parse_err("baostock", detail)
}

pub const BAOSTOCK_HOST: &str = "public-api.baostock.com";
pub const BAOSTOCK_PORT: u16 = 10030;
pub const BAOSTOCK_START_DATE: &str = "2006-01-02";
pub const BAOSTOCK_MIN_INTERVAL_MS: u64 = 200;
pub const BAOSTOCK_MIN_INTERVAL_ENV: &str = "QSUITE_BAOSTOCK_MIN_INTERVAL_MS";
const END: &str = "<![CDATA[]]>\n";
const TIMEOUT: Duration = Duration::from_secs(8);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(4);

static GLOBAL_BAOSTOCK_PACER: OnceLock<Mutex<Option<Instant>>> = OnceLock::new();

pub fn resolved_baostock_min_interval_ms() -> u64 {
    std::env::var(BAOSTOCK_MIN_INTERVAL_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(BAOSTOCK_MIN_INTERVAL_MS)
}

pub fn is_baostock_blacklisted(err: &IngestError) -> bool {
    let text = err.to_string();
    text.contains("10001011")
        || text.contains("黑名单")
        || text.to_ascii_lowercase().contains("blacklist")
}

fn pace_global_baostock_request(min_interval: Duration) {
    if min_interval.is_zero() {
        return;
    }
    let pacer = GLOBAL_BAOSTOCK_PACER.get_or_init(|| Mutex::new(None));
    let mut last = pacer.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(prev) = *last {
        let wait = min_interval.saturating_sub(prev.elapsed());
        if !wait.is_zero() {
            thread::sleep(wait);
        }
    }
    *last = Some(Instant::now());
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BaoStockIndexKind {
    Hs300,
    Sz50,
    Zz500,
}

impl BaoStockIndexKind {
    pub fn from_index_id(id: SecurityId) -> Option<Self> {
        match (id.code(), id.exchange()) {
            ("000300", qsuite_core::Exchange::Sse) => Some(Self::Hs300),
            ("000016", qsuite_core::Exchange::Sse) => Some(Self::Sz50),
            ("000905", qsuite_core::Exchange::Sse) => Some(Self::Zz500),
            _ => None,
        }
    }

    pub const fn msg_type(self) -> &'static str {
        match self {
            Self::Hs300 => "61",
            Self::Sz50 => "63",
            Self::Zz500 => "65",
        }
    }

    const fn response_type(self) -> &'static str {
        match self {
            Self::Hs300 => "62",
            Self::Sz50 => "64",
            Self::Zz500 => "66",
        }
    }

    pub const fn api_name(self) -> &'static str {
        match self {
            Self::Hs300 => "query_hs300_stocks",
            Self::Sz50 => "query_sz50_stocks",
            Self::Zz500 => "query_zz500_stocks",
        }
    }
}

pub(super) fn baostock_floor(list_date: TradeDate) -> Result<TradeDate, IngestError> {
    Ok(list_date.max(BAOSTOCK_START_DATE.parse()?))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SnapshotJson", into = "SnapshotJson")]
pub struct BaoStockSnapshot {
    pub query_date: TradeDate,
    pub update_date: Option<TradeDate>,
    pub codes: BTreeSet<SecurityId>,
}
#[derive(Serialize, Deserialize)]
struct SnapshotJson {
    query_date: String,
    update_date: Option<String>,
    codes: Vec<String>,
}
impl From<BaoStockSnapshot> for SnapshotJson {
    fn from(s: BaoStockSnapshot) -> Self {
        Self {
            query_date: s.query_date.to_string(),
            update_date: s.update_date.map(|d| d.to_string()),
            codes: s.codes.iter().map(ToString::to_string).collect(),
        }
    }
}
impl TryFrom<SnapshotJson> for BaoStockSnapshot {
    type Error = qsuite_core::CoreError;
    fn try_from(s: SnapshotJson) -> Result<Self, Self::Error> {
        Ok(Self {
            query_date: s.query_date.parse()?,
            update_date: s.update_date.map(|d| d.parse()).transpose()?,
            codes: s
                .codes
                .iter()
                .map(|s| s.parse())
                .collect::<Result<_, _>>()?,
        })
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaoStockYearFile {
    pub year: i32,
    pub snapshots: Vec<BaoStockSnapshot>,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct BaoStockDailyBar {
    #[serde(with = "display_field")]
    pub trade_date: TradeDate,
    #[serde(with = "display_field")]
    pub pre_close: Decimal,
    #[serde(with = "display_field")]
    pub open: Decimal,
    #[serde(with = "display_field")]
    pub high: Decimal,
    #[serde(with = "display_field")]
    pub low: Decimal,
    #[serde(with = "display_field")]
    pub close: Decimal,
    pub volume: i64,
    #[serde(with = "display_field")]
    pub amount: Decimal,
    #[serde(with = "display_field")]
    pub trade_status: TradeStatus,
    pub is_st: bool,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct BaoStockMinuteBar {
    #[serde(with = "display_field")]
    pub security_id: SecurityId,
    #[serde(with = "display_field")]
    pub trade_date: TradeDate,
    /// Local market wall-clock label as `HHMM` (e.g. `935..=1500`).
    pub bar_time: i32,
    #[serde(with = "display_field")]
    pub open: Decimal,
    #[serde(with = "display_field")]
    pub high: Decimal,
    #[serde(with = "display_field")]
    pub low: Decimal,
    #[serde(with = "display_field")]
    pub close: Decimal,
    pub volume: i64,
    #[serde(with = "display_field")]
    pub amount: Decimal,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct BaoStockDividendRow {
    #[serde(with = "display_field")]
    pub security_id: SecurityId,
    #[serde(with = "optional_date")]
    pub pre_notice_date: Option<TradeDate>,
    #[serde(with = "optional_date")]
    pub agm_date: Option<TradeDate>,
    #[serde(with = "optional_date")]
    pub plan_announce_date: Option<TradeDate>,
    #[serde(with = "optional_date")]
    pub plan_date: Option<TradeDate>,
    #[serde(with = "optional_date")]
    pub regist_date: Option<TradeDate>,
    #[serde(with = "optional_date")]
    pub operate_date: Option<TradeDate>,
    #[serde(with = "optional_date")]
    pub pay_date: Option<TradeDate>,
    #[serde(with = "optional_date")]
    pub stock_market_date: Option<TradeDate>,
    #[serde(with = "display_field")]
    pub cash_div_per_share_pre_tax: Decimal,
    pub cash_div_note: String,
    pub bonus_note: String,
    #[serde(with = "display_field")]
    pub reserve_to_stock_per_share: Decimal,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct BaoStockIndustryRow {
    #[serde(with = "optional_date")]
    pub update_date: Option<TradeDate>,
    #[serde(with = "display_field")]
    pub security_id: SecurityId,
    pub code_name: String,
    pub industry: String,
    pub classification: String,
}
mod display_field {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<T: std::fmt::Display, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(v)
    }
    pub fn deserialize<'de, T: std::str::FromStr, D: Deserializer<'de>>(d: D) -> Result<T, D::Error>
    where
        T::Err: std::fmt::Display,
    {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
pub(crate) mod optional_date {
    use super::*;
    pub fn serialize<S: serde::Serializer>(v: &Option<TradeDate>, s: S) -> Result<S::Ok, S::Error> {
        v.map(|d| d.to_string()).serialize(s)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<Option<TradeDate>, D::Error> {
        Option::<String>::deserialize(d)?
            .map(|s| s.parse())
            .transpose()
            .map_err(serde::de::Error::custom)
    }
}
pub trait BaoStockTransport: Send {
    fn query_stock_basic(cache: &crate::RawCache) -> Result<BTreeMap<String, String>, IngestError>
    where
        Self: Sized,
    {
        let path = "security_info/baostock/etf_basic.json";
        Ok(serde_json::from_slice(
            &crate::market::read_optional(cache, path)?.unwrap_or_else(|| b"{}".to_vec()),
        )?)
    }
    fn query_stock_industry(
        &mut self,
        _code: Option<SecurityId>,
    ) -> Result<Vec<BaoStockIndustryRow>, IngestError> {
        Err(invalid("unsupported query_stock_industry"))
    }
    fn query_dividend(
        &mut self,
        _code: SecurityId,
        _year: i32,
    ) -> Result<Vec<BaoStockDividendRow>, IngestError> {
        Err(invalid("unsupported query_dividend"))
    }
    fn query_daily_k(
        &mut self,
        _code: SecurityId,
        _start: TradeDate,
        _end: TradeDate,
    ) -> Result<Vec<BaoStockDailyBar>, IngestError> {
        Err(invalid("unsupported query_daily_k"))
    }
    fn query_5m_k(
        &mut self,
        _code: SecurityId,
        _start: TradeDate,
        _end: TradeDate,
    ) -> Result<Vec<BaoStockMinuteBar>, IngestError> {
        Err(invalid("unsupported query_5m_k"))
    }
    fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError>;
    fn query_index_stocks(
        &mut self,
        kind: BaoStockIndexKind,
        date: TradeDate,
    ) -> Result<BaoStockSnapshot, IngestError> {
        match kind {
            BaoStockIndexKind::Hs300 => self.query_hs300(date),
            _ => Err(invalid(format!("unsupported {}", kind.api_name()))),
        }
    }
}

pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for b in bytes {
        crc ^= u32::from(*b);
        for _ in 0..8 {
            crc = (crc >> 1) ^ ((0u32.wrapping_sub(crc & 1)) & 0xedb8_8320);
        }
    }
    !crc
}
pub fn baostock_request(kind: &str, body: &str) -> String {
    let packet = format!("00.9.30\x01{kind}\x01{:010}{body}", body.chars().count());
    let crc = crc32_ieee(packet.as_bytes());
    format!("{packet}\x01{crc}\n")
}
fn parse_header(header: &[u8]) -> Result<(&str, usize), IngestError> {
    if header.len() != 21
        || !header.starts_with(b"00.9.")
        || !header[5..7].iter().all(u8::is_ascii_digit)
        || header[7] != 1
        || !header[8..10].iter().all(u8::is_ascii_alphanumeric)
        || header[10] != 1
        || !header[11..].iter().all(u8::is_ascii_digit)
    {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid BaoStock header").into());
    }
    let header = std::str::from_utf8(header)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid BaoStock header"))?;
    let kind = &header[8..10];
    let len = header[11..]
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid BaoStock length"))?;
    Ok((kind, len))
}

fn classify_baostock_error(fields: &[&str]) -> IngestError {
    let code = fields[0];
    let msg = fields.get(1).copied().unwrap_or("");
    let detail = format!("BaoStock {code}: {msg}");
    if code == "10001011"
        || msg.contains("黑名单")
        || msg.to_ascii_lowercase().contains("blacklist")
    {
        return invalid(detail);
    }
    if code.starts_with("10001") || code.starts_with("10002") {
        io::Error::new(io::ErrorKind::ConnectionReset, detail).into()
    } else {
        invalid(detail)
    }
}

fn response_fields<'a>(frame: &'a str, expected_kind: &str) -> Result<Vec<&'a str>, IngestError> {
    let frame = frame
        .strip_suffix(END)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated BaoStock frame"))?;
    let frame = frame.strip_suffix('\n').unwrap_or(frame);
    let (packet, checksum) = frame
        .rsplit_once('\x01')
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing BaoStock checksum"))?;
    if checksum.parse::<u32>().ok() != Some(crc32_ieee(packet.as_bytes())) {
        return Err(
            io::Error::new(io::ErrorKind::InvalidData, "BaoStock checksum mismatch").into(),
        );
    }
    let header = packet
        .as_bytes()
        .get(..21)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "short BaoStock header"))?;
    let (actual_kind, declared_chars) = parse_header(header)?;
    let body = &packet[21..];
    if declared_chars != body.chars().count() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "BaoStock body length mismatch",
        )
        .into());
    }
    let fields: Vec<_> = body.split('\x01').collect();
    if fields[0] != "0" {
        return Err(classify_baostock_error(&fields));
    }
    if actual_kind != expected_kind {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected BaoStock frame kind {actual_kind}, expected {expected_kind}"),
        )
        .into());
    }
    Ok(fields)
}
pub fn parse_baostock_response(
    query_date: TradeDate,
    frame: &str,
) -> Result<BaoStockSnapshot, IngestError> {
    parse_index_response(BaoStockIndexKind::Hs300, query_date, frame)
}

fn parse_index_response(
    kind: BaoStockIndexKind,
    query_date: TradeDate,
    frame: &str,
) -> Result<BaoStockSnapshot, IngestError> {
    #[derive(Deserialize)]
    struct Records {
        record: Vec<Vec<String>>,
    }
    let fields = response_fields(frame, kind.response_type())?;
    let records = fields
        .iter()
        .find_map(|s| serde_json::from_str::<Records>(s).ok())
        .ok_or_else(|| invalid("missing BaoStock record array"))?;
    let mut codes = BTreeSet::new();
    let mut update_date = None;
    for row in records.record {
        let [date, symbol, ..] = row.as_slice() else {
            return Err(invalid("short BaoStock record"));
        };
        let date = date.parse()?;
        if update_date.replace(date).is_some_and(|prev| prev != date) {
            return Err(invalid("mixed BaoStock update dates"));
        }
        let (exchange, code) = symbol.split_once('.').ok_or_else(|| invalid(symbol))?;
        codes.insert(format!("{code}.{}", exchange.to_ascii_uppercase()).parse()?);
    }
    Ok(BaoStockSnapshot {
        query_date,
        update_date,
        codes,
    })
}
trait ReadWrite: Read + Write + Send {}
impl<T: Read + Write + Send> ReadWrite for T {}

type ReconnectFn = Box<dyn FnMut() -> Result<Box<dyn ReadWrite>, IngestError> + Send>;

pub struct TcpBaoStockClient {
    stream: Box<dyn ReadWrite>,
    reconnect: Option<ReconnectFn>,
    connected: bool,
    use_global_pacer: bool,
}
fn exchange(stream: &mut dyn ReadWrite, kind: &str, body: &str) -> Result<Vec<u8>, IngestError> {
    stream.write_all(baostock_request(kind, body).as_bytes())?;
    let mut bytes = Vec::new();
    let mut buf = [0; 8192];
    let mut min_size = None;
    while !bytes.ends_with(END.as_bytes()) || bytes.len() < min_size.unwrap_or(0) {
        let n = stream.read(&mut buf)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated BaoStock response",
            )
            .into());
        }
        bytes.extend_from_slice(&buf[..n]);
        if min_size.is_none() && bytes.len() >= 21 {
            let (_, len) = parse_header(&bytes[..21])?;
            min_size = Some(21 + len + END.len());
        }
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(
                io::Error::new(io::ErrorKind::InvalidData, "oversized BaoStock response").into(),
            );
        }
    }
    Ok(bytes)
}
fn parse_err(source: &str, detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: source.into(),
        detail: detail.into(),
    }
}

fn parse_daily_row(
    code: SecurityId,
    r: &[String],
) -> Result<Option<BaoStockDailyBar>, IngestError> {
    let [
        date,
        symbol,
        open,
        high,
        low,
        close,
        pre,
        vol,
        amount,
        adjust,
        status,
        st,
    ] = r
    else {
        return Err(parse_err("baostock_daily", "invalid daily row"));
    };
    if symbol != &bs_code(code) || adjust != "3" {
        return Err(parse_err("baostock_daily", "unexpected daily series"));
    }
    if [open, high, low, close, pre]
        .iter()
        .all(|v| v.trim().is_empty())
    {
        return Ok(None);
    }
    let flag = |v: &str| match v {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err(parse_err("baostock_daily", "invalid status flag")),
    };
    let suspended = !flag(status)?;
    let pre_close = parse_decimal_exact(pre)?;
    let price = |v: &str| {
        if suspended && v.trim().is_empty() {
            Ok(pre_close)
        } else {
            parse_decimal_exact(v)
        }
    };
    let (open, high, low, close) = (price(open)?, price(high)?, price(low)?, price(close)?);
    let flat_prices = [open, high, low, close].iter().all(|v| *v == pre_close);
    let empty_vol_amt = vol.trim().is_empty() && amount.trim().is_empty();
    let suspended = suspended || (empty_vol_amt && flat_prices);
    let volume = if suspended && vol.trim().is_empty() {
        0
    } else {
        vol.parse()
            .map_err(|_| parse_err("baostock_daily", "invalid volume"))?
    };
    let amount = if suspended && amount.trim().is_empty() {
        Decimal::ZERO
    } else {
        parse_decimal_exact(amount)?
    };
    Ok(Some(BaoStockDailyBar {
        trade_date: date.parse()?,
        pre_close,
        open,
        high,
        low,
        close,
        volume,
        amount,
        trade_status: if suspended {
            TradeStatus::Suspended
        } else {
            TradeStatus::Trading
        },
        is_st: flag(st)?,
    }))
}
fn retry<T>(
    max_retries: u32,
    mut op: impl FnMut() -> Result<T, IngestError>,
) -> Result<T, IngestError> {
    for n in 1..=max_retries {
        match op() {
            Err(IngestError::Io(_)) => thread::sleep(Duration::from_millis(200 * u64::from(n))),
            result => return result,
        }
    }
    op()
}
struct ClosedStream;
impl Read for ClosedStream {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Ok(0)
    }
}
impl Write for ClosedStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl TcpBaoStockClient {
    fn login() -> Result<TcpStream, IngestError> {
        pace_global_baostock_request(Duration::from_millis(resolved_baostock_min_interval_ms()));
        let mut error = io::Error::new(io::ErrorKind::AddrNotAvailable, BAOSTOCK_HOST);
        for addr in (BAOSTOCK_HOST, BAOSTOCK_PORT).to_socket_addrs()? {
            match TcpStream::connect_timeout(&addr, LOGIN_TIMEOUT) {
                Ok(mut stream) => {
                    let _ = stream.set_nodelay(true);
                    stream.set_read_timeout(Some(LOGIN_TIMEOUT))?;
                    stream.set_write_timeout(Some(LOGIN_TIMEOUT))?;
                    decode_baostock_frame(
                        &exchange(&mut stream, "00", "login\x01anonymous\x01123456\x010")?,
                        "01",
                    )?;
                    stream.set_read_timeout(Some(TIMEOUT))?;
                    stream.set_write_timeout(Some(TIMEOUT))?;
                    return Ok(stream);
                }
                Err(e) => error = e,
            }
        }
        Err(error.into())
    }
    /// Wraps a connected stream after the anonymous login handshake.
    pub fn from_authenticated_stream(stream: impl Read + Write + Send + 'static) -> Self {
        Self {
            stream: Box::new(stream),
            reconnect: None,
            connected: true,
            use_global_pacer: false,
        }
    }
    /// Wraps an authenticated stream with a factory used to reconnect after wire errors.
    pub fn with_reconnector<S, F>(stream: S, mut reconnect: F) -> Self
    where
        S: Read + Write + Send + 'static,
        F: FnMut() -> Result<S, IngestError> + Send + 'static,
    {
        Self {
            stream: Box::new(stream),
            reconnect: Some(Box::new(move || Ok(Box::new(reconnect()?)))),
            connected: true,
            use_global_pacer: false,
        }
    }
    pub fn connect_default() -> Result<Self, IngestError> {
        Ok(Self {
            stream: Box::new(retry(2, Self::login)?),
            reconnect: Some(Box::new(|| Ok(Box::new(Self::login()?)))),
            connected: true,
            use_global_pacer: true,
        })
    }
    fn call<T>(
        &mut self,
        req: &str,
        body: &str,
        decode: impl Fn(&[u8]) -> Result<T, IngestError>,
    ) -> Result<T, IngestError> {
        let max_retries = if self.reconnect.is_some() { 1 } else { 0 };
        retry(max_retries, || {
            if !self.connected
                && let Some(reconnect) = self.reconnect.as_mut()
            {
                self.stream = reconnect()?;
                self.connected = true;
            }
            if self.use_global_pacer {
                pace_global_baostock_request(Duration::from_millis(
                    resolved_baostock_min_interval_ms(),
                ));
            }
            let result = exchange(&mut *self.stream, req, body).and_then(|bytes| decode(&bytes));
            if matches!(result, Err(IngestError::Io(_))) && self.reconnect.is_some() {
                // Close broken sockets immediately so expired sessions or unread bytes never leak across calls.
                self.stream = Box::new(ClosedStream);
                self.connected = false;
            }
            result
        })
    }
}
impl BaoStockTransport for TcpBaoStockClient {
    fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
        self.query_index_stocks(BaoStockIndexKind::Hs300, date)
    }

    fn query_index_stocks(
        &mut self,
        kind: BaoStockIndexKind,
        date: TradeDate,
    ) -> Result<BaoStockSnapshot, IngestError> {
        let body = format!("{}\x01anonymous\x011\x012000\x01{date}", kind.api_name());
        self.call(kind.msg_type(), &body, |bytes| {
            let frame = std::str::from_utf8(bytes)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            parse_index_response(kind, date, frame)
        })
    }

    fn query_daily_k(
        &mut self,
        code: SecurityId,
        start: TradeDate,
        end: TradeDate,
    ) -> Result<Vec<BaoStockDailyBar>, IngestError> {
        let args = format!(
            "{}\x01date,code,open,high,low,close,preclose,volume,amount,adjustflag,tradestatus,isST\x01{start}\x01{end}\x01d\x013",
            bs_code(code)
        );
        self.pages(
            ("95", "96", "query_history_k_data_plus", 2000),
            &args,
            |r, _| parse_daily_row(code, r),
        )
    }
    fn query_5m_k(
        &mut self,
        code: SecurityId,
        start: TradeDate,
        end: TradeDate,
    ) -> Result<Vec<BaoStockMinuteBar>, IngestError> {
        let args = format!(
            "{}\x01date,time,code,open,high,low,close,volume,amount,adjustflag\x01{start}\x01{end}\x015\x013",
            bs_code(code)
        );
        self.pages(
            ("95", "96", "query_history_k_data_plus", 2000),
            &args,
            |r, _| parse_5m_row(code, r),
        )
    }
    fn query_dividend(
        &mut self,
        code: SecurityId,
        year: i32,
    ) -> Result<Vec<BaoStockDividendRow>, IngestError> {
        self.pages(
            ("13", "14", "query_dividend_data", 200),
            &format!("{}\x01{year}\x01report", bs_code(code)),
            |r, cols| {
                let field = |key: &str| {
                    cols.iter()
                        .position(|s| s.eq_ignore_ascii_case(key))
                        .and_then(|i| r.get(i))
                        .map(String::as_str)
                        .ok_or_else(|| {
                            parse_err(
                                "baostock_dividend",
                                format!("missing dividend column {key}"),
                            )
                        })
                };
                let date = |key| crate::parse_date_opt(field(key)?);
                let dec = |key| -> Result<Decimal, IngestError> {
                    let v = field(key)?;
                    Ok(if v.is_empty() {
                        Decimal::ZERO
                    } else {
                        parse_decimal_exact(v)?
                    })
                };
                if field("code")? != bs_code(code) {
                    return Err(parse_err("baostock_dividend", "dividend security mismatch"));
                }
                Ok(Some(BaoStockDividendRow {
                    security_id: code,
                    pre_notice_date: date("dividPreNoticeDate")?,
                    agm_date: date("dividAgmPumDate")?,
                    plan_announce_date: date("dividPlanAnnounceDate")?,
                    plan_date: date("dividPlanDate")?,
                    regist_date: date("dividRegistDate")?,
                    operate_date: date("dividOperateDate")?,
                    pay_date: date("dividPayDate")?,
                    stock_market_date: date("dividStockMarketDate")?,
                    cash_div_per_share_pre_tax: dec("dividCashPsBeforeTax")?,
                    cash_div_note: field("dividCashStock")?.into(),
                    bonus_note: field("dividStocksPs")?.into(),
                    reserve_to_stock_per_share: dec("dividReserveToStockPs")?,
                }))
            },
        )
    }
    fn query_stock_industry(
        &mut self,
        code: Option<SecurityId>,
    ) -> Result<Vec<BaoStockIndustryRow>, IngestError> {
        self.pages(
            ("59", "60", "query_stock_industry", 2000),
            &format!("{}\x01", code.map(bs_code).unwrap_or_default()),
            |r, _| {
                let [date, symbol, name, industry, classification] = r else {
                    return Err(invalid("invalid industry row"));
                };
                let (ex, c) = symbol.split_once('.').ok_or_else(|| invalid(symbol))?;
                if ex.eq_ignore_ascii_case("bj") {
                    return Ok(None);
                }
                Ok(Some(BaoStockIndustryRow {
                    update_date: crate::parse_date_opt(date)?,
                    security_id: format!("{c}.{}", ex.to_uppercase()).parse()?,
                    code_name: name.clone(),
                    industry: industry.clone(),
                    classification: classification.clone(),
                }))
            },
        )
    }
}
pub(crate) fn bs_code(id: SecurityId) -> String {
    let (code, ex) = id
        .to_string()
        .split_once('.')
        .map(|(a, b)| (a.to_owned(), b.to_lowercase()))
        .unwrap();
    format!("{ex}.{code}")
}
fn parse_5m_row(code: SecurityId, r: &[String]) -> Result<Option<BaoStockMinuteBar>, IngestError> {
    let [
        date,
        time,
        symbol,
        open,
        high,
        low,
        close,
        volume,
        amount,
        _adj,
    ] = r
    else {
        return Err(invalid(format!("invalid 5m row len {}", r.len())));
    };
    if symbol != &bs_code(code) {
        return Err(invalid(format!("5m security mismatch: {symbol}")));
    }
    if time.len() < 12 {
        return Err(invalid(format!("invalid 5m timestamp: {time}")));
    }
    let hh: i32 = time[8..10]
        .parse()
        .map_err(|_| invalid(format!("invalid 5m hour: {time}")))?;
    let mm: i32 = time[10..12]
        .parse()
        .map_err(|_| invalid(format!("invalid 5m minute: {time}")))?;
    let dec = |raw: &str| -> Result<Decimal, IngestError> {
        if raw.is_empty() {
            Ok(Decimal::ZERO)
        } else {
            Ok(parse_decimal_exact(raw)?)
        }
    };
    let vol = if volume.is_empty() {
        0_i64
    } else {
        volume
            .parse::<i64>()
            .map_err(|_| invalid(format!("invalid 5m volume: {volume}")))?
    };
    Ok(Some(BaoStockMinuteBar {
        security_id: code,
        trade_date: date.parse()?,
        bar_time: hh * 100 + mm,
        open: dec(open)?,
        high: dec(high)?,
        low: dec(low)?,
        close: dec(close)?,
        volume: vol,
        amount: dec(amount)?,
    }))
}
pub fn decode_baostock_frame(
    bytes: &[u8],
    expected_kind: &str,
) -> Result<Vec<String>, IngestError> {
    let frame = bytes
        .strip_suffix(END.as_bytes())
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "missing terminator"))?;
    let header = frame
        .get(..21)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short frame"))?;
    let (actual_kind, len) = parse_header(header)?;
    if !matches!(actual_kind, "96" | "99" | "9B" | "9D") {
        let text = std::str::from_utf8(bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        return Ok(response_fields(text, expected_kind)?
            .into_iter()
            .map(str::to_owned)
            .collect());
    }
    if actual_kind != expected_kind {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected BaoStock frame kind {actual_kind}, expected {expected_kind}"),
        )
        .into());
    }
    let body = frame[21..]
        .get(..len)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated zlib data"))?;
    let mut plain = String::new();
    flate2::read::ZlibDecoder::new(body)
        .take(32 * 1024 * 1024 + 1)
        .read_to_string(&mut plain)?;
    if plain.len() > 32 * 1024 * 1024 {
        return Err(
            io::Error::new(io::ErrorKind::InvalidData, "oversized inflated response").into(),
        );
    }
    let fields: Vec<_> = plain.split('\x01').map(str::to_owned).collect();
    if fields[0] != "0" {
        let refs: Vec<_> = fields.iter().map(String::as_str).collect();
        return Err(classify_baostock_error(&refs));
    }
    Ok(fields)
}
impl TcpBaoStockClient {
    fn pages<T>(
        &mut self,
        (req, resp, method, size): (&str, &str, &str, usize),
        args: &str,
        mut parse: impl FnMut(&[String], &[&str]) -> Result<Option<T>, IngestError>,
    ) -> Result<Vec<T>, IngestError> {
        #[derive(Deserialize)]
        struct Records {
            record: Vec<Vec<String>>,
        }
        let mut rows = Vec::new();
        for page in 1usize.. {
            let body = format!("{method}\x01anonymous\x01{page}\x01{size}\x01{args}");
            let f = self.call(req, &body, |bytes| decode_baostock_frame(bytes, resp))?;
            if f.get(4).and_then(|s| s.parse().ok()) != Some(page) {
                return Err(invalid("unexpected page number"));
            }
            let records = f.get(6).ok_or_else(|| invalid("missing records"))?;
            if records.trim().is_empty() {
                break;
            }
            let records: Records = serde_json::from_str(records)?;
            let count = records.record.len();
            let cols: Vec<_> = f.last().unwrap().split(',').map(str::trim).collect();
            for r in records.record {
                if let Some(row) = parse(&r, &cols)? {
                    rows.push(row);
                }
            }
            if count < size {
                break;
            }
        }
        Ok(rows)
    }
}
impl Drop for TcpBaoStockClient {
    fn drop(&mut self) {
        if !self.connected {
            return;
        }
        let body = format!(
            "logout\x01anonymous\x01{}",
            chrono::Local::now().format("%Y%m%d%H%M%S%3f")
        );
        let _ = self
            .stream
            .write_all(baostock_request("02", &body).as_bytes());
    }
}

pub fn fetch_baostock_year_snapshots(
    client: &mut dyn BaoStockTransport,
    index_id: SecurityId,
    year: i32,
    list_date: TradeDate,
    cutoff_date: TradeDate,
) -> Result<Vec<BaoStockSnapshot>, IngestError> {
    let kind = BaoStockIndexKind::from_index_id(index_id)
        .ok_or_else(|| invalid(format!("unsupported index {index_id}")))?;
    let start = baostock_floor(list_date)?.max(TradeDate::from_ymd(year, 1, 1)?);
    let end = cutoff_date.min(TradeDate::from_ymd(year, 12, 31)?);
    if end < start {
        return Ok(vec![]);
    }
    let mut dates = Vec::new();
    let mut anchors = BTreeSet::new();
    let mut month = 0;
    let mut date = start;
    loop {
        let monday = date.as_naive_date().weekday() == Weekday::Mon;
        if monday || date == start || date == end {
            if date == start
                || date == end
                || (monday
                    && (month != date.month()
                        || end.days_since_epoch() - date.days_since_epoch() < 7))
            {
                anchors.insert(dates.len());
            }
            if monday {
                month = date.month()
            }
            dates.push(date);
        }
        if date == end {
            break;
        }
        date = date.next_day()?;
    }
    let mut cache = BTreeMap::new();
    for &i in &anchors {
        cache.insert(i, client.query_index_stocks(kind, dates[i])?);
    }
    let anchors: Vec<_> = anchors.into_iter().collect();
    let mut pending: Vec<_> = anchors.windows(2).map(|p| (p[0], p[1])).collect();
    while let Some((i, j)) = pending.pop() {
        if j - i <= 1 || cache[&i].codes == cache[&j].codes {
            continue;
        }
        let mid = i + (j - i) / 2;
        cache.insert(mid, client.query_index_stocks(kind, dates[mid])?);
        pending.extend([(i, mid), (mid, j)]);
    }
    let nonempty = cache.values().any(|s| !s.codes.is_empty());
    Ok(cache
        .into_values()
        .filter(|s| !nonempty || !s.codes.is_empty())
        .collect())
}

#[cfg(test)]
mod dirty_rows {
    use super::*;

    fn parse(row: &str) -> Result<Option<BaoStockDailyBar>, IngestError> {
        let fields: Vec<String> = row.split(',').map(str::to_owned).collect();
        let code = format!("{}.SZ", &fields[1][3..]).parse()?;
        parse_daily_row(code, &fields)
    }

    #[test]
    fn skips_placeholder_between_valid_rows() {
        let rows = [
            "2018-12-25,sz.000022,3,3,3,3,3,1,3,3,1,0",
            "2018-12-26,sz.000022,,,,,,,,3,0,0",
            "2018-12-27,sz.000022,3,3,3,3,3,1,3,3,1,0",
        ];
        let dates: Vec<_> = rows
            .into_iter()
            .filter_map(|r| parse(r).unwrap())
            .map(|row| row.trade_date.to_string())
            .collect();
        assert_eq!(dates, ["2018-12-25", "2018-12-27"]);
    }

    #[test]
    fn normalizes_flat_row_with_missing_turnover() {
        let row = parse("1995-02-07,sz.001872,3.6200,3.6200,3.6200,3.6200,3.6200,,,3,1,0")
            .unwrap()
            .unwrap();
        assert_eq!(
            (row.trade_status, row.volume, row.amount),
            (TradeStatus::Suspended, 0, Decimal::ZERO)
        );
    }

    #[test]
    fn rejects_nonflat_trading_row_without_volume() {
        assert!(
            matches!(parse("1995-02-07,sz.001872,3,4,3,4,3,,,3,1,0"), Err(IngestError::Parse { source, .. }) if source == "baostock_daily")
        );
    }

    #[test]
    fn parses_5m_row_and_rejects_bad_inputs() {
        let id: SecurityId = "600000.SH".parse().unwrap();
        let row: Vec<String> =
            "2026-12-18,20261218093500000,sh.600000,10.0,10.2,9.9,10.1,12300,124230.0,3"
                .split(',')
                .map(str::to_owned)
                .collect();
        let parsed = parse_5m_row(id, &row).unwrap().unwrap();
        assert_eq!(parsed.bar_time, 935);
        assert_eq!(parsed.volume, 12_300);
        assert_eq!(parsed.close, parse_decimal_exact("10.1").unwrap());

        assert!(parse_5m_row(id, &row[..5]).is_err());
        let mut wrong_code = row.clone();
        wrong_code[2] = "sz.000001".into();
        assert!(parse_5m_row(id, &wrong_code).is_err());
        let mut bad_time = row;
        bad_time[1] = "bad".into();
        assert!(parse_5m_row(id, &bad_time).is_err());
    }
}

#[cfg(test)]
mod rate_limit_tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ErrorFrameStream {
        frame: Vec<u8>,
        cursor: usize,
        requests: Arc<AtomicUsize>,
    }

    impl Read for ErrorFrameStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let rem = &self.frame[self.cursor..];
            let n = rem.len().min(buf.len());
            buf[..n].copy_from_slice(&rem[..n]);
            self.cursor += n;
            Ok(n)
        }
    }

    impl Write for ErrorFrameStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            self.cursor = 0;
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn zlib_error_frame(kind: &str, code: &str, msg: &str) -> Vec<u8> {
        use flate2::{Compression, write::ZlibEncoder};
        let body = format!("{code}\x01{msg}");
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
        enc.write_all(body.as_bytes()).unwrap();
        let compressed = enc.finish().unwrap();
        let mut frame = format!("00.9.30\x01{kind}\x01{:010}", compressed.len()).into_bytes();
        frame.extend_from_slice(&compressed);
        frame.extend_from_slice(END.as_bytes());
        frame
    }

    #[test]
    fn blacklist_error_is_non_retryable_and_never_reconnects() {
        let err = classify_baostock_error(&["10001011", "用户被列入黑名单"]);
        assert!(matches!(err, IngestError::Parse { ref source, .. } if source == "baostock"));
        assert!(is_baostock_blacklisted(&err));

        let msg_only = classify_baostock_error(&["99999999", "IP in BLACKLIST"]);
        assert!(matches!(msg_only, IngestError::Parse { .. }));
        assert!(is_baostock_blacklisted(&msg_only));

        let session_err = classify_baostock_error(&["10001001", "用户未登录"]);
        assert!(matches!(session_err, IngestError::Io(_)));
        assert!(!is_baostock_blacklisted(&session_err));

        let requests = Arc::new(AtomicUsize::new(0));
        let reconnects = Arc::new(AtomicUsize::new(0));
        let frame = zlib_error_frame("96", "10001011", "用户被列入黑名单");
        let stream = ErrorFrameStream {
            frame: frame.clone(),
            cursor: 0,
            requests: Arc::clone(&requests),
        };
        let reconnect_counter = Arc::clone(&reconnects);
        let req_counter = Arc::clone(&requests);
        let mut client = TcpBaoStockClient::with_reconnector(stream, move || {
            reconnect_counter.fetch_add(1, Ordering::SeqCst);
            Ok(ErrorFrameStream {
                frame: frame.clone(),
                cursor: 0,
                requests: Arc::clone(&req_counter),
            })
        });
        let id: SecurityId = "600000.SH".parse().unwrap();
        let d: TradeDate = "2024-01-02".parse().unwrap();
        let call_err = client.query_daily_k(id, d, d).unwrap_err();
        assert!(is_baostock_blacklisted(&call_err));
        assert!(matches!(call_err, IngestError::Parse { .. }));
        assert_eq!(reconnects.load(Ordering::SeqCst), 0);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn global_pacer_enforces_spacing_and_default_interval_is_200ms() {
        assert_eq!(BAOSTOCK_MIN_INTERVAL_MS, 200);
        if std::env::var_os(BAOSTOCK_MIN_INTERVAL_ENV).is_none() {
            assert_eq!(resolved_baostock_min_interval_ms(), 200);
        }
        pace_global_baostock_request(Duration::ZERO);
        let interval = Duration::from_millis(20);
        pace_global_baostock_request(interval);
        let start = Instant::now();
        pace_global_baostock_request(interval);
        assert!(start.elapsed() >= Duration::from_millis(15));
    }

    #[test]
    fn minute_bar_serde_default_trait_and_query_5m_wire_path() {
        struct DefaultOnlyBao;
        impl BaoStockTransport for DefaultOnlyBao {
            fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
                Ok(BaoStockSnapshot {
                    query_date: date,
                    update_date: None,
                    codes: BTreeSet::new(),
                })
            }
        }
        let id: SecurityId = "600000.SH".parse().unwrap();
        let d: TradeDate = "2026-12-18".parse().unwrap();
        assert!(DefaultOnlyBao.query_5m_k(id, d, d).is_err());

        // Empty volume/amount fields parse cleanly to 0 / ZERO.
        let empty_row: Vec<String> =
            "2026-12-18,20261218093500000,sh.600000,10.0,10.0,10.0,10.0,,,3"
                .split(',')
                .map(str::to_owned)
                .collect();
        let empty_bar = parse_5m_row(id, &empty_row).unwrap().unwrap();
        assert_eq!(empty_bar.volume, 0);
        assert_eq!(empty_bar.amount, Decimal::ZERO);

        // Serde round-trip of BaoStockMinuteBar.
        let json = serde_json::to_vec(&empty_bar).unwrap();
        let decoded: BaoStockMinuteBar = serde_json::from_slice(&json).unwrap();
        assert_eq!(decoded, empty_bar);

        // Valid zlib-compressed "96" response for query_5m_k.
        use flate2::{Compression, write::ZlibEncoder};
        let records = serde_json::json!({
            "record": [["2026-12-18", "20261218093500000", "sh.600000", "10.0", "10.2", "9.9", "10.1", "12300", "124230.0", "3"]]
        })
        .to_string();
        let body = format!(
            "0\x01success\x0196\x01100\x011\x012000\x01{records}\x01date,time,code,open,high,low,close,volume,amount,adjustflag"
        );
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
        enc.write_all(body.as_bytes()).unwrap();
        let compressed = enc.finish().unwrap();
        let mut frame = format!("00.9.30\x0196\x01{:010}", compressed.len()).into_bytes();
        frame.extend_from_slice(&compressed);
        frame.extend_from_slice(END.as_bytes());
        let requests = Arc::new(AtomicUsize::new(0));
        let mut client = TcpBaoStockClient::from_authenticated_stream(ErrorFrameStream {
            frame,
            cursor: 0,
            requests: Arc::clone(&requests),
        });
        let bars = client.query_5m_k(id, d, d).unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].bar_time, 935);
        assert_eq!(bars[0].volume, 12_300);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }
}
