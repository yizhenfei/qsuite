use super::constituent_sources::invalid;
use crate::IngestError;
use chrono::{Datelike, Weekday};
use qsuite_core::{SecurityId, TradeDate};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    thread,
    time::{Duration, Instant},
};

pub const BAOSTOCK_HOST: &str = "public-api.baostock.com";
pub const BAOSTOCK_PORT: u16 = 10030;
pub const BAOSTOCK_START_DATE: &str = "2006-01-02";
pub const BAOSTOCK_MIN_INTERVAL_MS: u64 = 100;
const END: &str = "<![CDATA[]]>\n";
const TIMEOUT: Duration = Duration::from_secs(15);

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
pub trait BaoStockTransport: Send {
    fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError>;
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
fn response_fields<'a>(frame: &'a str, kind: &str) -> Result<Vec<&'a str>, IngestError> {
    let frame = frame
        .strip_suffix(END)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated BaoStock frame"))?;
    let (packet, checksum) = frame
        .rsplit_once('\x01')
        .ok_or_else(|| invalid("missing BaoStock checksum"))?;
    if checksum.parse::<u32>().ok() != Some(crc32_ieee(packet.as_bytes())) {
        return Err(
            io::Error::new(io::ErrorKind::InvalidData, "BaoStock checksum mismatch").into(),
        );
    }
    let header = packet
        .get(..21)
        .ok_or_else(|| invalid("short BaoStock header"))?;
    if header.split('\x01').nth(1) != Some(kind) {
        return Err(invalid(format!("unexpected BaoStock header {header:?}")));
    }
    let body = &packet[21..];
    if header.get(11..).and_then(|n| n.parse::<usize>().ok()) != Some(body.chars().count()) {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "BaoStock body length mismatch",
        )
        .into());
    }
    let fields: Vec<_> = body.split('\x01').collect();
    if fields[0] != "0" {
        return Err(invalid(format!(
            "BaoStock {}: {:?}",
            fields[0],
            fields.get(1)
        )));
    }
    Ok(fields)
}
pub fn parse_baostock_response(
    query_date: TradeDate,
    frame: &str,
) -> Result<BaoStockSnapshot, IngestError> {
    #[derive(Deserialize)]
    struct Records {
        record: Vec<Vec<String>>,
    }
    let fields = response_fields(frame, "62")?;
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
pub struct TcpBaoStockClient {
    stream: TcpStream,
    last_query: Option<Instant>,
}
fn exchange(stream: &mut TcpStream, kind: &str, body: &str) -> Result<String, IngestError> {
    stream.write_all(baostock_request(kind, body).as_bytes())?;
    let mut bytes = Vec::new();
    let mut buf = [0; 8192];
    while !bytes.ends_with(END.as_bytes()) {
        let n = stream.read(&mut buf)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated BaoStock response",
            )
            .into());
        }
        bytes.extend_from_slice(&buf[..n]);
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(invalid("oversized BaoStock response"));
        }
    }
    String::from_utf8(bytes).map_err(|e| invalid(e.to_string()))
}
fn retry<T>(mut op: impl FnMut() -> Result<T, IngestError>) -> Result<T, IngestError> {
    for n in 1..=3 {
        match op() {
            Err(IngestError::Io(_)) => thread::sleep(Duration::from_millis(100 * n)),
            result => return result,
        }
    }
    op()
}
impl TcpBaoStockClient {
    fn login() -> Result<TcpStream, IngestError> {
        let mut error = io::Error::new(io::ErrorKind::AddrNotAvailable, BAOSTOCK_HOST);
        for addr in (BAOSTOCK_HOST, BAOSTOCK_PORT).to_socket_addrs()? {
            match TcpStream::connect_timeout(&addr, TIMEOUT) {
                Ok(mut stream) => {
                    stream.set_read_timeout(Some(TIMEOUT))?;
                    stream.set_write_timeout(Some(TIMEOUT))?;
                    response_fields(
                        &exchange(&mut stream, "00", "login\x01anonymous\x01123456\x010")?,
                        "01",
                    )?;
                    return Ok(stream);
                }
                Err(e) => error = e,
            }
        }
        Err(error.into())
    }
    pub fn connect_default() -> Result<Self, IngestError> {
        Ok(Self {
            stream: retry(Self::login)?,
            last_query: None,
        })
    }
}
impl BaoStockTransport for TcpBaoStockClient {
    fn query_hs300(&mut self, date: TradeDate) -> Result<BaoStockSnapshot, IngestError> {
        let body = format!("query_hs300_stocks\x01anonymous\x011\x012000\x01{date}");
        let mut reconnect = false;
        retry(|| {
            if reconnect {
                self.stream = Self::login()?;
            }
            reconnect = true;
            if let Some(last) = self.last_query {
                thread::sleep(
                    Duration::from_millis(BAOSTOCK_MIN_INTERVAL_MS).saturating_sub(last.elapsed()),
                );
            }
            self.last_query = Some(Instant::now());
            parse_baostock_response(date, &exchange(&mut self.stream, "61", &body)?)
        })
    }
}
impl Drop for TcpBaoStockClient {
    fn drop(&mut self) {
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
    year: i32,
    start_floor: TradeDate,
    cutoff_date: TradeDate,
) -> Result<Vec<BaoStockSnapshot>, IngestError> {
    let start = start_floor.max(TradeDate::from_ymd(year, 1, 1)?);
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
        cache.insert(i, client.query_hs300(dates[i])?);
    }
    let anchors: Vec<_> = anchors.into_iter().collect();
    let mut pending: Vec<_> = anchors.windows(2).map(|p| (p[0], p[1])).collect();
    while let Some((i, j)) = pending.pop() {
        if j - i <= 1 || cache[&i].codes == cache[&j].codes {
            continue;
        }
        let mid = i + (j - i) / 2;
        cache.insert(mid, client.query_hs300(dates[mid])?);
        pending.extend([(i, mid), (mid, j)]);
    }
    let nonempty = cache.values().any(|s| !s.codes.is_empty());
    Ok(cache
        .into_values()
        .filter(|s| !nonempty || !s.codes.is_empty())
        .collect())
}
