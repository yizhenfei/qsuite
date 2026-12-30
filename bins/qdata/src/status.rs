use std::{
    error::Error,
    fs,
    io::{self, Write},
    path::Path,
};

use qsuite_store::{DataStore, HASH_PREFIX_LEN, Manifest, StoreError};

pub(crate) fn status(store: &DataStore, out: &mut impl Write) -> Result<(), Box<dyn Error>> {
    match store.read_manifest() {
        Ok(m) => {
            print_manifest(&m, out)?;
            print_single_file_datasets(store, &m, out)?;
        }
        Err(StoreError::ManifestNotFound(_)) => writeln!(out, "manifest: not initialized")?,
        Err(e) => return Err(e.into()),
    }
    let mut stats = RawStats::default();
    stats.scan(&store.raw_dir())?;
    writeln!(
        out,
        "raw_cache: payloads={} meta={} total_bytes={}",
        stats.payloads, stats.meta, stats.bytes
    )?;
    Ok(())
}

fn print_manifest(m: &Manifest, out: &mut impl Write) -> io::Result<()> {
    writeln!(
        out,
        "schema_version={} generated_at={} calendar_start_date={} latest_trade_date={}",
        m.schema_version, m.generated_at, m.calendar_start_date, m.latest_trade_date
    )?;
    let t = &m.tables;
    for (name, table) in [
        ("trading_calendar", &t.trading_calendar),
        ("security_info", &t.security_info),
        ("security_industry", &t.security_industry),
        ("security_ownership", &t.security_ownership),
        ("share_capital", &t.share_capital),
        ("etf_nav", &t.etf_nav),
        ("corporate_action", &t.corporate_action),
        ("index_info", &t.index_info),
        ("index_daily_bar", &t.index_daily_bar),
        ("index_constituent", &t.index_constituent),
        ("future_contract", &t.future_contract),
        ("future_dominant", &t.future_dominant),
        ("cne5_factor_return", &t.cne5_factor_return),
    ] {
        if let Some(e) = table {
            writeln!(
                out,
                "{name}: path={} row_count={} byte_size={} sha256={:.HASH_PREFIX_LEN$}",
                e.path, e.row_count, e.byte_size, e.sha256
            )?;
        } else {
            writeln!(out, "{name}: absent")?;
        }
    }
    if let Some(d) = &t.daily_bar {
        let total: u128 = d.partitions.iter().map(|p| u128::from(p.byte_size)).sum();
        writeln!(
            out,
            "daily_bar: partitions={} row_count={} byte_size={total}",
            d.partitions.len(),
            d.row_count
        )?;
        for p in &d.partitions {
            writeln!(
                out,
                "  year={} path={} row_count={} byte_size={} sha256={:.HASH_PREFIX_LEN$}",
                p.year, p.path, p.row_count, p.byte_size, p.sha256
            )?;
        }
    } else {
        writeln!(out, "daily_bar: absent")?;
    }
    for (name, table) in [
        ("daily_basic", &t.daily_basic),
        ("margin_trading", &t.margin_trading),
        ("money_flow", &t.money_flow),
        ("fund_share", &t.fund_share),
        ("future_daily_bar", &t.future_daily_bar),
        ("intraday_agg_daily", &t.intraday_agg_daily),
        ("cne5_exposure", &t.cne5_exposure),
    ] {
        if let Some(table) = table {
            writeln!(
                out,
                "{name}: partitions={} row_count={} latest_trade_date={}",
                table.partitions.len(),
                table.row_count,
                table.latest_trade_date.as_deref().unwrap_or("none")
            )?;
        }
    }
    if t.cne5_exposure.is_some() || t.cne5_factor_return.is_some() {
        writeln!(out, "cne5: available={}", m.cne5_available())?;
    }
    if let Some(table) = &t.minute_bar {
        writeln!(
            out,
            "minute_bar: months={} row_count={} latest_trade_date={}",
            table.partitions.len(),
            table.row_count,
            table.latest_trade_date.as_deref().unwrap_or("none")
        )?;
    }
    if let Some(table) = &t.pledge_stat {
        writeln!(
            out,
            "pledge_stat: partitions={} row_count={} latest_end_date={}",
            table.partitions.len(),
            table.row_count,
            table.latest_trade_date.as_deref().unwrap_or("none")
        )?;
    }
    Ok(())
}

fn print_single_file_datasets(
    store: &DataStore,
    manifest: &Manifest,
    out: &mut impl Write,
) -> Result<(), Box<dyn Error>> {
    macro_rules! print_table {
        ($table:ident, $($date:ident),+) => {
            if let Some(entry) = &manifest.tables.$table {
                let dates = [$(stringify!($date)),+];
                let maxima = store.latest_dates(entry, dates)?;
                write!(out, "{}: partitions=1 row_count={}", stringify!($table), entry.row_count)?;
                for (name, date) in dates.into_iter().zip(maxima) {
                    write!(out, " latest_{name}={}", display_date(date))?;
                }
                writeln!(out)?;
            }
        };
    }
    print_table!(financial_report, end_date, ann_date);
    print_table!(forecast, end_date, ann_date);
    print_table!(express, end_date, ann_date);
    print_table!(index_weight, trade_date);
    print_table!(share_float, float_date, ann_date);
    print_table!(holder_trade, ann_date);
    print_table!(repurchase, ann_date);
    print_table!(holder_number, end_date, ann_date);
    Ok(())
}

fn display_date(date: Option<qsuite_core::TradeDate>) -> String {
    date.map_or_else(|| "none".into(), |date| date.to_string())
}

#[derive(Default)]
struct RawStats {
    payloads: u64,
    meta: u64,
    bytes: u64,
}

impl RawStats {
    fn scan(&mut self, dir: &Path) -> io::Result<()> {
        let entries = match fs::read_dir(dir) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            result => result?,
        };
        for entry in entries {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                if entry.file_name() == ".generations" {
                    continue;
                }
                self.scan(&entry.path())?;
            } else if kind.is_file() {
                self.bytes += entry.metadata()?.len();
                let name = entry.file_name();
                let name = name.as_encoded_bytes();
                if name.ends_with(b".meta.json") {
                    self.meta += 1;
                } else if name != b".write.lock"
                    && !name.ends_with(b".done.json")
                    && !name.ends_with(b".lock")
                    && !name.windows(5).any(|w| w == b".tmp.")
                {
                    self.payloads += 1;
                }
            }
        }
        Ok(())
    }
}
