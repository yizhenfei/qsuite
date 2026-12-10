use std::{
    error::Error,
    fs,
    io::{self, Write},
    path::Path,
};

use qsuite_store::{DataStore, HASH_PREFIX_LEN, Manifest, StoreError};

pub(crate) fn status(store: &DataStore, out: &mut impl Write) -> Result<(), Box<dyn Error>> {
    match store.read_manifest() {
        Ok(m) => print_manifest(m, out)?,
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

fn print_manifest(m: Manifest, out: &mut impl Write) -> io::Result<()> {
    writeln!(
        out,
        "schema_version={} generated_at={} calendar_start_date={} latest_trade_date={}",
        m.schema_version, m.generated_at, m.calendar_start_date, m.latest_trade_date
    )?;
    let t = m.tables;
    for (name, table) in [
        ("trading_calendar", t.trading_calendar),
        ("security_info", t.security_info),
        ("security_industry", t.security_industry),
        ("share_capital", t.share_capital),
        ("etf_nav", t.etf_nav),
        ("corporate_action", t.corporate_action),
        ("index_daily_bar", t.index_daily_bar),
        ("index_constituent", t.index_constituent),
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
    if let Some(d) = t.daily_bar {
        let total: u128 = d.partitions.iter().map(|p| u128::from(p.byte_size)).sum();
        writeln!(
            out,
            "daily_bar: partitions={} row_count={} byte_size={total}",
            d.partitions.len(),
            d.row_count
        )?;
        for p in d.partitions {
            writeln!(
                out,
                "  year={} path={} row_count={} byte_size={} sha256={:.HASH_PREFIX_LEN$}",
                p.year, p.path, p.row_count, p.byte_size, p.sha256
            )?;
        }
    } else {
        writeln!(out, "daily_bar: absent")?;
    }
    Ok(())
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
                self.scan(&entry.path())?;
            } else if kind.is_file() {
                self.bytes += entry.metadata()?.len();
                if entry
                    .file_name()
                    .as_encoded_bytes()
                    .ends_with(b".meta.json")
                {
                    self.meta += 1;
                } else {
                    self.payloads += 1;
                }
            }
        }
        Ok(())
    }
}
