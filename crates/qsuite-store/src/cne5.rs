//! Paired offline CNE5 snapshots. An input update makes an old pair unavailable
//! for readers while retaining the immutable partitions for incremental builds.
mod codec;
mod observations;
pub use codec::*;

use std::collections::BTreeMap;

use qsuite_core::{
    Decimal, TradeDate, TradingCalendar,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind, SPEC_VERSION},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    DataStore, Manifest, PartitionedTableManifest, PublishSession, StoreError, TableEntry,
    TableSummary, YearPartition, dataset_codec::SecurityReferences, verify::check_physical_layout,
};

const EXPOSURE: &str = "cne5_exposure";
const RETURN: &str = "cne5_factor_return";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cne5Source {
    pub spec_version: String,
    pub snapshot_digest: String,
    /// Annual event, daily_bar and daily_basic inputs for revision detection.
    pub years: BTreeMap<i32, String>,
    /// Inputs for the first two trading days that settle the prior year's labels.
    pub openings: BTreeMap<i32, String>,
}

fn invalid(reason: &str) -> StoreError {
    StoreError::InvariantViolation(format!("CNE5 {reason}"))
}

impl Manifest {
    /// Fixed table order. Paths, publication times and derived CNE5 tables are immaterial.
    pub fn cne5_input_source(&self) -> String {
        let t = &self.tables;
        let mut hash = Sha256::new();
        for entry in [
            &t.security_info,
            &t.security_industry,
            &t.share_capital,
            &t.corporate_action,
            &t.financial_report,
            &t.index_constituent,
            &t.index_daily_bar,
            &t.security_ownership,
            &t.forecast,
            &t.express,
            &t.share_float,
            &t.holder_trade,
            &t.repurchase,
            &t.holder_number,
        ] {
            hash.update([u8::from(entry.is_some())]);
            if let Some(entry) = entry {
                hash.update(&entry.sha256);
            }
        }
        for table in [
            &t.margin_trading,
            &t.money_flow,
            &t.pledge_stat,
            &t.fund_share,
            &t.intraday_agg_daily,
        ] {
            hash.update([u8::from(table.is_some())]);
            if let Some(table) = table {
                hash.update((table.partitions.len() as u64).to_le_bytes());
                for p in &table.partitions {
                    hash.update(p.year.to_le_bytes());
                    hash.update(&p.sha256);
                }
            }
        }
        format!("{:x}", hash.finalize())
    }

    pub fn cne5_source_hash(&self) -> Result<String, StoreError> {
        let t = &self.tables;
        let require = |name: &str| invalid(&format!("requires {name}"));
        let bytes = serde_json::to_vec(&(
            SPEC_VERSION,
            &self.latest_trade_date,
            t.trading_calendar
                .as_ref()
                .ok_or_else(|| require("trading_calendar"))?,
            t.security_info
                .as_ref()
                .ok_or_else(|| require("security_info"))?,
            t.security_industry
                .as_ref()
                .ok_or_else(|| require("security_industry"))?,
            t.share_capital
                .as_ref()
                .ok_or_else(|| require("share_capital"))?,
            t.corporate_action
                .as_ref()
                .ok_or_else(|| require("corporate_action"))?,
            t.financial_report
                .as_ref()
                .ok_or_else(|| require("financial_report"))?,
            t.daily_basic
                .as_ref()
                .ok_or_else(|| require("daily_basic"))?,
            t.daily_bar.as_ref().ok_or_else(|| require("daily_bar"))?,
        ))?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    fn cne5_pair(&self) -> Result<(&PartitionedTableManifest, &TableEntry), StoreError> {
        let t = &self.tables;
        let exp = t
            .cne5_exposure
            .as_ref()
            .ok_or_else(|| invalid("missing cne5_exposure"))?;
        let ret = t
            .cne5_factor_return
            .as_ref()
            .ok_or_else(|| invalid("missing cne5_factor_return"))?;
        if !t.cne5_source.as_ref().is_some_and(|s| {
            s.spec_version == SPEC_VERSION
                && self
                    .cne5_source_hash()
                    .is_ok_and(|d| d == s.snapshot_digest)
        }) {
            return Err(invalid(
                "stale inputs or model version, run qdata build --only cne5",
            ));
        }
        exp.validate_partitions(EXPOSURE)?;
        if exp.partitions.is_empty() || t.cne5_digests.is_empty() {
            return Err(invalid("missing exposure partitions or day digests"));
        }
        Ok((exp, ret))
    }

    pub fn cne5_available(&self) -> bool {
        self.cne5_pair().is_ok()
    }

    /// Require every trading day through settlement. A skipped regression
    /// still has an exposure digest and does not imply incomplete coverage.
    pub fn cne5_sessions<'a>(
        &self,
        calendar: &'a TradingCalendar,
        start: TradeDate,
        end: TradeDate,
    ) -> Result<&'a [TradeDate], String> {
        let dates = calendar.dates();
        let first = dates.partition_point(|&d| d < start);
        let stop = dates.partition_point(|&d| d <= end);
        if first >= stop {
            return Err("CNE5 可见交易日不足".into());
        }
        let sessions = &dates[first..stop];
        for date in sessions {
            if !self.tables.cne5_digests.contains_key(date) {
                return Err(format!(
                    "CNE5 预计算未覆盖交易日 {date}，请运行 qdata build --only cne5"
                ));
            }
        }
        Ok(sessions)
    }
}

impl PublishSession<'_> {
    pub fn stage_cne5_year(
        &mut self,
        year: i32,
        rows: &[Cne5ExposureRow],
    ) -> Result<YearPartition, StoreError> {
        if rows.is_empty() || rows.iter().any(|r| r.trade_date.year() != year) {
            return Err(invalid("empty or wrong-year partition"));
        }
        let entry = self.stage_file(
            "data/cne5_exposure",
            &format!("{year:04}"),
            rows.len() as u64,
            |path| write_cne5_exposure_parquet(path, rows),
        )?;
        Ok(YearPartition {
            year,
            path: entry.path,
            row_count: entry.row_count,
            byte_size: entry.byte_size,
            sha256: entry.sha256,
        })
    }

    pub fn stage_cne5_returns(
        &mut self,
        rows: &[Cne5FactorReturnRow],
    ) -> Result<TableEntry, StoreError> {
        self.stage_file(crate::DATA_DIR, RETURN, rows.len() as u64, |path| {
            write_cne5_factor_return_parquet(path, rows)
        })
    }
}

impl DataStore {
    fn cne5_year(&self, part: &YearPartition) -> Result<Vec<Cne5ExposureRow>, StoreError> {
        let opened = self.open_verified_file(&part.path, part.byte_size, &part.sha256)?;
        check_physical_layout(&opened.path)?;
        let rows = read_cne5_exposure_parquet(&opened.path)?;
        if rows.is_empty()
            || rows.len() as u64 != part.row_count
            || rows.iter().any(|r| r.trade_date.year() != part.year)
        {
            return Err(invalid("exposure row count or year mismatch"));
        }
        Ok(rows)
    }

    pub fn read_cne5_exposure_year(&self, year: i32) -> Result<Vec<Cne5ExposureRow>, StoreError> {
        let m = self.read_manifest()?;
        let (table, _) = m.cne5_pair()?;
        let Some(part) = table.partitions.iter().find(|p| p.year == year) else {
            return Ok(Vec::new());
        };
        self.cne5_year(part)
    }

    fn cne5_returns(&self, entry: &TableEntry) -> Result<Vec<Cne5FactorReturnRow>, StoreError> {
        let opened = self.open_verified_file(&entry.path, entry.byte_size, &entry.sha256)?;
        check_physical_layout(&opened.path)?;
        let rows = read_cne5_factor_return_parquet(&opened.path)?;
        if rows.len() as u64 != entry.row_count {
            return Err(invalid("return row count mismatch"));
        }
        Ok(rows)
    }

    pub fn read_cne5_factor_return(&self) -> Result<Vec<Cne5FactorReturnRow>, StoreError> {
        let m = self.read_manifest()?;
        let (_, entry) = m.cne5_pair()?;
        self.cne5_returns(entry)
    }

    pub fn verify_cne5(&self) -> Result<Vec<TableSummary>, StoreError> {
        self.inspect_cne5(&self.read_manifest()?)
    }

    pub(crate) fn inspect_cne5(&self, m: &Manifest) -> Result<Vec<TableSummary>, StoreError> {
        let (table, entry) = m.cne5_pair()?;
        let calendar = self.read_calendar_from_manifest(m)?;
        let securities = SecurityReferences::new(&self.read_security_from_manifest(m)?);
        let mut counts = BTreeMap::new();
        let mut latest = None;
        let mut day_count = 0;
        for part in &table.partitions {
            let mut sums = BTreeMap::new();
            for r in self.cne5_year(part)? {
                securities.check(EXPOSURE, r.security_id, false)?;
                if !calendar.contains(r.trade_date)
                    || !m.tables.cne5_digests.contains_key(&r.trade_date)
                {
                    return Err(invalid("invalid observation date or missing digest"));
                }
                latest = latest.max(Some(r.trade_date));
                let total = sums.entry(r.trade_date).or_insert(Decimal::ZERO);
                *total += Decimal::from_f64_retain(r.est_weight)
                    .ok_or_else(|| invalid("invalid weight"))?;
                for (kind, label) in [
                    (Cne5ReturnKind::C2c, r.specific_ret_c2c),
                    (Cne5ReturnKind::O2o, r.specific_ret_o2o),
                ] {
                    if label.is_some() {
                        *counts.entry((r.trade_date, kind)).or_insert(0) +=
                            i32::from(r.in_est_universe);
                    }
                }
            }
            day_count += sums.len();
            if sums
                .values()
                .any(|sum| !sum.is_zero() && (*sum - Decimal::ONE).abs() > Decimal::new(1, 10))
            {
                return Err(invalid("daily regression weights must sum to one"));
            }
        }
        table.validate_latest(EXPOSURE, latest)?;
        if day_count != m.tables.cne5_digests.len()
            || m.tables.cne5_digests.values().flatten().any(|s| {
                s.len() != 64
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            })
        {
            return Err(invalid("invalid day digests"));
        }
        for row in self.cne5_returns(entry)? {
            let date = row.trade_date;
            let mut settlement = calendar.next_trade_date(date);
            if row.ret_kind == Cne5ReturnKind::O2o {
                settlement = settlement.and_then(|d| calendar.next_trade_date(d));
            }
            if settlement.is_none()
                || settlement > latest
                || counts.remove(&(date, row.ret_kind)) != Some(row.sample_count)
            {
                return Err(invalid(
                    "factor return settlement date or sample count mismatch",
                ));
            }
        }
        if !counts.is_empty() {
            return Err(invalid("residual without matching factor return"));
        }
        Ok(vec![
            TableSummary {
                name: EXPOSURE.into(),
                row_count: table.row_count,
                byte_size: table.partitions.iter().map(|p| p.byte_size).sum(),
                partitions: table.partitions.len(),
            },
            TableSummary {
                name: RETURN.into(),
                row_count: entry.row_count,
                byte_size: entry.byte_size,
                partitions: 1,
            },
        ])
    }
}
