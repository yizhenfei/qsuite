use std::collections::{BTreeMap, HashMap};

use qsuite_core::{
    BarInterval, CryptoInstrument, CryptoInstrumentId, CryptoKline, CryptoTradeStatus, Decimal,
};
use serde::Serialize;

use crate::crypto::manifest::CryptoManifest;
use crate::crypto::store::CryptoDataStore;
use crate::error::StoreError;
use crate::store::verify_file_integrity;

/// Summary report emitted by [`verify_crypto`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CryptoVerifyReport {
    pub schema_version: u32,
    pub cutoff_time_utc: String,
    pub instrument_count: usize,
    pub funding_rate_rows: usize,
    pub kline_rows: BTreeMap<String, usize>,
    pub mark_index_rows: BTreeMap<String, usize>,
    pub oi_metrics_rows: BTreeMap<String, usize>,
    pub verified_files: usize,
}

/// Runs all 6 mandatory crypto snapshot invariants offline against a published `CryptoDataStore`.
pub fn verify_crypto(store: &CryptoDataStore) -> Result<CryptoVerifyReport, StoreError> {
    store.with_read_lock(|| {
        let manifest = store.read_manifest()?;
        let verified_files = {
            let refs = manifest.referenced_files();
            for &(rel, expected_size, expected_sha) in &refs {
                verify_file_integrity(store.root(), rel, expected_size, expected_sha)?;
            }
            refs.len()
        };

        let instruments = store.read_instruments(&manifest)?;
        let inst_map: HashMap<CryptoInstrumentId, &CryptoInstrument> = instruments
            .iter()
            .map(|inst| (inst.instrument_id, inst))
            .collect();

        // 1. Verify funding rates
        let funding_rates = store.read_funding_rates(&manifest)?;
        for fr in &funding_rates {
            if !inst_map.contains_key(&fr.instrument_id) {
                return Err(StoreError::InvariantViolation(format!(
                    "funding rate references unknown instrument {}",
                    fr.instrument_id
                )));
            }
            fr.validate()?;
        }

        // 2. Verify klines per interval + grid continuity + cross-interval rollup conservation
        let mut kline_rows = BTreeMap::new();
        let m1_klines = store.read_klines(&manifest, BarInterval::M1, None)?;
        let mut m1_by_inst: HashMap<CryptoInstrumentId, Vec<CryptoKline>> = HashMap::new();
        for bar in &m1_klines {
            let inst = inst_map.get(&bar.instrument_id).ok_or_else(|| {
                StoreError::InvariantViolation(format!(
                    "kline references unknown instrument {}",
                    bar.instrument_id
                ))
            })?;
            bar.validate(BarInterval::M1, inst.tick_size)?;
            m1_by_inst
                .entry(bar.instrument_id)
                .or_default()
                .push(bar.clone());
        }
        verify_dense_grid("crypto_kline/1m", BarInterval::M1, &m1_klines, |r| {
            (r.instrument_id, r.open_time_ms)
        })?;
        if manifest.tables.crypto_kline.contains_key("1m") {
            kline_rows.insert("1m".to_owned(), m1_klines.len());
        }

        for iv in [
            BarInterval::M15,
            BarInterval::H1,
            BarInterval::H4,
            BarInterval::D1,
        ] {
            if !manifest.tables.crypto_kline.contains_key(iv.as_str()) {
                continue;
            }
            let bars = store.read_klines(&manifest, iv, None)?;
            for bar in &bars {
                let inst = inst_map.get(&bar.instrument_id).ok_or_else(|| {
                    StoreError::InvariantViolation(format!(
                        "kline/{iv} references unknown instrument {}",
                        bar.instrument_id
                    ))
                })?;
                bar.validate(iv, inst.tick_size)?;
            }
            verify_dense_grid(&format!("crypto_kline/{iv}"), iv, &bars, |r| {
                (r.instrument_id, r.open_time_ms)
            })?;
            if !m1_klines.is_empty() {
                verify_kline_rollup_conservation(iv, &m1_by_inst, &bars)?;
            }
            kline_rows.insert(iv.as_str().to_owned(), bars.len());
        }

        // 3. Verify mark/index klines
        let mut mark_index_rows = BTreeMap::new();
        for &iv in &BarInterval::KLINE_INTERVALS {
            if !manifest.tables.crypto_mark_index.contains_key(iv.as_str()) {
                continue;
            }
            let rows = store.read_mark_index(&manifest, iv, None)?;
            for r in &rows {
                if !inst_map.contains_key(&r.instrument_id) {
                    return Err(StoreError::InvariantViolation(format!(
                        "mark_index/{iv} references unknown instrument {}",
                        r.instrument_id
                    )));
                }
                r.validate(iv)?;
            }
            verify_dense_grid(&format!("crypto_mark_index/{iv}"), iv, &rows, |r| {
                (r.instrument_id, r.open_time_ms)
            })?;
            mark_index_rows.insert(iv.as_str().to_owned(), rows.len());
        }

        // 4. Verify OI metrics
        let mut oi_metrics_rows = BTreeMap::new();
        for &iv in &BarInterval::OI_INTERVALS {
            if !manifest.tables.crypto_oi_metrics.contains_key(iv.as_str()) {
                continue;
            }
            let rows = store.read_oi_metrics(&manifest, iv, None)?;
            for r in &rows {
                if !inst_map.contains_key(&r.instrument_id) {
                    return Err(StoreError::InvariantViolation(format!(
                        "oi_metrics/{iv} references unknown instrument {}",
                        r.instrument_id
                    )));
                }
                r.validate(iv)?;
            }
            oi_metrics_rows.insert(iv.as_str().to_owned(), rows.len());
        }

        Ok(CryptoVerifyReport {
            schema_version: manifest.schema_version,
            cutoff_time_utc: manifest.cutoff_time_utc,
            instrument_count: instruments.len(),
            funding_rate_rows: funding_rates.len(),
            kline_rows,
            mark_index_rows,
            oi_metrics_rows,
            verified_files,
        })
    })
}

fn verify_dense_grid<T>(
    label: &str,
    interval: BarInterval,
    rows: &[T],
    key: impl Fn(&T) -> (CryptoInstrumentId, i64),
) -> Result<(), StoreError> {
    let step = interval.millis();
    let mut prev: Option<(CryptoInstrumentId, i64)> = None;
    for row in rows {
        let (inst, ts) = key(row);
        if let Some((prev_inst, prev_ts)) = prev
            && prev_inst == inst
            && ts - prev_ts != step
        {
            return Err(StoreError::InvariantViolation(format!(
                "{label}: grid gap or duplicate for {inst} between {prev_ts} and {ts} (expected step {step})"
            )));
        }
        prev = Some((inst, ts));
    }
    Ok(())
}

fn verify_kline_rollup_conservation(
    interval: BarInterval,
    m1_by_inst: &HashMap<CryptoInstrumentId, Vec<CryptoKline>>,
    higher: &[CryptoKline],
) -> Result<(), StoreError> {
    let step = interval.millis();
    let mut prev_close: HashMap<CryptoInstrumentId, Decimal> = HashMap::new();
    for bar in higher {
        let m1 = m1_by_inst.get(&bar.instrument_id).ok_or_else(|| {
            StoreError::InvariantViolation(format!(
                "missing 1m source bars for {} while verifying {interval}",
                bar.instrument_id
            ))
        })?;
        let start = m1.partition_point(|b| b.open_time_ms < bar.open_time_ms);
        let end = m1.partition_point(|b| b.open_time_ms < bar.open_time_ms + step);
        let expected_count = (step / BarInterval::M1.millis()) as usize;
        let slice = &m1[start..end];
        if slice.len() != expected_count {
            return Err(StoreError::InvariantViolation(format!(
                "crypto_kline/{interval} {}@{}: expected {expected_count} 1m sub-bars, found {}",
                bar.instrument_id,
                bar.open_time_ms,
                slice.len()
            )));
        }
        let mut vol = Decimal::ZERO;
        let mut amt = Decimal::ZERO;
        let mut cnt = 0_i64;
        let mut tbv = Decimal::ZERO;
        let mut tbq = Decimal::ZERO;
        let mut open = None;
        let mut close = None;
        let mut high = None;
        let mut low = None;
        for sub in slice {
            vol += sub.volume;
            amt += sub.quote_amount;
            cnt += sub.trade_count;
            tbv += sub.taker_buy_volume;
            tbq += sub.taker_buy_quote_amount;
            if sub.trade_status == CryptoTradeStatus::Trading {
                if open.is_none() {
                    open = Some(sub.open);
                }
                close = Some(sub.close);
                high = Some(high.map_or(sub.high, |h: Decimal| h.max(sub.high)));
                low = Some(low.map_or(sub.low, |l: Decimal| l.min(sub.low)));
            }
        }
        let (exp_status, exp_o, exp_h, exp_l, exp_c) = match (open, high, low, close) {
            (Some(o), Some(h), Some(l), Some(c)) => (CryptoTradeStatus::Trading, o, h, l, c),
            _ => {
                let pc = prev_close
                    .get(&bar.instrument_id)
                    .copied()
                    .unwrap_or(slice[0].close);
                (CryptoTradeStatus::Halted, pc, pc, pc, pc)
            }
        };
        if bar.trade_status != exp_status
            || bar.open != exp_o
            || bar.high != exp_h
            || bar.low != exp_l
            || bar.close != exp_c
            || bar.volume != vol
            || bar.quote_amount != amt
            || bar.trade_count != cnt
            || bar.taker_buy_volume != tbv
            || bar.taker_buy_quote_amount != tbq
        {
            return Err(StoreError::InvariantViolation(format!(
                "crypto_kline/{interval} {}@{}: rollup conservation mismatch against 1m sub-bars",
                bar.instrument_id, bar.open_time_ms
            )));
        }
        prev_close.insert(bar.instrument_id, bar.close);
    }
    Ok(())
}

/// Validates a manifest file path in a read-only pass (used by `gc` and CAS checks).
pub fn verify_crypto_manifest_only(store: &CryptoDataStore) -> Result<CryptoManifest, StoreError> {
    store.read_manifest()
}
