#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::{BTreeMap, HashMap};

use qsuite_core::{
    BarInterval, BarTime, CryptoExchange, CryptoInstrumentId, CryptoProductKind, CryptoTradeStatus,
    Decimal, MarketDomain, TradeStatus,
};
use qsuite_factor::{
    BuiltinField, ColumnBuffer, FieldSet, LoadedColumns, MISSING_GROUP, MarketPanel, UniverseMask,
};
use qsuite_store::CryptoDataStore;

use crate::DataEngineError;

/// `2021-12-01T00:00:00Z` — earliest Binance Vision daily `5m` OI metrics date.
const OI_METRICS_START_MS: i64 = 1_638_316_800_000;

#[derive(Debug, Clone)]
pub struct CryptoDataRequest {
    pub interval: BarInterval,
    pub instrument_ids: Vec<CryptoInstrumentId>,
    pub start_time_ms: i64,
    pub end_time_ms: Option<i64>,
    pub warmup_bars: usize,
    pub fields: FieldSet,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CryptoFundingEvent {
    pub funding_time_ms: i64,
    pub funding_rate: f64,
    /// Optional mark price at settlement; falls back to bar `mark_close` when `None`.
    pub mark_price: Option<f64>,
}

/// Loaded crypto time-series panel ready for `qsuite-factor` and `qsuite-eval`.
#[derive(Debug, Clone)]
pub struct CryptoDataView {
    pub panel: MarketPanel,
    pub mask: UniverseMask,
    pub instrument_ids: Vec<CryptoInstrumentId>,
    pub interval: BarInterval,
    pub eval_start_idx: usize,
    pub data_cutoff_time_ms: i64,
    /// Per-bar open execution price (row-major `[T * N]`).
    pub exec_open: Vec<f64>,
    /// Per-bar VWAP execution price (clamped to `[low, high]`; equals `close` on halted/zero-volume bars).
    pub exec_vwap: Vec<f64>,
    /// Per-bar halted flag (row-major `[T * N]`).
    pub halted: Vec<bool>,
    /// Per-bar mark close price (row-major `[T * N]`; equals `close` for Spot or missing mark data).
    pub mark_close: Vec<f64>,
    /// Sorted funding settlement events per asset column (empty for Spot).
    pub funding_by_asset: Vec<Vec<CryptoFundingEvent>>,
}

impl qsuite_factor::FactorInputs for CryptoDataView {
    fn factor_inputs(&self) -> (&MarketPanel, &UniverseMask) {
        (&self.panel, &self.mask)
    }
}

fn dec_to_f64(d: Decimal) -> f64 {
    d.mantissa() as f64 / 10_f64.powi(d.scale() as i32)
}

fn year_range_for(start_ms: i64, end_ms: i64) -> Result<(i32, i32), DataEngineError> {
    let y0 = BarTime::from_millis(start_ms)
        .year_utc()
        .map_err(|e| DataEngineError::DataError(e.to_string()))?;
    let y1 = BarTime::from_millis(end_ms.saturating_sub(1).max(start_ms))
        .year_utc()
        .map_err(|e| DataEngineError::DataError(e.to_string()))?;
    Ok((y0, y1))
}

fn spot_counterpart(id: &CryptoInstrumentId) -> CryptoInstrumentId {
    id.spot_counterpart()
}

/// Loads a crypto `MarketPanel` strictly respecting Point-in-Time boundaries as of bar close `T_t + interval_ms`.
pub fn load_crypto_view(
    store: &CryptoDataStore,
    req: &CryptoDataRequest,
) -> Result<CryptoDataView, DataEngineError> {
    if req.instrument_ids.is_empty() {
        return Err(DataEngineError::InvalidConfig(
            "crypto data request requires at least one instrument_id".into(),
        ));
    }
    let step = req.interval.millis();
    if !req.interval.is_aligned(req.start_time_ms) {
        return Err(DataEngineError::InvalidConfig(format!(
            "start_time_ms {} is not aligned to {}",
            req.start_time_ms, req.interval
        )));
    }
    let manifest = store.read_manifest()?;
    if !manifest
        .tables
        .crypto_kline
        .contains_key(req.interval.as_str())
    {
        return Err(DataEngineError::DataError(format!(
            "crypto interval {} is not present in manifest",
            req.interval
        )));
    }
    let end_ms = req.end_time_ms.unwrap_or(manifest.cutoff_time_ms);
    if end_ms <= req.start_time_ms {
        return Err(DataEngineError::InvalidConfig(
            "end_time_ms must be after start_time_ms".into(),
        ));
    }
    if end_ms > manifest.cutoff_time_ms {
        return Err(DataEngineError::DataError(format!(
            "end_time_ms {end_ms} exceeds crypto manifest cutoff {}",
            manifest.cutoff_time_ms
        )));
    }
    let end_aligned = req.interval.align_floor(end_ms);
    let eval_bar_count = ((end_aligned - req.start_time_ms) / step) as usize;
    if eval_bar_count < 1 {
        return Err(DataEngineError::DataError(
            "no completed crypto bars in [start_time_ms, end_time_ms)".into(),
        ));
    }
    let load_start_ms = req
        .start_time_ms
        .saturating_sub(req.warmup_bars as i64 * step);
    let bar_times: Vec<BarTime> = (0..((end_aligned - load_start_ms) / step) as usize)
        .map(|i| BarTime::from_millis(load_start_ms + i as i64 * step))
        .collect();
    let rows = bar_times.len();
    let cols = req.instrument_ids.len();
    let cells = rows * cols;
    let eval_start_idx = ((req.start_time_ms - load_start_ms) / step) as usize;
    let ts_to_row: HashMap<i64, usize> = bar_times
        .iter()
        .enumerate()
        .map(|(i, bt)| (bt.as_millis(), i))
        .collect();

    // Load 1 extra prior bar for exact `returns` on row 0 when available.
    let kline_years = year_range_for(load_start_ms.saturating_sub(step), end_aligned)?;
    let klines = store.read_klines(&manifest, req.interval, Some(kline_years))?;
    let mut kline_by_inst: HashMap<CryptoInstrumentId, BTreeMap<i64, _>> = HashMap::new();
    for bar in klines {
        if bar.open_time_ms >= load_start_ms.saturating_sub(step) && bar.open_time_ms < end_aligned
        {
            kline_by_inst
                .entry(bar.instrument_id)
                .or_default()
                .insert(bar.open_time_ms, bar);
        }
    }

    // Read mark/index only for requested range.
    let need_mark_index = req.fields.iter().any(|f| {
        matches!(
            f,
            BuiltinField::MarkClose | BuiltinField::IndexClose | BuiltinField::PerpBasis
        )
    });
    let mut mark_by_inst: HashMap<CryptoInstrumentId, BTreeMap<i64, (f64, f64)>> = HashMap::new();
    if need_mark_index
        || req
            .instrument_ids
            .iter()
            .any(|id| id.product_kind() == CryptoProductKind::UsdtPerp)
    {
        let mi_rows = store.read_mark_index(&manifest, req.interval, Some(kline_years))?;
        for r in mi_rows {
            if r.open_time_ms >= load_start_ms && r.open_time_ms < end_aligned {
                mark_by_inst.entry(r.instrument_id).or_default().insert(
                    r.open_time_ms,
                    (
                        dec_to_f64(r.mark_close),
                        r.index_close.map_or(f64::NAN, dec_to_f64),
                    ),
                );
            }
        }
    }

    // Read funding rates (for Perp funding PnL and optional `funding_rate` feature).
    let raw_funding = store.read_funding_rates(&manifest)?;
    let mut all_funding_by_inst: HashMap<CryptoInstrumentId, Vec<CryptoFundingEvent>> =
        HashMap::new();
    for fr in raw_funding {
        all_funding_by_inst
            .entry(fr.instrument_id)
            .or_default()
            .push(CryptoFundingEvent {
                funding_time_ms: fr.funding_time_ms,
                funding_rate: dec_to_f64(fr.funding_rate),
                mark_price: fr.mark_price.map(dec_to_f64),
            });
    }
    for events in all_funding_by_inst.values_mut() {
        events.sort_by_key(|e| e.funding_time_ms);
    }

    // Read OI metrics if requested.
    let need_oi = req.fields.iter().any(|f| {
        matches!(
            f,
            BuiltinField::OpenInterest
                | BuiltinField::OpenInterestValue
                | BuiltinField::TopLsPosRatio
                | BuiltinField::TopLsAccRatio
                | BuiltinField::GlobalLsAccRatio
                | BuiltinField::TakerLsVolRatio
        )
    });
    let mut oi_by_inst: HashMap<CryptoInstrumentId, Vec<(i64, qsuite_core::CryptoOiMetrics)>> =
        HashMap::new();
    if need_oi {
        let oi_interval = if manifest
            .tables
            .crypto_oi_metrics
            .contains_key(req.interval.as_str())
        {
            req.interval
        } else {
            BarInterval::M5
        };
        let oi_step_offset = if oi_interval == BarInterval::M5 {
            0
        } else {
            oi_interval.millis()
        };
        let oi_years = year_range_for(load_start_ms.saturating_sub(step * 4), end_aligned)?;
        let oi_rows = store.read_oi_metrics(&manifest, oi_interval, Some(oi_years))?;
        for r in oi_rows {
            // Visible timestamp ensures zero lookahead: rollup bucket `b` becomes visible at `b + interval_ms`.
            let visible_ms = r.sample_time_ms + oi_step_offset;
            if visible_ms <= end_aligned {
                oi_by_inst
                    .entry(r.instrument_id)
                    .or_default()
                    .push((visible_ms, r));
            }
        }
        for vec in oi_by_inst.values_mut() {
            vec.sort_by_key(|(v, _)| *v);
        }
    }

    // Allocate core buffers & requested feature columns.
    let mut trade_status = vec![None; cells];
    let mut mask_vec = vec![false; cells];
    let mut halted = vec![true; cells];
    let mut exec_open = vec![f64::NAN; cells];
    let mut exec_vwap = vec![f64::NAN; cells];
    let mut mark_close = vec![f64::NAN; cells];
    let mut funding_by_asset = vec![Vec::new(); cols];

    let mut cols_buf: HashMap<BuiltinField, Vec<f64>> = HashMap::new();
    for &f in req.fields.iter() {
        cols_buf.insert(f, vec![f64::NAN; cells]);
    }
    let staleness_limit_ms = 2 * step.max(BarInterval::H1.millis());

    for (col, inst_id) in req.instrument_ids.iter().enumerate() {
        let Some(series) = kline_by_inst.get(inst_id) else {
            return Err(DataEngineError::DataError(format!(
                "missing klines for {inst_id} at interval {}",
                req.interval
            )));
        };
        let spot_id = spot_counterpart(inst_id);
        let spot_series = kline_by_inst.get(&spot_id);
        let mi_series = mark_by_inst.get(inst_id);
        let fr_events = if inst_id.product_kind() == CryptoProductKind::UsdtPerp {
            all_funding_by_inst
                .get(inst_id)
                .map(Vec::as_slice)
                .unwrap_or(&[])
        } else {
            &[]
        };
        funding_by_asset[col] = fr_events
            .iter()
            .copied()
            .filter(|e| e.funding_time_ms >= load_start_ms && e.funding_time_ms <= end_aligned)
            .collect();
        let oi_events = oi_by_inst.get(inst_id).map(Vec::as_slice).unwrap_or(&[]);

        let mut fr_cursor = 0_usize;
        let mut last_fr: Option<f64> = None;
        let mut oi_cursor = 0_usize;

        for (t, bt) in bar_times.iter().enumerate() {
            let open_ms = bt.as_millis();
            let close_ms = open_ms + step;
            let k = t * cols + col;
            let _ = ts_to_row.get(&open_ms);

            // Advance PIT funding cursor strictly up to `close_ms`.
            while fr_cursor < fr_events.len() && fr_events[fr_cursor].funding_time_ms <= close_ms {
                last_fr = Some(fr_events[fr_cursor].funding_rate);
                fr_cursor += 1;
            }
            if let Some(buf) = cols_buf.get_mut(&BuiltinField::FundingRate)
                && inst_id.product_kind() == CryptoProductKind::UsdtPerp
            {
                buf[k] = last_fr.unwrap_or(f64::NAN);
            }

            if let Some(bar) = series.get(&open_ms) {
                let is_trading = bar.trade_status == CryptoTradeStatus::Trading;
                let o = dec_to_f64(bar.open);
                let h = dec_to_f64(bar.high);
                let l = dec_to_f64(bar.low);
                let c = dec_to_f64(bar.close);
                let v = dec_to_f64(bar.volume);
                let amt = dec_to_f64(bar.quote_amount);
                let tbv = dec_to_f64(bar.taker_buy_volume);
                let tbq = dec_to_f64(bar.taker_buy_quote_amount);
                let vwap = if is_trading && v > 0.0 {
                    (amt / v).clamp(l, h)
                } else {
                    c
                };
                trade_status[k] = Some(if is_trading {
                    TradeStatus::Trading
                } else {
                    TradeStatus::Suspended
                });
                mask_vec[k] = is_trading;
                halted[k] = !is_trading;
                exec_open[k] = o;
                exec_vwap[k] = vwap;
                mark_close[k] = c;

                if let Some(buf) = cols_buf.get_mut(&BuiltinField::AdjOpen) {
                    buf[k] = o;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::AdjHigh) {
                    buf[k] = h;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::AdjLow) {
                    buf[k] = l;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::AdjClose) {
                    buf[k] = c;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::AdjVwap) {
                    buf[k] = vwap;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::AdjVolume) {
                    buf[k] = v;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::Amount) {
                    buf[k] = amt;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::TakerBuyVol) {
                    buf[k] = tbv;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::TakerBuyAmount) {
                    buf[k] = tbq;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::NetTakerVol) {
                    buf[k] = 2.0 * tbv - v;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::TakerBuyRatio)
                    && v > 0.0
                {
                    buf[k] = tbv / v;
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::TradeCount) {
                    buf[k] = bar.trade_count as f64;
                }

                if let Some((mc, ic)) = mi_series.and_then(|m| m.get(&open_ms)).copied() {
                    mark_close[k] = mc;
                    if let Some(buf) = cols_buf.get_mut(&BuiltinField::MarkClose) {
                        buf[k] = mc;
                    }
                    if let Some(buf) = cols_buf.get_mut(&BuiltinField::IndexClose) {
                        buf[k] = ic;
                    }
                    if let Some(buf) = cols_buf.get_mut(&BuiltinField::PerpBasis)
                        && ic.is_finite()
                        && ic > 0.0
                    {
                        buf[k] = (c - ic) / ic;
                    }
                }
            }

            if let Some(sb) = spot_series.and_then(|m| m.get(&open_ms)) {
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::SpotClose) {
                    buf[k] = dec_to_f64(sb.close);
                }
                if let Some(buf) = cols_buf.get_mut(&BuiltinField::SpotVolume) {
                    buf[k] = dec_to_f64(sb.volume);
                }
            }

            if need_oi && inst_id.product_kind() == CryptoProductKind::UsdtPerp {
                while oi_cursor < oi_events.len() && oi_events[oi_cursor].0 <= close_ms {
                    oi_cursor += 1;
                }
                if oi_cursor > 0 {
                    let (visible_ms, ref rec) = oi_events[oi_cursor - 1];
                    if visible_ms >= OI_METRICS_START_MS
                        && close_ms - visible_ms <= staleness_limit_ms
                    {
                        if let Some(buf) = cols_buf.get_mut(&BuiltinField::OpenInterest) {
                            buf[k] = dec_to_f64(rec.open_interest);
                        }
                        if let Some(buf) = cols_buf.get_mut(&BuiltinField::OpenInterestValue) {
                            buf[k] = dec_to_f64(rec.open_interest_value);
                        }
                        if let Some(buf) = cols_buf.get_mut(&BuiltinField::TopLsPosRatio)
                            && let Some(v) = rec.top_trader_ls_pos_ratio
                        {
                            buf[k] = dec_to_f64(v);
                        }
                        if let Some(buf) = cols_buf.get_mut(&BuiltinField::TopLsAccRatio)
                            && let Some(v) = rec.top_trader_ls_acc_ratio
                        {
                            buf[k] = dec_to_f64(v);
                        }
                        if let Some(buf) = cols_buf.get_mut(&BuiltinField::GlobalLsAccRatio)
                            && let Some(v) = rec.global_ls_acc_ratio
                        {
                            buf[k] = dec_to_f64(v);
                        }
                        if let Some(buf) = cols_buf.get_mut(&BuiltinField::TakerLsVolRatio)
                            && let Some(v) = rec.taker_ls_vol_ratio
                        {
                            buf[k] = dec_to_f64(v);
                        }
                    }
                }
            }
        }
    }

    let mut loaded = LoadedColumns::default();
    for (f, vec) in cols_buf {
        loaded
            .numeric
            .insert(f, ColumnBuffer::contiguous(vec, cols));
    }

    let latest_bar_time = *bar_times.last().expect("non-empty bar_times");
    let asset_ids = req.instrument_ids.iter().map(ToString::to_string).collect();
    let panel = MarketPanel {
        market: MarketDomain::Crypto,
        interval: req.interval,
        bar_times,
        asset_ids,
        calendar_offset: 0,
        loaded,
        eval_start_idx,
        latest_bar_time,
        securities: Vec::new(),
        adj_factor: ColumnBuffer::contiguous(vec![1.0; cells], cols),
        trade_status: ColumnBuffer::contiguous(trade_status, cols),
        risk_status: ColumnBuffer::contiguous(vec![None; cells], cols),
        sector_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], cols),
        industry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], cols),
        subindustry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], cols),
    };
    let mask = UniverseMask::new(rows, cols, mask_vec)?;
    Ok(CryptoDataView {
        panel,
        mask,
        instrument_ids: req.instrument_ids.clone(),
        interval: req.interval,
        eval_start_idx,
        data_cutoff_time_ms: manifest.cutoff_time_ms,
        exec_open,
        exec_vwap,
        halted,
        mark_close,
        funding_by_asset,
    })
}

#[allow(unused_imports)]
fn _keep_exchange_import() -> CryptoExchange {
    CryptoExchange::Binance
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{
        CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, CryptoFundingRate, CryptoInstrument, CryptoKline,
        CryptoMarkIndexKline, CryptoOiMetrics,
    };
    use qsuite_factor::{FactorSpec, check_factor_for_market, evaluate_on_panel};
    use qsuite_store::CryptoSnapshotInput;

    #[test]
    fn crypto_loader_enforces_pit_funding_oi_staleness_and_spot_alignment() {
        let dir = tempfile::tempdir().unwrap();
        let store = CryptoDataStore::new(dir.path().join("crypto"));
        let start_ms = 1_735_689_600_000_i64; // 2025-01-01T00:00:00Z
        let h1 = BarInterval::H1.millis();
        let spot = CryptoInstrument::binance_spot_default("BTCUSDT", start_ms).unwrap();
        let perp = CryptoInstrument::binance_usdt_perp_default("BTCUSDT", start_ms).unwrap();

        let mk = |inst: &CryptoInstrument, base_px: i64| -> Vec<CryptoKline> {
            (0..6)
                .map(|i| {
                    let px = Decimal::new(base_px + i * 10, 0);
                    CryptoKline {
                        instrument_id: inst.instrument_id,
                        open_time_ms: start_ms + i * h1,
                        open: px,
                        high: px + Decimal::new(5, 0),
                        low: px - Decimal::new(5, 0),
                        close: px,
                        volume: if i == 2 {
                            Decimal::ZERO
                        } else {
                            Decimal::new(10_0000_0000, CRYPTO_QTY_SCALE)
                        },
                        quote_amount: if i == 2 {
                            Decimal::ZERO
                        } else {
                            px * Decimal::new(10, 0)
                        },
                        trade_count: if i == 2 { 0 } else { 50 },
                        taker_buy_volume: if i == 2 {
                            Decimal::ZERO
                        } else {
                            Decimal::new(6_0000_0000, CRYPTO_QTY_SCALE)
                        },
                        taker_buy_quote_amount: if i == 2 {
                            Decimal::ZERO
                        } else {
                            px * Decimal::new(6, 0)
                        },
                        trade_status: if i == 2 {
                            CryptoTradeStatus::Halted
                        } else {
                            CryptoTradeStatus::Trading
                        },
                    }
                })
                .collect()
        };

        let mut klines_1h = mk(&perp, 100_000);
        klines_1h.extend(mk(&spot, 99_900));
        klines_1h.sort_by_key(|b| (b.instrument_id, b.open_time_ms));

        let mi_1h: Vec<_> = (0..6)
            .map(|i| {
                let mc = Decimal::new(100_005 + i * 10, 0);
                let ic = Decimal::new(99_900 + i * 10, 0);
                CryptoMarkIndexKline {
                    instrument_id: perp.instrument_id,
                    open_time_ms: start_ms + i * h1,
                    mark_open: mc,
                    mark_high: mc,
                    mark_low: mc,
                    mark_close: mc,
                    index_open: Some(ic),
                    index_high: Some(ic),
                    index_low: Some(ic),
                    index_close: Some(ic),
                }
            })
            .collect();

        // Funding fires at 02:00Z (visible after bar 1 closes at 02:00Z, NOT bar 0 closing at 01:00Z).
        let funding_rates = vec![CryptoFundingRate {
            instrument_id: perp.instrument_id,
            funding_time_ms: start_ms + 2 * h1,
            funding_rate: Decimal::new(10_000, CRYPTO_RATE_SCALE), // 0.0001
            mark_price: Some(Decimal::new(100_015, 0)),
        }];

        // OI snapshot at bar 0 (visible after bar 0 closes at 01:00Z); goes stale after 2h (bar 3+).
        let oi_rows = vec![CryptoOiMetrics {
            instrument_id: perp.instrument_id,
            sample_time_ms: start_ms,
            open_interest: Decimal::new(50_0000_0000, CRYPTO_QTY_SCALE),
            open_interest_value: Decimal::new(5_000_000, 0),
            top_trader_ls_acc_ratio: Some(Decimal::new(1_2000_0000, CRYPTO_RATE_SCALE)),
            top_trader_ls_pos_ratio: None,
            global_ls_acc_ratio: None,
            taker_ls_vol_ratio: None,
        }];

        let mut instruments = vec![perp.clone(), spot.clone()];
        instruments.sort_by_key(|i| i.instrument_id);
        store
            .publish_snapshot(&CryptoSnapshotInput {
                symbols: vec!["BTCUSDT".into()],
                cutoff_time_ms: start_ms + 6 * h1,
                instruments,
                funding_rates,
                klines: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2025, klines_1h)]))]),
                mark_index: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2025, mi_1h)]))]),
                oi_metrics: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2025, oi_rows)]))]),
            })
            .unwrap();

        let fields: FieldSet = [
            BuiltinField::AdjClose,
            BuiltinField::SpotClose,
            BuiltinField::PerpBasis,
            BuiltinField::FundingRate,
            BuiltinField::OpenInterest,
            BuiltinField::TakerBuyRatio,
        ]
        .into_iter()
        .collect();
        let view = load_crypto_view(
            &store,
            &CryptoDataRequest {
                interval: BarInterval::H1,
                instrument_ids: vec![perp.instrument_id],
                start_time_ms: start_ms,
                end_time_ms: None,
                warmup_bars: 0,
                fields,
            },
        )
        .unwrap();

        // Funding PIT: bar 0 (close 01:00) MUST be NaN; bar 1 (close 02:00) sees 02:00 settlement.
        let fr = &view.panel.loaded.numeric[&BuiltinField::FundingRate];
        assert!(fr.get(0, 0).is_nan());
        assert!((*fr.get(1, 0) - 0.0001).abs() < 1e-12);

        // OI PIT & staleness: visible on bar 0,1,2 (diff = 0,1,2h <= 2h), stale (NaN) on bar 3+.
        let oi = &view.panel.loaded.numeric[&BuiltinField::OpenInterest];
        assert!((*oi.get(0, 0) - 50.0).abs() < 1e-12);
        assert!((*oi.get(2, 0) - 50.0).abs() < 1e-12);
        assert!(oi.get(3, 0).is_nan());

        // Halted bar 2 has exec_vwap == close and mask == false.
        assert!(view.halted[2]);
        assert!(!view.mask.get(2, 0));
        assert!((view.exec_vwap[2] - 100_020.0).abs() < 1e-9);

        // Cross-leg SpotClose & PerpBasis.
        let sc = &view.panel.loaded.numeric[&BuiltinField::SpotClose];
        assert!((*sc.get(0, 0) - 99_900.0).abs() < 1e-9);
        let basis = &view.panel.loaded.numeric[&BuiltinField::PerpBasis];
        assert!((*basis.get(0, 0) - (100.0 / 99_900.0)).abs() < 1e-12);

        // Evaluate a real crypto factor expression on the loaded panel.
        let spec =
            FactorSpec::parse_toml("[steps]\noutput = 'perp_basis - fill_nan(funding_rate, 0)'")
                .unwrap();
        let checked = check_factor_for_market(&spec, MarketDomain::Crypto).unwrap();
        let out = evaluate_on_panel(&checked, &view.panel, &view.mask).unwrap();
        assert!((out.values[0] - (100.0 / 99_900.0)).abs() < 1e-12);
        assert!((out.values[1] - (100.0 / 99_910.0 - 0.0001)).abs() < 1e-12);
    }
}
