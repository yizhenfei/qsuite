//! Regression tests verifying canonical evaluation-window `FactorFingerprint` columns
//! on `UniverseSpec::Index(_)` universes (e.g. `000852.SH`).
//!
//! `MarketPanel.securities` widens with `warmup_days` so cross-sectional warmup operators
//! remain exact, while `FactorFingerprint` projects onto the warmup/decay-independent
//! `[eval_start - 1, eval_end]` constituent axis so every worker sharing `fp_config_hash`
//! emits bit-exact identical `(security_count, data, coverage_ratio, fp_config_hash)`.

use qsuite_core::*;
use qsuite_data_engine::DataEngine;
use qsuite_eval::{
    EvalConfig, EvalConfigExt, EvalContext, FingerprintConfig, NeutralizeMode, UniverseSpec,
    aligned_signals, coarse_screen,
};
use qsuite_factor::{FactorSpec, FieldSet};
use qsuite_store::DataStore;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-eval-canonical-fp-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn seed_000852_store(path: &Path) -> (DataStore, Vec<TradeDate>) {
    let store = DataStore::new(path);
    let mut days = Vec::with_capacity(532);
    let mut y = 2020i32;
    let mut m = 1u32;
    let mut d = 2u32;
    let mut dow = 3u32;
    let days_in_month = |yr: i32, mo: u32| -> u32 {
        match mo {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 => {
                if (yr % 4 == 0 && yr % 100 != 0) || yr % 400 == 0 {
                    29
                } else {
                    28
                }
            }
            _ => unreachable!(),
        }
    };
    while days.len() < 532 {
        if dow < 5 {
            days.push(
                format!("{y:04}-{m:02}-{d:02}")
                    .parse::<TradeDate>()
                    .unwrap(),
            );
        }
        dow = (dow + 1) % 7;
        d += 1;
        if d > days_in_month(y, m) {
            d = 1;
            m += 1;
            if m > 12 {
                m = 1;
                y += 1;
            }
        }
    }
    let cal_start: TradeDate = "1990-12-19".parse().unwrap();
    let mut calendar = vec![cal_start];
    calendar.extend_from_slice(&days);
    store
        .publish_trading_calendar(&TradingCalendar::new(calendar).unwrap())
        .unwrap();

    let index_id: SecurityId = "000852.SH".parse().unwrap();
    let mut info = vec![SecurityInfo::index(index_id, "CSI 1000", cal_start, None).unwrap()];
    let mut bars = Vec::with_capacity(36 * days.len());
    let mut stock_ids = Vec::with_capacity(36);

    let mut rng_state: u64 = 852001;
    let mut next_u64 = || {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        rng_state
    };

    for s in 0..36usize {
        let code = format!("{:06}.SH", 600000 + s);
        let security_id: SecurityId = code.parse().unwrap();
        stock_ids.push(security_id);
        info.push(
            SecurityInfo::stock(
                security_id,
                infer_stock_board(security_id).unwrap(),
                &code,
                "2010-01-04".parse().unwrap(),
                None,
            )
            .unwrap(),
        );

        let vol_rank = ((s * 7 + 5) % 36) as i64;
        let mut price_micro: i64 = 10_000_000 + (s as i64) * 500_000;
        let daily_bps_x10: i64 = 20 + ((s as i64) * 80 + vol_rank * 80) / 36;
        for (day_idx, &trade_date) in days.iter().enumerate() {
            let pre_cents = (price_micro / 10_000).max(100);
            let pre_close = Decimal::from_i128_with_scale(i128::from(pre_cents), 2);
            let noise_bps_x10 = ((next_u64() % 11) as i64) - 5;
            let num = 100_000 + daily_bps_x10 + noise_bps_x10;
            price_micro =
                ((i128::from(price_micro) * i128::from(num)) / 100_000).max(1_000_000) as i64;
            let close_cents = (price_micro / 10_000).max(100);
            let close = Decimal::from_i128_with_scale(i128::from(close_cents), 2);
            let open = pre_close;
            let vol = 100_000
                + (vol_rank * 25_000)
                + (((day_idx as i64) % 13) * 1_000)
                + ((next_u64() % 5_000) as i64);
            bars.push(DailyBar {
                security_id,
                trade_date,
                open,
                high: close.max(open),
                low: close.min(open),
                close,
                pre_close,
                volume: vol,
                amount: Decimal::from(vol) * close,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    info.sort_by_key(|s| s.security_id);
    store.publish_security_info(&info).unwrap();

    let idx_price = Decimal::from(3000);
    let idx_bars: Vec<_> = days
        .iter()
        .map(|&trade_date| IndexDailyBar {
            index_id,
            trade_date,
            open: idx_price,
            high: idx_price,
            low: idx_price,
            close: idx_price,
            pre_close: idx_price,
            volume: 1_000_000,
            amount: Decimal::from(3_000_000_000i64),
        })
        .collect();
    let mut bars_by_year: BTreeMap<i32, Vec<DailyBar>> = BTreeMap::new();
    for bar in bars {
        bars_by_year
            .entry(bar.trade_date.year())
            .or_default()
            .push(bar);
    }
    // 000852.SH derives constituents from MonthlyWeight snapshots (constant size 34 with replacements):
    // month 0 end -> 0..34 (34 stocks); month 4 end -> 1..35 (0 exits, 34 enters);
    // month 6 end -> 2..36 (1 exits, 35 enters).
    // For eval_start = days[280]: eval window [279, 531] has 34 cols (2..36);
    // warmup <= 110 has 34 cols; warmup = 250 widens to 36 cols (0..36).
    let month_ends: Vec<TradeDate> = days
        .windows(2)
        .filter_map(|w| {
            ((w[0].year(), w[0].month()) != (w[1].year(), w[1].month())).then_some(w[0])
        })
        .collect();
    let mut weights = Vec::new();
    for (me_date, start_s) in [
        (month_ends[0], 0usize),
        (month_ends[4], 1usize),
        (month_ends[6], 2usize),
    ] {
        for (s, &security_id) in stock_ids.iter().enumerate().skip(start_s).take(34) {
            weights.push(IndexWeight {
                index_id,
                security_id,
                trade_date: me_date,
                weight: if s == 2 { Decimal::ONE } else { Decimal::ZERO },
            });
        }
    }
    weights.sort_by_key(|w| (w.index_id, w.trade_date, w.security_id));
    store.publish_index_tables(&idx_bars, &[]).unwrap();
    store.publish_index_weight(&weights).unwrap();
    store
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();
    (store, days)
}

#[test]
fn index_fingerprints_are_canonical_across_warmup_decay_and_match_gru_alignment() {
    let dir = Fixture::new();
    let (store, days) = seed_000852_store(dir.path());
    let mut engine = DataEngine::new(store.clone());
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };

    let mut base_eval = EvalConfig::new(days[280]);
    base_eval.end = Some(*days.last().unwrap());
    base_eval.universe = UniverseSpec::Index("000852.SH".parse().unwrap());
    base_eval.benchmark = Some("000852.SH".parse().unwrap());
    base_eval.min_list_days = 0;
    base_eval.neutralize = Some(NeutralizeMode::None);

    let spec_20 = FactorSpec::parse_toml("[steps]\noutput = 'ts_mean(close, 20)'").unwrap();
    let fields_20 = FieldSet::from_factor(&spec_20).unwrap();

    // Verify canonical dimensions across warmup = 0, 20, 110, 250 and decay = 0, 3.
    let mut ref_fp = None;
    for (warmup, expected_panel_cols) in [(0, 34), (20, 34), (110, 34), (250, 36)] {
        let view = engine
            .prepare_shared(&base_eval.data_request(warmup, fields_20.clone()).unwrap())
            .unwrap();
        let ctx = EvalContext(&view);
        assert_eq!(view.panel().securities.len(), expected_panel_cols);
        assert_eq!(ctx.fingerprint_dimensions(&fp_cfg), (34, 60));
        if warmup == 250 {
            let proj = view
                .fingerprint_columns
                .as_ref()
                .expect("widened index view must carry canonical projection");
            assert_eq!(proj.width(), 34);
            assert_eq!(proj.map(0), None);
            assert_eq!(proj.map(1), None);
            assert_eq!(proj.map(2), Some(0));
            assert_eq!(proj.map(35), Some(33));
        } else {
            assert!(view.fingerprint_columns.is_none());
        }

        if warmup >= 20 {
            let fp_extract = ctx
                .extract_fingerprint(&spec_20, &base_eval, &fp_cfg)
                .unwrap();
            let (_, sig) = ctx.evaluate_with_signal(&spec_20, &base_eval).unwrap();
            let fp_from_sig = ctx
                .fingerprint_from_signal(&sig, 20, &base_eval, &fp_cfg)
                .unwrap();
            let (dedup_panel, fp_combo) = ctx
                .dedup_panel_and_fingerprint(&sig, 20, &base_eval, &fp_cfg)
                .unwrap();
            let neut_panel = ctx.extract_neutralized_panel(&spec_20, &base_eval).unwrap();
            let fp_from_panel = ctx.fingerprint_from_panel(&neut_panel, &base_eval, &fp_cfg);

            assert_eq!(dedup_panel.security_count(), expected_panel_cols);
            for fp in [&fp_extract, &fp_from_sig, &fp_combo, &fp_from_panel] {
                assert_eq!(fp.security_count, 34);
                assert_eq!(fp.sample_days, 60);
                assert_eq!(fp.data.len(), 34 * 60);
                if let Some(expected) = &ref_fp {
                    assert_eq!(fp.fp_config_hash, *expected_hash(expected));
                    assert_eq!(fp.data, expected_data(expected));
                    assert_eq!(fp.coverage_ratio.to_bits(), expected_cov(expected));
                } else {
                    ref_fp = Some(fp.clone());
                }
            }
        }
    }

    // With decay = 3, obs_start shifts back 3 days; canonical column projection still keeps 34 cols.
    let mut decay_eval = base_eval.clone();
    decay_eval.decay = 3;
    let decay_250 = engine
        .prepare_shared(&decay_eval.data_request(250, fields_20.clone()).unwrap())
        .unwrap();
    assert_eq!(decay_250.panel().securities.len(), 36);
    assert_eq!(
        EvalContext(&decay_250).fingerprint_dimensions(&fp_cfg),
        (34, 60)
    );
    let decay_fp = EvalContext(&decay_250)
        .extract_fingerprint(&spec_20, &decay_eval, &fp_cfg)
        .unwrap();
    assert_eq!(decay_fp.security_count, 34);

    // 250d cross-sectional factor matches GRU warmup=0 alignment projection bit-for-bit
    // and directly passes coarse_screen against the 20d factor.
    let spec_250 =
        FactorSpec::parse_toml("[steps]\noutput = 'ts_mean(cs_rank(close), 250)'").unwrap();
    let fields_250 = FieldSet::from_factor(&spec_250).unwrap();
    let view_250 = engine
        .prepare_shared(&base_eval.data_request(250, fields_250).unwrap())
        .unwrap();
    let ctx_250 = EvalContext(&view_250);
    assert_eq!(view_250.panel().securities.len(), 36);
    let (_, sig_250) = ctx_250.evaluate_with_signal(&spec_250, &base_eval).unwrap();
    let fp_250 = ctx_250
        .extract_fingerprint(&spec_250, &base_eval, &fp_cfg)
        .unwrap();
    assert_eq!(fp_250.security_count, 34);

    let mut base_engine = DataEngine::new(store);
    let view_0 = base_engine
        .prepare_shared(&base_eval.data_request(0, FieldSet::new()).unwrap())
        .unwrap();
    let ctx_0 = EvalContext(&view_0);
    assert_eq!(view_0.panel().securities.len(), 34);
    let obs_len_250 = view_250.obs_dates().len() * view_250.panel().securities.len();
    let aligned = aligned_signals(&view_250, &view_0, &sig_250[..obs_len_250]).unwrap();
    let fp_gru_aligned = ctx_0
        .fingerprint_from_signal(&aligned, 0, &base_eval, &fp_cfg)
        .unwrap();
    assert_eq!(fp_250.fp_config_hash, fp_gru_aligned.fp_config_hash);
    assert_eq!(fp_250.security_count, fp_gru_aligned.security_count);
    assert_eq!(fp_250.data, fp_gru_aligned.data);
    assert_eq!(
        fp_250.coverage_ratio.to_bits(),
        fp_gru_aligned.coverage_ratio.to_bits()
    );

    let hits = coarse_screen(&fp_250, &[(1, ref_fp.as_ref().unwrap())], 0.0, &fp_cfg).unwrap();
    assert_eq!(hits.len(), 1);
    assert!(hits[0].approx_abs_corr.is_finite());

    // Control: AllStock never attaches fingerprint_columns projection.
    let mut all_eval = base_eval;
    all_eval.universe = UniverseSpec::AllStock;
    let all_view = engine
        .prepare_shared(&all_eval.data_request(250, fields_20).unwrap())
        .unwrap();
    assert!(all_view.fingerprint_columns.is_none());
    assert_eq!(all_view.panel().securities.len(), 36);
    assert_eq!(
        EvalContext(&all_view).fingerprint_dimensions(&fp_cfg),
        (36, 60)
    );
}

fn expected_hash(
    fp: &qsuite_eval::FactorFingerprint,
) -> &qsuite_factor_types::FingerprintConfigHash {
    &fp.fp_config_hash
}

fn expected_data(fp: &qsuite_eval::FactorFingerprint) -> &[i8] {
    &fp.data
}

fn expected_cov(fp: &qsuite_eval::FactorFingerprint) -> u64 {
    fp.coverage_ratio.to_bits()
}
