use qsuite_core::{
    Board, DailyBar, Decimal, Exchange, RiskStatus, SecurityId, SecurityInfo, TradeDate,
    TradeStatus, TradingCalendar,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{
    ComputePool, EvalConfig, EvalConfigExt, EvalContext, FingerprintConfig, NeutralizeMode,
    UniverseSpec,
};
use qsuite_factor::{FactorSpec, check_factor};
use qsuite_factor_types::gate::DedupGateConfig;
use qsuite_store::DataStore;
use qsuite_worker_proto::{
    ComputeRequest, ComputeResponse, DedupCandidateSpec, ExactDedupBatch, KernelSession,
};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;

fn date(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn seed_long_history_market() -> (tempfile::TempDir, DataEngine, Vec<TradeDate>) {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let mut days = Vec::new();
    for year in [2023i32, 2024i32] {
        for month in 1u8..=12 {
            for day in 1u8..=28 {
                if let Ok(td) = TradeDate::from_ymd(year, month, day) {
                    days.push(td);
                    if days.len() >= 320 {
                        break;
                    }
                }
            }
            if days.len() >= 320 {
                break;
            }
        }
        if days.len() >= 320 {
            break;
        }
    }
    let listed = date("2020-01-01");
    let index = SecurityId::new("000300", Exchange::Sse).unwrap();
    let mut securities = vec![SecurityInfo::index(index, "HS300", listed, None).unwrap()];
    let mut bars_by_year: BTreeMap<i32, Vec<DailyBar>> = BTreeMap::new();
    for i in 0..16u32 {
        let id: SecurityId = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        let mut prev = 10_000_i64 + i64::from(i) * 100;
        for (t, &trade_date) in days.iter().enumerate() {
            let drift =
                ((t as i64) * (i as i64 + 1) * 3 + ((t as i64 * 17 + i as i64 * 13) % 41)).max(1);
            let close = 10_000 + i64::from(i) * 100 + drift;
            let vol = 1_000 + ((t as i64 * 19 + i as i64 * 37) % 500) * (i as i64 + 1);
            let year = trade_date.to_string()[..4].parse::<i32>().unwrap();
            bars_by_year.entry(year).or_default().push(DailyBar {
                security_id: id,
                trade_date,
                open: Decimal::from(close),
                high: Decimal::from(close + 10),
                low: Decimal::from(close - 10),
                close: Decimal::from(close),
                pre_close: Decimal::from(prev),
                volume: vol,
                amount: Decimal::from(vol * close),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
            prev = close;
        }
    }
    let mut cal = vec![date("1990-12-19")];
    cal.extend(days.iter().copied());
    store
        .publish_trading_calendar(&TradingCalendar::new(cal).unwrap())
        .unwrap();
    store.publish_security_info(&securities).unwrap();
    store
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();
    (dir, DataEngine::new(store), days)
}

#[test]
fn exact_dedup_adapts_warmup_above_110d_and_isolates_corrupt_historical_factors() {
    let (_dir, mut data, days) = seed_long_history_market();
    let eval_start = days[260];
    let eval_end = *days.last().unwrap();
    let mut eval = EvalConfig::new(eval_start);
    eval.end = Some(eval_end);
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.min_list_days = 0;

    let cand_match_200 = "[steps]\noutput = 'cs_rank(ts_mean(close, 200))'";
    let cand_short_vol = "[steps]\noutput = 'cs_rank(ts_mean(volume, 20))'";
    let hist_200 = "[steps]\noutput = 'cs_rank(ts_mean(close, 200))'";
    let hist_250 = "[steps]\noutput = 'cs_rank(ts_mean(close, 250))'";
    let hist_over_limit = "[steps]\noutput = 'cs_rank(ts_mean(close, 999))'";
    let hist_corrupt_syntax = "[steps]\noutput = 'not_a_valid_expr(('";

    let c0_hash = check_factor(&FactorSpec::parse_toml(cand_match_200).unwrap())
        .unwrap()
        .expr_hash;
    let c1_hash = check_factor(&FactorSpec::parse_toml(cand_short_vol).unwrap())
        .unwrap()
        .expr_hash;
    let stop = AtomicBool::new(false);

    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
        let base_view = session
            .data
            .prepare_projection_shared(&eval.data_request(110, Default::default()).unwrap())
            .unwrap();
        let panel_scope = EvalContext(&base_view).panel_cache_scope(&eval);

        // Request declares warmup_days = 110 (reproducing run_id = 3363), while historical pool
        // contains 200d & 250d factors plus corrupt/over-limit/missing entries.
        let req = ExactDedupBatch {
            eval: eval.clone(),
            fp: FingerprintConfig::default(),
            dedup_gate: DedupGateConfig {
                max_abs_rank_corr: 0.90,
                allow_replace: true,
                ..Default::default()
            },
            warmup_days: 110,
            panel_scope: panel_scope.clone(),
            candidates: vec![
                DedupCandidateSpec {
                    candidate_pos: 0,
                    expr_toml: cand_match_200.into(),
                    expr_hash: c0_hash.clone(),
                    historical_suspect_ids: vec![101, 102, 103, 104, 105],
                },
                DedupCandidateSpec {
                    candidate_pos: 1,
                    expr_toml: cand_short_vol.into(),
                    expr_hash: c1_hash.clone(),
                    historical_suspect_ids: vec![102, 103, 104, 105],
                },
            ],
            historical_factors: vec![
                (101, hist_200.into()),
                (102, hist_250.into()),
                (103, hist_over_limit.into()),
                (104, hist_corrupt_syntax.into()),
                // 105 intentionally omitted to verify missing historical expr isolation.
            ],
            intra_round_pairs: vec![(0, 1)],
        };

        let ComputeResponse::DedupCompleted(out) = session
            .execute(ComputeRequest::ExactDedup(req), &stop)
            .expect("ExactDedup must adapt warmup to >=250d and skip corrupt historical factors")
        else {
            panic!("expected DedupCompleted");
        };

        let c0_hits = &out.historical_conflicts_by_pos[&0];
        assert!(
            c0_hits
                .iter()
                .any(|&(fid, corr)| fid == 101 && corr >= 0.99),
            "candidate 0 must detect exact conflict with 200d factor #101: {c0_hits:?}"
        );
        assert!(
            c0_hits.iter().all(|&(fid, _)| fid == 101 || fid == 102),
            "corrupt/missing factors #103/#104/#105 must never appear in conflicts: {c0_hits:?}"
        );
        assert!(
            out.replacement_portfolios.contains_key(&101),
            "allow_replace must evaluate 200d replacement portfolio under elevated warmup"
        );
        assert_eq!(out.intra_round_corrs.len(), 1);
        assert_eq!(out.intra_round_corrs[0].0, 0);
        assert_eq!(out.intra_round_corrs[0].1, 1);
        assert!(out.intra_round_corrs[0].2.is_finite());

        // Second scenario: candidate 0 is stashed at warmup 110d while candidate 1 needs 200d
        // (and historical factor 102 needs 250d) — verify stash re-keying and recompute succeed.
        let req_prime = ExactDedupBatch {
            eval: eval.clone(),
            fp: FingerprintConfig::default(),
            dedup_gate: DedupGateConfig {
                max_abs_rank_corr: 0.90,
                allow_replace: false,
                ..Default::default()
            },
            warmup_days: 110,
            panel_scope: panel_scope.clone(),
            candidates: vec![DedupCandidateSpec {
                candidate_pos: 7,
                expr_toml: cand_short_vol.into(),
                expr_hash: c1_hash.clone(),
                historical_suspect_ids: vec![],
            }],
            historical_factors: vec![],
            intra_round_pairs: vec![],
        };
        assert!(
            session
                .execute(ComputeRequest::ExactDedup(req_prime), &stop)
                .is_ok()
        );
        // Send stashed pos=7 (cached at warmup=110) alongside un-stashed 200d candidate pos=8
        // with NO >110d historical factors so `initial_warmup=110` and pos=8 promotes
        // `effective_warmup` to 200 > initial_warmup, re-extracting stashed candidates cleanly.
        let req_promote_stash = ExactDedupBatch {
            eval: eval.clone(),
            fp: FingerprintConfig::default(),
            dedup_gate: DedupGateConfig {
                max_abs_rank_corr: 0.90,
                allow_replace: false,
                ..Default::default()
            },
            warmup_days: 110,
            panel_scope: panel_scope.clone(),
            candidates: vec![
                DedupCandidateSpec {
                    candidate_pos: 7,
                    expr_toml: cand_short_vol.into(),
                    expr_hash: c1_hash.clone(),
                    historical_suspect_ids: vec![9999],
                },
                DedupCandidateSpec {
                    candidate_pos: 8,
                    expr_toml: cand_match_200.into(),
                    expr_hash: c0_hash.clone(),
                    historical_suspect_ids: vec![],
                },
            ],
            historical_factors: vec![],
            intra_round_pairs: vec![(7, 8)],
        };
        let ComputeResponse::DedupCompleted(out_promote) = session
            .execute(ComputeRequest::ExactDedup(req_promote_stash), &stop)
            .expect("ExactDedup promoting warmup above stashed 110d candidate must succeed")
        else {
            panic!("expected DedupCompleted");
        };
        assert_eq!(out_promote.intra_round_corrs.len(), 1);
        assert!(out_promote.historical_conflicts_by_pos[&7].is_empty());

        // Now send stashed pos=7 alongside 200d candidate pos=8 against 200d/250d/over-limit history
        // with allow_replace=true to exercise replacement portfolio evaluation as well.
        let req2 = ExactDedupBatch {
            eval: eval.clone(),
            fp: FingerprintConfig::default(),
            dedup_gate: DedupGateConfig {
                max_abs_rank_corr: 0.90,
                allow_replace: true,
                ..Default::default()
            },
            warmup_days: 110,
            panel_scope: panel_scope.clone(),
            candidates: vec![
                DedupCandidateSpec {
                    candidate_pos: 7,
                    expr_toml: cand_short_vol.into(),
                    expr_hash: c1_hash.clone(),
                    historical_suspect_ids: vec![102, 103],
                },
                DedupCandidateSpec {
                    candidate_pos: 8,
                    expr_toml: cand_match_200.into(),
                    expr_hash: c0_hash.clone(),
                    historical_suspect_ids: vec![101],
                },
            ],
            historical_factors: vec![
                (101, hist_200.into()),
                (102, hist_250.into()),
                (103, hist_over_limit.into()),
            ],
            intra_round_pairs: vec![(7, 8)],
        };
        let ComputeResponse::DedupCompleted(out2) = session
            .execute(ComputeRequest::ExactDedup(req2), &stop)
            .expect("ExactDedup with stashed 20d + 200d candidates vs 250d history must succeed")
        else {
            panic!("expected DedupCompleted");
        };
        assert!(out2.historical_conflicts_by_pos.contains_key(&7));
        assert!(
            out2.historical_conflicts_by_pos[&8]
                .iter()
                .any(|&(fid, corr)| fid == 101 && corr >= 0.99)
        );
        assert!(
            out2.replacement_portfolios.contains_key(&101),
            "allow_replace=true must populate replacement portfolio metrics for conflicting 200d factor"
        );
        assert_eq!(out2.intra_round_corrs.len(), 1);

        // Structural errors still fail closed: duplicate candidate_pos, invalid pair pos, bad hash.
        let dup_pos = ExactDedupBatch {
            eval: eval.clone(),
            fp: FingerprintConfig::default(),
            dedup_gate: DedupGateConfig::default(),
            warmup_days: 110,
            panel_scope: panel_scope.clone(),
            candidates: vec![
                DedupCandidateSpec {
                    candidate_pos: 1,
                    expr_toml: cand_short_vol.into(),
                    expr_hash: c1_hash.clone(),
                    historical_suspect_ids: vec![],
                },
                DedupCandidateSpec {
                    candidate_pos: 1,
                    expr_toml: cand_short_vol.into(),
                    expr_hash: c1_hash.clone(),
                    historical_suspect_ids: vec![],
                },
            ],
            historical_factors: vec![],
            intra_round_pairs: vec![],
        };
        assert!(
            session
                .execute(ComputeRequest::ExactDedup(dup_pos), &stop)
                .is_err()
        );

        let bad_pair = ExactDedupBatch {
            eval: eval.clone(),
            fp: FingerprintConfig::default(),
            dedup_gate: DedupGateConfig::default(),
            warmup_days: 110,
            panel_scope: panel_scope.clone(),
            candidates: vec![DedupCandidateSpec {
                candidate_pos: 1,
                expr_toml: cand_short_vol.into(),
                expr_hash: c1_hash,
                historical_suspect_ids: vec![],
            }],
            historical_factors: vec![],
            intra_round_pairs: vec![(1, 99)],
        };
        assert!(
            session
                .execute(ComputeRequest::ExactDedup(bad_pair), &stop)
                .is_err()
        );

        let bad_hash = ExactDedupBatch {
            eval,
            fp: FingerprintConfig::default(),
            dedup_gate: DedupGateConfig::default(),
            warmup_days: 110,
            panel_scope,
            candidates: vec![DedupCandidateSpec {
                candidate_pos: 1,
                expr_toml: cand_short_vol.into(),
                expr_hash: "wrong_hash".into(),
                historical_suspect_ids: vec![],
            }],
            historical_factors: vec![],
            intra_round_pairs: vec![],
        };
        assert!(
            session
                .execute(ComputeRequest::ExactDedup(bad_hash), &stop)
                .is_err()
        );
    });
}
