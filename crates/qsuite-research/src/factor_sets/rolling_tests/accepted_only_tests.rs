use super::*;
use qsuite_factor_service::{
    CreateMiningArenaInput, EvalReportPayload, MinedFactorSource, MiningArenaFactorStatus,
    RollingWatermarkMode, SaveMinedFactorCmd,
};
use qsuite_storage::tasks::TaskStore;
use std::sync::{Arc, Mutex};

const TEST_NOW: &str = "2024-02-15T00:00:00Z";
const TEST_MANIFEST: &str = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";

#[derive(Clone)]
struct RecordingPrefetchBackend {
    calendar: Vec<TradeDate>,
    eval_config_hash: String,
    evaluated_ids: Arc<Mutex<Vec<i64>>>,
    prefetched_ids: Arc<Mutex<Vec<i64>>>,
    prefetch_invocations: Arc<Mutex<usize>>,
    in_prefetch: bool,
    high_score_ids: HashSet<i64>,
}

impl RecordingPrefetchBackend {
    fn new(calendar: Vec<TradeDate>, high_score_ids: HashSet<i64>) -> Self {
        Self {
            calendar,
            eval_config_hash: String::new(),
            evaluated_ids: Arc::new(Mutex::new(Vec::new())),
            prefetched_ids: Arc::new(Mutex::new(Vec::new())),
            prefetch_invocations: Arc::new(Mutex::new(0)),
            in_prefetch: false,
            high_score_ids,
        }
    }
}

impl KernelBackend for RecordingPrefetchBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        _stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        match req {
            ComputeRequest::PrepareSeedEval(p) => {
                let end = p.segment_end.unwrap_or(*self.calendar.last().unwrap());
                self.eval_config_hash = format!("hash-{end}");
                let dates: Vec<String> = self
                    .calendar
                    .iter()
                    .filter(|&&d| d <= end)
                    .map(ToString::to_string)
                    .collect();
                let mut eval = EvalConfig::new(end);
                eval.start = p.segment_start;
                eval.end = Some(end);
                eval.fee_bps = p.fee_bps;
                Ok(ComputeResponse::SeedEvalPrepared(PrepareSeedEvalOutput {
                    eval,
                    resolved_end: end,
                    eval_config_hash: self.eval_config_hash.clone(),
                    fp_config_hash: "fp-mock".into(),
                    panel_scope: "scope-mock".into(),
                    calendar_dates: dates,
                }))
            }
            ComputeRequest::EvalSeeds(batch) => {
                let end = batch.eval.end.unwrap_or(*self.calendar.last().unwrap());
                let start = batch.eval.start;
                let ic = qsuite_factor_types::eval::IcSummary {
                    periods: 10,
                    mean: Some(0.06),
                    std: Some(0.1),
                    ir: Some(0.6),
                    annualized_ir: Some(2.0),
                    t_stat: Some(3.0),
                    win_rate: Some(0.65),
                };
                let mut items = Vec::with_capacity(batch.items.len());
                for item in batch.items {
                    if self.in_prefetch {
                        self.prefetched_ids.lock().unwrap().push(item.factor_id);
                    } else {
                        self.evaluated_ids.lock().unwrap().push(item.factor_id);
                    }
                    let checked = compile(&item.expr_toml).unwrap();
                    // Give blocked/non-accepted factors artificially HIGHER fitness so any leak
                    // would immediately dominate slice selection!
                    let fitness = if self.high_score_ids.contains(&item.factor_id) {
                        99.0
                    } else {
                        2.0 + (item.factor_id as f64) * 0.01
                    };
                    items.push(EvalSeedResult {
                        factor_id: item.factor_id,
                        report: Some(qsuite_factor_types::eval::FactorEvalReport {
                            scope_coverage: None,
                            expr_hash: checked.expr_hash,
                            eval_config_hash: self.eval_config_hash.clone(),
                            param_overrides_json: "{}".into(),
                            config: qsuite_factor_types::eval::EvalSummaryConfig {
                                start_date: start,
                                end_date: end,
                                data_latest_date: end,
                                trading_days: 10,
                                warmup_days: 0,
                                universe: "all-stock".into(),
                                benchmark: "000300.SH".into(),
                                min_list_days: 0,
                                neutralize: NeutralizeMode::None,
                                exec_price: ExecPriceMode::Open,
                                fee_bps: batch.eval.fee_bps,
                                truncation: 0.08,
                                decay: 0,
                                booksize: 10_000_000.0,
                                ic_horizon: 1,
                                quantiles: false,
                            },
                            ic: ic.clone(),
                            rank_ic: ic.clone(),
                            portfolio: qsuite_factor_types::eval::PortfolioMetrics {
                                excess_pnl: 1.0,
                                total_excess_return: 0.2,
                                ann_excess_return: 0.25,
                                ann_raw_return: 0.25,
                                ann_excess_vol: Some(0.1),
                                ir: Some(2.5),
                                max_drawdown: 0.04,
                                max_dd_days: 2,
                                calmar: Some(5.0),
                                win_days_ratio: 0.65,
                                fitness: Some(fitness),
                                avg_long_count: 50.0,
                                avg_pool_count: 100.0,
                                one_sided_turnover: Some(0.1),
                                two_sided_turnover: Some(0.2),
                                margin_bps: Some(15.0),
                            },
                            constraints: qsuite_factor_types::eval::ConstraintStats::default(),
                            research: Some(ResearchMetrics {
                                coverage: Some(0.95),
                                tie_ratio: Some(0.01),
                                rank_autocorr_1d: Some(0.7),
                                custom_head_ann_excess: Some(0.25),
                                custom_head_one_sided_turnover: Some(0.1),
                                top5_ann_excess_5d: Some(0.25),
                                top5_one_sided_turnover_5d: Some(0.1),
                                top5_ir_5d: Some(3.0),
                                ..Default::default()
                            }),
                            monthly_breakdown: Vec::new(),
                            yearly_breakdown: Vec::new(),
                            quantiles: None,
                            daily: Vec::new(),
                            ic_series: Vec::new(),
                        }),
                        fingerprint: None,
                    });
                }
                Ok(ComputeResponse::SeedsEvaluated(EvalSeedOutput {
                    panel_scope: "scope-mock".into(),
                    items,
                    meta: ContextMeta {
                        warmup_days: 0,
                        panel_scope: "scope-mock".into(),
                        fp_config_hash: "fp-mock".into(),
                        expected_dims: (1, 1),
                    },
                    blobs: Vec::new(),
                }))
            }
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrMatrix { queries, targets },
                ..
            }) => {
                let mut pairs = Vec::new();
                for (i, &(left_id, _)) in queries.iter().enumerate() {
                    let row = if targets.is_empty() {
                        &queries[i..]
                    } else {
                        &targets
                    };
                    for &(right_id, _) in row {
                        pairs.push(SignedCorrPair {
                            left_id,
                            right_id,
                            mean_rank_corr: Some(if left_id == right_id { 1.0 } else { 0.1 }),
                            overlap_days: 10,
                        });
                    }
                }
                Ok(ComputeResponse::EvalGru(Box::new(
                    EvalGruResponse::CorrPairs(pairs),
                )))
            }
            _ => Err(ProtoError::Invalid(
                "unexpected request in accepted_only mock",
            )),
        }
    }

    fn with_prefetch(
        &mut self,
        stop: &AtomicBool,
        foreground: &mut dyn FnMut(&mut dyn KernelBackend) -> bool,
        background: &mut qsuite_worker_proto::PrefetchCallback<'_>,
    ) {
        *self.prefetch_invocations.lock().unwrap() += 1;
        let mut bg = self.clone();
        bg.in_prefetch = true;
        background(&mut bg, stop);
        let _ = foreground(self);
    }
}

fn add_arena_factor(
    store: &FactorService,
    arena_id: i64,
    expr: &str,
    source: MinedFactorSource,
    watermark: &str,
    status: MiningArenaFactorStatus,
) -> i64 {
    let toml = format!("[steps]\noutput = '{expr}'");
    let checked = compile(&toml).unwrap();
    let end_d: TradeDate = watermark.parse().unwrap();
    let ic = qsuite_factor_types::eval::IcSummary {
        periods: 10,
        mean: Some(0.05),
        std: Some(0.1),
        ir: Some(0.5),
        annualized_ir: Some(2.0),
        t_stat: Some(3.0),
        win_rate: Some(0.6),
    };
    let report = qsuite_factor_types::eval::FactorEvalReport {
        scope_coverage: None,
        expr_hash: checked.expr_hash.clone(),
        eval_config_hash: format!("arena-{arena_id}-{watermark}"),
        param_overrides_json: "{}".into(),
        config: qsuite_factor_types::eval::EvalSummaryConfig {
            start_date: "2024-01-01".parse().unwrap(),
            end_date: end_d,
            data_latest_date: end_d,
            trading_days: 10,
            warmup_days: 0,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 0,
            neutralize: NeutralizeMode::None,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: false,
        },
        ic: ic.clone(),
        rank_ic: ic,
        portfolio: qsuite_factor_types::eval::PortfolioMetrics {
            excess_pnl: 1.0,
            total_excess_return: 0.2,
            ann_excess_return: 0.2,
            ann_raw_return: 0.2,
            ann_excess_vol: Some(0.1),
            ir: Some(2.0),
            max_drawdown: 0.05,
            max_dd_days: 2,
            calmar: Some(4.0),
            win_days_ratio: 0.6,
            fitness: Some(2.0),
            avg_long_count: 50.0,
            avg_pool_count: 100.0,
            one_sided_turnover: Some(0.1),
            two_sided_turnover: Some(0.2),
            margin_bps: Some(15.0),
        },
        constraints: qsuite_factor_types::eval::ConstraintStats::default(),
        research: Some(ResearchMetrics::default()),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    };
    store
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id,
            job_id: None,
            factor: CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    arena_id,
                    source,
                    source_model: Some("test-model"),
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&report),
            fingerprint: None,
            status,
            status_note: None,
        })
        .unwrap()
        .factor
        .id
}

fn claim_factor_set_task(
    store: &FactorService,
    set_id: i64,
    task_id: i64,
    spec: &FactorSetFilterSpec,
) {
    let cursor = serde_json::json!({
        "set_id": set_id,
        "segment": 1,
        "spec": serde_json::to_string(spec).unwrap(),
    });
    store
        .write_tx(|tx| {
            let claimed = TaskStore::claim_next_task_in(tx, 1, TEST_NOW)?.unwrap();
            assert_eq!(claimed.task_id, task_id);
            TaskStore::bind_task_snapshot_in(
                tx,
                task_id,
                claimed.run_epoch,
                TEST_MANIFEST,
                &cursor.to_string(),
                TEST_NOW,
            )?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn rolling_build_prefetch_and_holdout_continuation_enforce_accepted_only_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    // 55 calendar days: Segment 1 = [0..=36] (produces 3 slices), Segment 2 = [37..=54] (produces 3+ holdout slices).
    let calendar: Vec<TradeDate> = (0..55)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    let seg1_end = calendar[36].to_string();
    let seg2_start = calendar[37].to_string();
    let seg2_end = calendar[54].to_string();

    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "rolling-accepted-e2e",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "seg1".into(),
                    start_date: calendar[0].to_string(),
                    end_date: Some(seg1_end.clone()),
                },
                StudySegmentInput {
                    name: "seg2".into(),
                    start_date: seg2_start,
                    end_date: Some(seg2_end),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
        })
        .unwrap();

    let arena_id = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "arena-4",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &calendar[0].to_string(),
            end_date: &seg1_end,
            max_two_sided_turnover: None,
            min_margin_bps: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap()
        .id;

    // Two Arena Accepted factors (not in study_factors initially) + one Study Accepted manual factor.
    let f_acc_1 = add_arena_factor(
        &store,
        arena_id,
        "close",
        MinedFactorSource::Llm,
        &seg1_end,
        MiningArenaFactorStatus::Accepted,
    );
    let f_acc_2 = add_arena_factor(
        &store,
        arena_id,
        "open",
        MinedFactorSource::Gp,
        &seg1_end,
        MiningArenaFactorStatus::Accepted,
    );
    let f_study_acc = add_factor(&store, "high", &seg1_end);

    // Adversaries: Arena Rejected (not in study), Global draft (not in study),
    // Study draft (even though Arena Accepted), Study rejected (even though Arena Accepted),
    // and Study evaluated (from Arena Rejected).
    let f_arena_rej = add_arena_factor(
        &store,
        arena_id,
        "low",
        MinedFactorSource::Llm,
        &seg1_end,
        MiningArenaFactorStatus::Rejected,
    );
    let f_global_draft = add_factor(&store, "volume", &seg1_end);
    let f_study_draft = add_arena_factor(
        &store,
        arena_id,
        "amount",
        MinedFactorSource::Llm,
        &seg1_end,
        MiningArenaFactorStatus::Accepted,
    );
    let f_study_rej = add_arena_factor(
        &store,
        arena_id,
        "close - open",
        MinedFactorSource::Llm,
        &seg1_end,
        MiningArenaFactorStatus::Accepted,
    );
    let f_study_eval_rej = add_arena_factor(
        &store,
        arena_id,
        "high - low",
        MinedFactorSource::Llm,
        &seg1_end,
        MiningArenaFactorStatus::Rejected,
    );

    store
        .write_tx(|tx| {
            for (fid, status) in [
                (f_study_acc, "accepted"),
                (f_study_draft, "draft"),
                (f_study_rej, "rejected"),
                (f_study_eval_rej, "evaluated"),
            ] {
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES (?1, ?2, ?3, 'seeded', ?4, ?4)",
                    rusqlite::params![study.id, fid, status, TEST_NOW],
                )?;
            }
            Ok(())
        })
        .unwrap();

    let blocked_set: HashSet<i64> = [
        f_arena_rej,
        f_global_draft,
        f_study_draft,
        f_study_rej,
        f_study_eval_rej,
    ]
    .into_iter()
    .collect();
    let allowed_set: HashSet<i64> = [f_acc_1, f_acc_2, f_study_acc].into_iter().collect();

    // 1. Build rolling set with accepted_only=true, auto_import_global=true, watermark_mode=SegmentEnd
    let spec_accepted = FactorSetFilterSpec {
        accepted_only: true,
        max_factors: Some(3),
        max_abs_rank_corr: Some(0.7),
        sort_by: FactorSetPriority::Fitness,
        rolling: Some(FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 20,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: Some(1),
            auto_import_global: true,
            watermark_mode: Some(RollingWatermarkMode::SegmentEnd),
        }),
        ..Default::default()
    };
    let created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "roll-accepted-only".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: spec_accepted.clone(),
            },
        )
        .unwrap();
    let task_id = created.task_id.unwrap();
    claim_factor_set_task(&store, created.set.id, task_id, &spec_accepted);

    let mut backend = RecordingPrefetchBackend::new(calendar.clone(), blocked_set.clone());
    let detail = store
        .execute_study_factor_set_build_with_backend(task_id, &mut backend, None, &mut |_, _, _| {
            Ok(())
        })
        .unwrap()
        .expect("rolling build should complete");

    assert!(
        detail.slices.len() >= 3,
        "expected multi-slice build (>=3 slices), got {}",
        detail.slices.len()
    );
    assert!(
        *backend.prefetch_invocations.lock().unwrap() > 0,
        "expected Plan::prefetch path to execute for Slice 1+"
    );

    // Every slice (Slice 0, 1, 2+) must contain ONLY allowed factors.
    for slice in &detail.slices {
        let ids: HashSet<i64> = slice.factor_ids.iter().copied().collect();
        assert_eq!(
            ids, allowed_set,
            "slice #{} leaked unexpected members",
            slice.slice_seq
        );
    }
    // Neither foreground evaluation nor background prefetch may ever touch blocked factors.
    for &fid in backend.evaluated_ids.lock().unwrap().iter() {
        assert!(
            !blocked_set.contains(&fid),
            "foreground evaluated blocked factor #{fid}"
        );
    }
    for &fid in backend.prefetched_ids.lock().unwrap().iter() {
        assert!(
            !blocked_set.contains(&fid),
            "prefetch evaluated blocked factor #{fid}"
        );
    }

    // Check study_factors table: f_acc_1 and f_acc_2 were auto-imported as 'evaluated';
    // f_arena_rej and f_global_draft MUST NOT exist in study_factors at all!
    let sf_rows: HashMap<i64, String> = {
        let conn = rusqlite::Connection::open(store.path()).unwrap();
        let mut stmt = conn
            .prepare("SELECT factor_id, status FROM study_factors WHERE study_id = ?1")
            .unwrap();
        stmt.query_map([study.id], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })
        .unwrap()
        .map(std::result::Result::unwrap)
        .collect()
    };
    assert_eq!(sf_rows.get(&f_acc_1).map(String::as_str), Some("evaluated"));
    assert_eq!(sf_rows.get(&f_acc_2).map(String::as_str), Some("evaluated"));
    assert_eq!(
        sf_rows.get(&f_study_acc).map(String::as_str),
        Some("accepted")
    );
    assert!(!sf_rows.contains_key(&f_arena_rej));
    assert!(!sf_rows.contains_key(&f_global_draft));

    // 2. Advance study to Segment 2 (HoldoutAudit) and run extend_rolling_factor_set_slices:
    //    auto-imported f_acc_1 / f_acc_2 (now sf.status='evaluated') MUST be retained as incumbents,
    //    while blocked factors MUST remain zero-leak across Segment 2 slices & prefetch!
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='completed', state_version=state_version+1 WHERE task_id=?1",
                [task_id],
            )?;
            tx.execute(
                "UPDATE studies SET current_segment_seq = 2 WHERE id = ?1",
                [study.id],
            )?;
            tx.execute(
                "UPDATE study_segments SET unlocked_at = ?1 WHERE study_id = ?2 AND seq = 2",
                rusqlite::params![TEST_NOW, study.id],
            )?;
            Ok(())
        })
        .unwrap();

    let mut seg2_backend = RecordingPrefetchBackend::new(calendar.clone(), blocked_set.clone());
    let all_slices = extend_rolling_factor_set_slices(
        &store,
        study.id,
        created.set.id,
        2,
        &mut seg2_backend,
        None,
    )
    .unwrap();
    let seg2_slices: Vec<_> = all_slices.iter().filter(|s| s.segment_seq == 2).collect();
    assert!(
        seg2_slices.len() >= 2,
        "expected >=2 holdout slices, got {}",
        seg2_slices.len()
    );
    for slice in &seg2_slices {
        let ids: HashSet<i64> = slice.factor_ids.iter().copied().collect();
        assert_eq!(
            ids, allowed_set,
            "holdout slice #{} dropped auto-imported accepted factors or leaked blocked factors",
            slice.slice_seq
        );
    }
    for &fid in seg2_backend
        .evaluated_ids
        .lock()
        .unwrap()
        .iter()
        .chain(seg2_backend.prefetched_ids.lock().unwrap().iter())
    {
        assert!(
            !blocked_set.contains(&fid),
            "holdout continuation touched blocked factor #{fid}"
        );
    }

    // 3. Control test: accepted_only=false + auto_import_global=true STILL admits non-accepted factors
    //    (because blocked_set has fitness=99.0, they dominate top-3 selection).
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE studies SET current_segment_seq = 1 WHERE id = ?1",
                [study.id],
            )?;
            Ok(())
        })
        .unwrap();
    let mut spec_control = spec_accepted;
    spec_control.accepted_only = false;
    let ctrl_created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "roll-control-all".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: spec_control.clone(),
            },
        )
        .unwrap();
    let ctrl_task = ctrl_created.task_id.unwrap();
    claim_factor_set_task(&store, ctrl_created.set.id, ctrl_task, &spec_control);

    let mut ctrl_backend = RecordingPrefetchBackend::new(calendar, blocked_set.clone());
    let ctrl_detail = store
        .execute_study_factor_set_build_with_backend(
            ctrl_task,
            &mut ctrl_backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .expect("control build should complete");
    assert!(!ctrl_detail.slices.is_empty());
    assert!(
        ctrl_detail.slices[0]
            .factor_ids
            .iter()
            .any(|id| blocked_set.contains(id)),
        "control accepted_only=false must still allow non-accepted global factors"
    );
}

#[test]
fn rolling_parent_set_enforces_accepted_only_across_slices_prefetch_and_holdout_continuation() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    // 55 calendar days: Segment 1 = [0..=36] (produces 4 slices with step=5, window=20, h=1),
    // Segment 2 = [37..=54] (produces 3 holdout slices).
    let calendar: Vec<TradeDate> = (0..55)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    let seg1_end = calendar[36].to_string();
    let seg2_start = calendar[37].to_string();
    let seg2_end = calendar[54].to_string();

    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "rolling-parent-accepted-e2e",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "seg1".into(),
                    start_date: calendar[0].to_string(),
                    end_date: Some(seg1_end.clone()),
                },
                StudySegmentInput {
                    name: "seg2".into(),
                    start_date: seg2_start,
                    end_date: Some(seg2_end),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
        })
        .unwrap();

    // Parent set has 2 accepted factors (#1, #2) + 1 high-scoring evaluated factor (#3) + draft (#4) + rejected (#5).
    let f_acc_1 = add_factor(&store, "close", &seg1_end);
    let f_acc_2 = add_factor(&store, "open", &seg1_end);
    let f_eval_high = add_factor(&store, "high", &seg1_end);
    let f_draft = add_factor(&store, "low", &seg1_end);
    let f_rejected = add_factor(&store, "volume", &seg1_end);

    store
        .write_tx(|tx| {
            for (fid, status) in [
                (f_acc_1, "accepted"),
                (f_acc_2, "accepted"),
                (f_eval_high, "evaluated"),
                (f_draft, "evaluated"),
                (f_rejected, "evaluated"),
            ] {
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES (?1, ?2, ?3, 'seeded', ?4, ?4)",
                    rusqlite::params![study.id, fid, status, TEST_NOW],
                )?;
            }
            Ok(())
        })
        .unwrap();

    let parent_set = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "parent-mixed".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f_acc_1, f_acc_2, f_eval_high, f_draft, f_rejected]),
            },
        )
        .unwrap()
        .set;

    // Demote f_draft / f_rejected after parent set creation.
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factors SET status = 'draft' WHERE study_id = ?1 AND factor_id = ?2",
                rusqlite::params![study.id, f_draft],
            )?;
            tx.execute(
                "UPDATE study_factors SET status = 'rejected' WHERE study_id = ?1 AND factor_id = ?2",
                rusqlite::params![study.id, f_rejected],
            )?;
            Ok(())
        })
        .unwrap();

    let blocked_set: HashSet<i64> = [f_eval_high, f_draft, f_rejected].into_iter().collect();

    // 1. Exact QA repro: parent_set_id + auto_import_global=false + accepted_only=true + max_factors=1 + max_abs_rank_corr=0.7
    //    (2 accepted candidates triggers Plan::prefetch as well since ranked.len() == 2 > 1!)
    let spec_parent_acc = FactorSetFilterSpec {
        parent_set_id: Some(parent_set.id),
        accepted_only: true,
        max_factors: Some(1),
        max_abs_rank_corr: Some(0.7),
        sort_by: FactorSetPriority::Fitness,
        rolling: Some(FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 20,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: Some(1),
            auto_import_global: false,
            watermark_mode: Some(RollingWatermarkMode::SegmentEnd),
        }),
        ..Default::default()
    };
    let created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "roll-parent-acc-top1".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: spec_parent_acc.clone(),
            },
        )
        .unwrap();
    let task_id = created.task_id.unwrap();
    claim_factor_set_task(&store, created.set.id, task_id, &spec_parent_acc);

    let mut backend = RecordingPrefetchBackend::new(calendar.clone(), blocked_set.clone());
    let detail = store
        .execute_study_factor_set_build_with_backend(task_id, &mut backend, None, &mut |_, _, _| {
            Ok(())
        })
        .unwrap()
        .expect("parent rolling build should complete");

    assert!(
        detail.slices.len() >= 3,
        "expected >=3 initial slices, got {}",
        detail.slices.len()
    );
    assert!(
        *backend.prefetch_invocations.lock().unwrap() > 0,
        "expected Plan::prefetch to execute for Slice 1+"
    );
    // f_acc_2 has higher mock fitness (2.02) than f_acc_1 (2.01), while blocked f_eval_high has 99.0!
    for slice in &detail.slices {
        assert_eq!(
            slice.factor_ids,
            vec![f_acc_2],
            "initial slice #{} must select only Study-accepted top-1 factor",
            slice.slice_seq
        );
    }
    for &fid in backend
        .evaluated_ids
        .lock()
        .unwrap()
        .iter()
        .chain(backend.prefetched_ids.lock().unwrap().iter())
    {
        assert!(
            !blocked_set.contains(&fid),
            "initial build / prefetch touched non-accepted parent member #{fid}"
        );
    }

    // 2. Segment 2 Holdout continuation on parent_set_id + accepted_only=true
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='completed', state_version=state_version+1 WHERE task_id=?1",
                [task_id],
            )?;
            tx.execute(
                "UPDATE studies SET current_segment_seq = 2 WHERE id = ?1",
                [study.id],
            )?;
            tx.execute(
                "UPDATE study_segments SET unlocked_at = ?1 WHERE study_id = ?2 AND seq = 2",
                rusqlite::params![TEST_NOW, study.id],
            )?;
            Ok(())
        })
        .unwrap();

    let mut seg2_backend = RecordingPrefetchBackend::new(calendar.clone(), blocked_set.clone());
    let all_slices = extend_rolling_factor_set_slices(
        &store,
        study.id,
        created.set.id,
        2,
        &mut seg2_backend,
        None,
    )
    .unwrap();
    let seg2_slices: Vec<_> = all_slices.iter().filter(|s| s.segment_seq == 2).collect();
    assert!(
        seg2_slices.len() >= 3,
        "expected >=3 holdout slices, got {}",
        seg2_slices.len()
    );
    for slice in &seg2_slices {
        assert_eq!(
            slice.factor_ids,
            vec![f_acc_2],
            "holdout slice #{} leaked non-accepted parent member",
            slice.slice_seq
        );
    }
    for &fid in seg2_backend
        .evaluated_ids
        .lock()
        .unwrap()
        .iter()
        .chain(seg2_backend.prefetched_ids.lock().unwrap().iter())
    {
        assert!(
            !blocked_set.contains(&fid),
            "holdout continuation touched non-accepted parent member #{fid}"
        );
    }

    // 3. Control: parent_set_id + auto_import_global=false + accepted_only=false + max_factors=1
    //    MUST still admit high-scoring evaluated member f_eval_high (fitness=99.0).
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE studies SET current_segment_seq = 1 WHERE id = ?1",
                [study.id],
            )?;
            Ok(())
        })
        .unwrap();
    let mut spec_parent_all = spec_parent_acc;
    spec_parent_all.accepted_only = false;
    let ctrl_created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "roll-parent-all-top1".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: spec_parent_all.clone(),
            },
        )
        .unwrap();
    let ctrl_task = ctrl_created.task_id.unwrap();
    claim_factor_set_task(&store, ctrl_created.set.id, ctrl_task, &spec_parent_all);

    let mut ctrl_backend =
        RecordingPrefetchBackend::new(calendar, [f_eval_high].into_iter().collect());
    let ctrl_detail = store
        .execute_study_factor_set_build_with_backend(
            ctrl_task,
            &mut ctrl_backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .expect("control parent rolling build should complete");
    assert!(!ctrl_detail.slices.is_empty());
    assert_eq!(
        ctrl_detail.slices[0].factor_ids,
        vec![f_eval_high],
        "control accepted_only=false must still select high-scoring evaluated parent member"
    );
}

#[test]
fn rolling_v3_recovery_ignores_legacy_rolling_v2_last_candidate_id_truncation_and_reuses_eval_cache()
 {
    use qsuite_factor_service::{RollingBuildProgress, RollingWindow};

    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    // 37 calendar days -> 4 slices with step=5, window=20, eval_horizon=1 (ends: Jan 20, 25, 30, Feb 4).
    let calendar: Vec<TradeDate> = (0..37)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    let seg_start = calendar[0].to_string();
    let seg_end = calendar[36].to_string();

    let setup = |tag: &str| {
        let dir = tempfile::tempdir().unwrap();
        let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
        let study = store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: tag,
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[StudySegmentInput {
                    name: "seg1".into(),
                    start_date: seg_start.clone(),
                    end_date: Some(seg_end.clone()),
                }],
                phases: &[StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                }],
                set_default: true,
                ignore_discovery_watermark: false,
                holdout_policy: HoldoutCombinePolicy::default(),
            })
            .unwrap();
        // #1 and #2 are both Study-accepted; #2 also has global curation manual_override='force_skip'.
        let f1 = add_factor(&store, "close", &seg_start);
        let f2 = add_factor(&store, "open", &seg_start);
        assert!(f1 < f2);
        store
            .write_tx(|tx| {
                for fid in [f1, f2] {
                    tx.execute(
                        "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                         VALUES (?1, ?2, 'accepted', 'manual', ?3, ?3)",
                        rusqlite::params![study.id, fid, TEST_NOW],
                    )?;
                }
                tx.execute(
                    "INSERT INTO factor_curations(
                        factor_id, curation_version, verdict, manual_override,
                        canonical_hash, oriented_canonical_hash, asset_scope, field_groups,
                        has_outer_ind_neut, has_standard_windows, ast_nodes, ast_depth, warmup_days, curated_at
                     ) VALUES (?1, 1, 'keep', 'force_skip', 'ch2', 'och2', 'universal', 'ohlcv', 0, 1, 1, 1, 0, ?2)",
                    rusqlite::params![f2, TEST_NOW],
                )?;
                Ok(())
            })
            .unwrap();
        let spec = FactorSetFilterSpec {
            accepted_only: true,
            max_factors: Some(1),
            sort_by: FactorSetPriority::Fitness,
            rolling: Some(FactorSetRollingSpec {
                step_bars: 5,
                window_bars: 20,
                eval_horizon: 1,
                head_quantile: 0.1,
                max_replacements: None,
                auto_import_global: true,
                watermark_mode: Some(RollingWatermarkMode::SegmentEnd),
            }),
            ..Default::default()
        };
        let created = store
            .create_study_factor_set(
                None,
                &CreateStudyFactorSetInput {
                    name: "roll-v2-to-v3".into(),
                    description: None,
                    tags: vec![],
                    source_kind: FactorSetSourceKind::Derived,
                    source_model_id: None,
                    factor_ids: None,
                    spec: spec.clone(),
                },
            )
            .unwrap();
        let task_id = created.task_id.unwrap();
        claim_factor_set_task(&store, created.set.id, task_id, &spec);
        (dir, store, study, created.set.id, task_id, spec, f1, f2)
    };

    // 1. Cold run on fixed rolling_v3: all 4 slices select high-scoring #2 (fitness=99.0).
    let (_cold_dir, cold_store, _cold_study, _cold_set, cold_task, _cold_spec, _cold_f1, cold_f2) =
        setup("cold-v3");
    let mut cold_backend =
        RecordingPrefetchBackend::new(calendar.clone(), [cold_f2].into_iter().collect());
    let cold_detail = cold_store
        .execute_study_factor_set_build_with_backend(
            cold_task,
            &mut cold_backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .expect("cold rolling build should complete");
    assert_eq!(cold_detail.slices.len(), 4);
    for slice in &cold_detail.slices {
        assert_eq!(slice.factor_ids, vec![cold_f2]);
    }

    // 2. Resumed run from legacy rolling_v2 checkpoint with last_candidate_id = f1 (truncating #2)
    //    AND pre-existing cached factor_evals for f1 on slice 0's window hash.
    let (_res_dir, res_store, res_study, res_set_id, res_task, res_spec, f1, f2) =
        setup("resume-from-v2");
    let cal_strings: Vec<String> = calendar.iter().map(ToString::to_string).collect();
    let cal_hash = format!("hash-{}", calendar[36]);
    let mut v2_hasher = Sha256::new();
    v2_hasher.update(
        serde_json::to_vec(&(
            "rolling_v2",
            res_study.id,
            res_set_id,
            1_i32,
            &res_spec,
            &cal_hash,
            &cal_strings,
        ))
        .unwrap(),
    );
    let legacy_v2_digest = format!("{:x}", v2_hasher.finalize());

    // Slice 0 window is calendar[0..=19] -> eval_config_hash = "hash-{calendar[19]}".
    let slice0_end = calendar[19];
    let slice0_hash = format!("hash-{slice0_end}");
    let f1_checked = compile("[steps]\noutput = 'close'").unwrap();
    let mut f1_digest = Sha256::new();
    f1_digest.update(f1.to_le_bytes());
    f1_digest.update((f1_checked.expr_toml.len() as u64).to_le_bytes());
    f1_digest.update(f1_checked.expr_toml.as_bytes());
    let f1_input_digest = format!("{:x}", f1_digest.finalize());

    // Pre-populate valid window eval cache for f1 on slice 0 (simulating interrupted v2 run).
    let ic = qsuite_factor_types::eval::IcSummary {
        periods: 10,
        mean: Some(0.05),
        std: Some(0.1),
        ir: Some(0.5),
        annualized_ir: Some(2.0),
        t_stat: Some(3.0),
        win_rate: Some(0.6),
    };
    let cached_f1_report = qsuite_factor_types::eval::FactorEvalReport {
        scope_coverage: None,
        expr_hash: f1_checked.expr_hash,
        eval_config_hash: slice0_hash.clone(),
        param_overrides_json: "{}".into(),
        config: qsuite_factor_types::eval::EvalSummaryConfig {
            start_date: calendar[0],
            end_date: slice0_end,
            data_latest_date: slice0_end,
            trading_days: 10,
            warmup_days: 0,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 0,
            neutralize: NeutralizeMode::None,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: false,
        },
        ic: ic.clone(),
        rank_ic: ic,
        portfolio: qsuite_factor_types::eval::PortfolioMetrics {
            excess_pnl: 1.0,
            total_excess_return: 0.2,
            ann_excess_return: 0.25,
            ann_raw_return: 0.25,
            ann_excess_vol: Some(0.1),
            ir: Some(2.5),
            max_drawdown: 0.04,
            max_dd_days: 2,
            calmar: Some(5.0),
            win_days_ratio: 0.65,
            fitness: Some(2.01),
            avg_long_count: 50.0,
            avg_pool_count: 100.0,
            one_sided_turnover: Some(0.1),
            two_sided_turnover: Some(0.2),
            margin_bps: Some(15.0),
        },
        constraints: qsuite_factor_types::eval::ConstraintStats::default(),
        research: Some(ResearchMetrics {
            coverage: Some(0.95),
            tie_ratio: Some(0.01),
            rank_autocorr_1d: Some(0.7),
            custom_head_ann_excess: Some(0.25),
            custom_head_one_sided_turnover: Some(0.1),
            top5_ann_excess_5d: Some(0.25),
            top5_one_sided_turnover_5d: Some(0.1),
            top5_ir_5d: Some(3.0),
            ..Default::default()
        }),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    };
    res_store
        .upsert_window_evals_and_fingerprints(&[(f1, &cached_f1_report)], &[])
        .unwrap();

    // Persist the legacy rolling_v2 checkpoint (slice 0 completed with [f1] and last_candidate_id = f1,
    // slice 1 in progress with last_candidate_id = f1).
    let plan = res_store.prepare_factor_set_build(res_task).unwrap();
    let legacy_progress = RollingBuildProgress {
        plan_digest: legacy_v2_digest.clone(),
        completed: vec![RollingWindow {
            cne5: None,
            last_candidate_id: f1,
            input_digest: f1_input_digest.clone(),
            eval_config_hash: Some(slice0_hash.clone()),
            selected: vec![f1],
            quota_shortfalls: Vec::new(),
        }],
        current: Some(RollingWindow {
            cne5: None,
            last_candidate_id: f1,
            input_digest: f1_input_digest,
            eval_config_hash: Some(format!("hash-{}", calendar[24])),
            selected: Vec::new(),
            quota_shortfalls: Vec::new(),
        }),
        position: None,
    };
    assert!(
        res_store
            .record_rolling_progress(
                res_task,
                plan.run_epoch,
                Some(plan.commit_seq + 1),
                4,
                "legacy v2",
                &legacy_progress,
            )
            .unwrap()
    );

    // Resume on fixed rolling_v3: MUST ignore legacy v2 plan_digest / last_candidate_id truncation,
    // match cold run 100% (4/4 slices selecting [f2]), AND reuse cached f1 report on slice 0!
    let mut res_backend = RecordingPrefetchBackend::new(calendar, [f2].into_iter().collect());
    let res_detail = res_store
        .execute_study_factor_set_build_with_backend(
            res_task,
            &mut res_backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .expect("resumed rolling build should complete");

    assert_eq!(res_detail.slices.len(), cold_detail.slices.len());
    for (res_slice, cold_slice) in res_detail.slices.iter().zip(&cold_detail.slices) {
        assert_eq!(
            res_slice.factor_ids, cold_slice.factor_ids,
            "slice #{} diverged between cold run and v2->v3 recovery",
            res_slice.slice_seq
        );
        assert_eq!(res_slice.factor_ids, vec![f2]);
    }
    // f1 was cached on slice 0 (evaluated only 3 times for slices 1..=3), while f2 was evaluated 4 times (slices 0..=3).
    let foreground = res_backend.evaluated_ids.lock().unwrap();
    let prefetched = res_backend.prefetched_ids.lock().unwrap();
    let eval_ids = foreground.iter().chain(prefetched.iter());
    assert_eq!(
        eval_ids.clone().filter(|&&id| id == f1).count(),
        3,
        "slice 0 cached factor_evals row for f1 must be reused during v2->v3 recovery"
    );
    assert_eq!(eval_ids.filter(|&&id| id == f2).count(), 4);

    // Verify final checkpoint was upgraded to rolling_v3 with last_candidate_id == f2.
    let updated_plan = res_store.prepare_factor_set_build(res_task).unwrap();
    let saved = updated_plan
        .rolling_progress
        .expect("rolling_v3 checkpoint should be persisted");
    assert_ne!(saved.plan_digest, legacy_v2_digest);
    assert_eq!(saved.completed.len(), 4);
    assert!(saved.completed.iter().all(|w| w.last_candidate_id == f2));
}

#[test]
fn pit_and_rolling_parent_set_with_include_ids_publish_consistent_accepted_only_members() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let base = TradeDate::from_ymd(2024, 1, 1).unwrap().days_since_epoch();
    let calendar: Vec<TradeDate> = (0..37)
        .map(|i| TradeDate::from_days_since_epoch(base + i).unwrap())
        .collect();
    let seg_start = calendar[0].to_string();
    let seg_end = calendar[36].to_string();

    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "pit-rolling-parent-include-ids",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "seg1".into(),
                start_date: seg_start.clone(),
                end_date: Some(seg_end.clone()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();

    // Parent set has #1 accepted + #2 evaluated (high fitness=99.0).
    let f1_acc = add_factor(&store, "close", &seg_start);
    let f2_eval_high = add_factor(&store, "open", &seg_start);
    store
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES (?1, ?2, 'accepted', 'manual', ?3, ?3)",
                rusqlite::params![study.id, f1_acc, TEST_NOW],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES (?1, ?2, 'evaluated', 'manual', ?3, ?3)",
                rusqlite::params![study.id, f2_eval_high, TEST_NOW],
            )?;
            Ok(())
        })
        .unwrap();

    let parent = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "parent-2".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f1_acc, f2_eval_high]),
            },
        )
        .unwrap()
        .set;

    // 1. PIT build + publish with parent_set_id + include_ids=[f2_eval_high] + accepted_only=true -> ONLY [f1_acc]
    let pit_spec_acc = FactorSetFilterSpec {
        parent_set_id: Some(parent.id),
        eval_end: Some(calendar[36]),
        accepted_only: true,
        include_ids: vec![f2_eval_high],
        ..Default::default()
    };
    let pit_created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "pit-parent-inc-acc".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: pit_spec_acc.clone(),
            },
        )
        .unwrap();
    let pit_task = pit_created.task_id.unwrap();
    claim_factor_set_task(&store, pit_created.set.id, pit_task, &pit_spec_acc);
    let mut pit_backend =
        RecordingPrefetchBackend::new(calendar.clone(), [f2_eval_high].into_iter().collect());
    let pit_detail = store
        .execute_study_factor_set_build_with_backend(
            pit_task,
            &mut pit_backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .expect("PIT build should publish");
    assert_eq!(pit_detail.factor_ids, vec![f1_acc]);
    assert!(
        !pit_backend
            .evaluated_ids
            .lock()
            .unwrap()
            .contains(&f2_eval_high),
        "PIT build must never evaluate non-accepted include_ids factor"
    );
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='completed', state_version=state_version+1 WHERE task_id=?1",
                [pit_task],
            )?;
            Ok(())
        })
        .unwrap();

    // 2. Rolling build + publish with parent_set_id + include_ids=[f2_eval_high] + accepted_only=true -> ONLY [f1_acc]
    let roll_spec_acc = FactorSetFilterSpec {
        parent_set_id: Some(parent.id),
        accepted_only: true,
        include_ids: vec![f2_eval_high],
        rolling: Some(FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 20,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: None,
            auto_import_global: false,
            watermark_mode: Some(RollingWatermarkMode::SegmentEnd),
        }),
        ..Default::default()
    };
    let roll_created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "roll-parent-inc-acc".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: roll_spec_acc.clone(),
            },
        )
        .unwrap();
    let roll_task = roll_created.task_id.unwrap();
    claim_factor_set_task(&store, roll_created.set.id, roll_task, &roll_spec_acc);
    let mut roll_backend =
        RecordingPrefetchBackend::new(calendar.clone(), [f2_eval_high].into_iter().collect());
    let roll_detail = store
        .execute_study_factor_set_build_with_backend(
            roll_task,
            &mut roll_backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .expect("rolling build should publish");
    assert_eq!(roll_detail.factor_ids, vec![f1_acc]);
    assert!(
        roll_detail
            .slices
            .iter()
            .all(|s| s.factor_ids == vec![f1_acc])
    );
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='completed', state_version=state_version+1 WHERE task_id=?1",
                [roll_task],
            )?;
            Ok(())
        })
        .unwrap();

    // 3. Control: PIT build + publish with accepted_only=false + include_ids=[f2_eval_high] -> publishes BOTH [f1_acc, f2_eval_high]
    let mut pit_spec_ctrl = pit_spec_acc;
    pit_spec_ctrl.accepted_only = false;
    let pit_ctrl_created = store
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "pit-parent-inc-all".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
                spec: pit_spec_ctrl.clone(),
            },
        )
        .unwrap();
    let pit_ctrl_task = pit_ctrl_created.task_id.unwrap();
    claim_factor_set_task(
        &store,
        pit_ctrl_created.set.id,
        pit_ctrl_task,
        &pit_spec_ctrl,
    );
    let mut pit_ctrl_backend =
        RecordingPrefetchBackend::new(calendar, [f2_eval_high].into_iter().collect());
    let pit_ctrl_detail = store
        .execute_study_factor_set_build_with_backend(
            pit_ctrl_task,
            &mut pit_ctrl_backend,
            None,
            &mut |_, _, _| Ok(()),
        )
        .unwrap()
        .expect("control PIT build should publish");
    let mut got_ctrl = pit_ctrl_detail.factor_ids;
    got_ctrl.sort_unstable();
    assert_eq!(got_ctrl, vec![f1_acc, f2_eval_high]);
}
