//! Fixed GP inputs with real SQLite/CAS persistence and worker-side CurateScreen.
//! The first checkpoint captures fitness before final review can overwrite elite diagnostics.

use super::*;
use crate::gp::{GpSplitDates, compute_split_dates};
use qsuite_factor_types::gp::{
    GpCorrelationStats, GpEvolutionCorrelationStats, GpFinalReviewStats,
};

const START: &str = "2020-01-01";
const END: &str = "2024-12-31";
const FULL: &str = "gp-mock-fp";
const MODEL: &[u8] = b"stored-gp-history-gru";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fault {
    None,
    FailOnce,
    FailFactor(i64),
    WrongKey,
    WrongEnd,
    ShortPayload,
    WrongId,
    WrongDimensions,
    MissingCandidate,
    MissingComparison,
    FinalExact,
}

struct Arena {
    fixture: Fixture,
    id: i64,
    ids: Vec<i64>,
    config: GpMineConfig,
    snapshot: u32,
    history: [i8; 4],
    fault: Fault,
}

impl Arena {
    fn new(n: usize) -> Self {
        let fixture = Fixture::empty();
        let svc = &fixture.store;
        let arena = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                name: "training-fingerprints",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                start_date: START,
                end_date: END,
                ..Default::default()
            })
            .unwrap();
        let mut ids = Vec::new();
        for raw in ["ts_mean(close, 250)", "volume"].into_iter().take(n) {
            let checked = qsuite_factor::compile_expr(
                MarketDomain::CnA,
                &format!("[steps]\noutput = '{raw}'"),
            )
            .unwrap();
            let saved = svc
                .arenas()
                .save_mined_factor(SaveMinedFactorCmd {
                    arena_id: arena.id,
                    job_id: None,
                    factor: CreateFactorCmd {
                        market: MarketDomain::CnA,
                        name: None,
                        description: None,
                        definition: FactorDefinition::Expr {
                            checked: &checked,
                            parents: &[],
                        },
                        origin: FactorCreateOrigin::Mined {
                            source: MinedFactorSource::Llm,
                            source_model: Some("history"),
                            arena_id: arena.id,
                        },
                        on_duplicate: DuplicatePolicy::ReuseOriented,
                    },
                    eval: EvalReportPayload::CrossSectional(&mock_report(&checked.expr_hash, END)),
                    fingerprint: None,
                    status: MiningArenaFactorStatus::Accepted,
                    status_note: None,
                })
                .unwrap();
            ids.push(saved.factor.id);
        }
        // Full-range fingerprints deliberately match the final candidate exactly.
        let mut blobs = BlobAttachmentBuilder::new();
        let full = mock_wire_fp(FULL, &svc.blobs_dir(), &mut blobs)
            .unpack(blobs.as_bytes())
            .unwrap();
        svc.evals()
            .upsert_fingerprints(&ids.iter().map(|&id| (id, &full)).collect::<Vec<_>>())
            .unwrap();
        let mut config = GpMineConfig {
            seed: GpSeedConfig {
                mode: GpSeedMode::Random,
                ..Default::default()
            },
            evolution: GpEvolutionConfig {
                population_size: 12,
                generations: 1,
                rng_seed: 7,
                elitism_count: 2,
                tournament_size: 2,
                max_accepted: 5,
                ..Default::default()
            },
            ..Default::default()
        };
        config.window_probe.enabled = false;
        config.fitness.size_penalty = 0.;
        Self {
            fixture,
            id: arena.id,
            ids,
            config,
            snapshot: 1,
            history: [-4, 3, 0, 0],
            fault: Fault::None,
        }
    }

    fn split(&self) -> GpSplitDates {
        compute_split_dates(START, END, self.config.split.evo_train_ratio).unwrap()
    }

    fn key(&self) -> String {
        format!("train-{}-{}", self.snapshot, self.split().train_end)
    }

    fn training_fp(&self, row: [i8; 4]) -> FactorFingerprint {
        FactorFingerprint {
            fp_config_hash: self.key().parse().unwrap(),
            data_latest_date: END.parse().unwrap(),
            start_date: self.split().train_start,
            end_date: self.split().train_end,
            universe: "all-stock".into(),
            neutralize: NeutralizeMode::Sector,
            sample_days: 4,
            security_count: 4,
            coverage_ratio: 1.0,
            data: row.repeat(4),
        }
    }

    fn history_fp(&self, id: i64) -> FactorFingerprint {
        self.training_fp(if self.ids.len() == 2 && id == self.ids[0] {
            [0, 1, 0, 0]
        } else {
            self.history
        })
    }

    fn seed(&self, id: i64) {
        self.fixture
            .store
            .evals()
            .upsert_fingerprints(&[(id, &self.history_fp(id))])
            .unwrap();
    }

    fn run(&self) -> Trace {
        let trace = self.execute();
        assert!(trace.error.is_none(), "{trace:?}");
        trace
    }

    fn execute(&self) -> Trace {
        let svc = &self.fixture.store;
        let run = svc
            .create_gp_mining_run(CreateGpMiningRunInput {
                mining_arena_id: self.id,
                name: "training",
                config: &self.config,
                submitted_by: None,
            })
            .unwrap();
        let mut data = qsuite_data_engine::DataEngine::new(qsuite_store::DataStore::new(
            self.fixture.dir.join("market"),
        ));
        let mut trace = Trace::default();
        KernelSession::with_local_cache(&mut data, &ComputePool::new(1), |kernel| {
            let mut backend = Backend {
                arena: self,
                kernel,
                trace: &mut trace,
                other: GpMockBackend {
                    hist_factor_id: self.ids.first().copied().unwrap_or_default(),
                    arena_end: END.into(),
                    blobs_dir: svc.blobs_dir(),
                    trace: Default::default(),
                    eval_seq: Arc::new(AtomicUsize::new(0)),
                    fail_screen_on_call: None,
                    fail_screen_kind: ScreenFailKind::TooLarge,
                },
            };
            let mut checkpoints = Vec::new();
            let outcome = execute_gp_run(
                svc,
                run.task_id,
                &mut backend,
                &svc.blobs_dir(),
                None,
                &AtomicBool::new(false),
                &AtomicBool::new(false),
                |state| {
                    checkpoints.push(state.clone());
                    Ok(())
                },
                None,
            );
            trace.stats = svc.gp_correlation_stats(run.task_id).unwrap().unwrap();
            if let Err(error) = outcome.as_ref() {
                trace.error = Some(error.to_string());
                if self.fault == Fault::FinalExact {
                    assert_eq!(checkpoints.len(), 1);
                    assert_eq!(trace.validation, 1);
                    return;
                }
                assert!(checkpoints.is_empty());
                assert!(
                    svc.get_gp_mining_run_detail(run.task_id, None)
                        .unwrap()
                        .generations
                        .is_empty()
                );
                assert_eq!(trace.validation, 0);
                assert_eq!(trace.stats.evolution.compared, 0);
                assert_eq!(trace.stats.evolution.penalized, 0);
                return;
            }
            assert_eq!(outcome.unwrap(), GpRunOutcome::Completed);
            let [scored] = checkpoints[0].hall_of_fame.entries.as_slice() else {
                panic!("expected one viable candidate")
            };
            trace.candidate = scored.individual.canonical_hash.clone();
            trace.corr = scored.max_range_corr;
            trace.fitness = scored.fitness.unwrap();
        });
        trace
    }
}

#[derive(Default, Debug)]
struct Trace {
    error: Option<String>,
    stats: GpCorrelationStats,
    candidate: String,
    backfills: Vec<Vec<i64>>,
    models: Vec<i64>,
    screens: Vec<(String, u64)>,
    transferred: Vec<i64>,
    validation: usize,
    exact: usize,
    corr: f64,
    fitness: f64,
}

struct Backend<'a> {
    arena: &'a Arena,
    kernel: &'a mut dyn KernelBackend,
    trace: &'a mut Trace,
    other: GpMockBackend,
}

impl KernelBackend for Backend<'_> {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        let split = self.arena.split();
        let meta = |warmup_days| ContextMeta {
            warmup_days,
            fp_config_hash: self.arena.key(),
            panel_scope: "train".into(),
            expected_dims: (4, 4),
        };
        match req {
            ComputeRequest::EvalGpBatch(batch) if batch.subperiod_count == 4 => {
                assert_eq!(batch.eval.start, split.train_start);
                assert_eq!(batch.eval.end, Some(split.train_end));
                assert_eq!(batch.fp.is_some(), !self.arena.ids.is_empty());
                let mut blobs = Vec::new();
                let mut items = Vec::new();
                for item in batch.items {
                    // Sparse key. ICIR, stability and turnover all contribute exactly one.
                    let viable = item.key_id == 7;
                    let fingerprint = if viable
                        && batch.fp.is_some()
                        && self.arena.fault != Fault::MissingCandidate
                    {
                        Some(WireFingerprint::attach(
                            self.arena.training_fp([1, 0, 0, 0]),
                            &mut blobs,
                        )?)
                    } else {
                        None
                    };
                    items.push(EvalGpBatchItemResult {
                        key_id: item.key_id,
                        metrics: Ok(GpFastMetrics {
                            coverage_ratio: 0.9,
                            max_tie_ratio: 0.05,
                            ic_periods: 150,
                            rank_ic_mean: Some(0.05),
                            rank_ic_std: Some(0.06),
                            rank_ic_ann_ir: Some(1.),
                            pos_subperiod_ratio: 0.75,
                            rank_autocorr_1d: Some(0.8),
                            viable,
                        }),
                        fingerprint,
                    });
                }
                Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                    meta: meta(batch.warmup_days),
                    items,
                    blobs,
                    perf: Default::default(),
                    batch: Default::default(),
                }))
            }
            ComputeRequest::ComputeFingerprints(batch) => {
                assert_eq!(batch.eval.start, split.train_start);
                assert_eq!(batch.eval.end, Some(split.train_end));
                assert_eq!(batch.fp.sample_days, 60);
                self.trace
                    .backfills
                    .push(batch.items.iter().map(|x| x.0).collect());
                match self.arena.fault {
                    Fault::FailOnce if self.trace.backfills.len() == 1 => {
                        return Err(ProtoError::Storage("transient fingerprint error".into()));
                    }
                    Fault::FailFactor(id) if batch.items.iter().any(|item| item.0 == id) => {
                        return Err(ProtoError::Config(format!("bad seed {id}")));
                    }
                    _ => {}
                }
                let mut blobs = Vec::new();
                let mut fingerprints = Vec::new();
                for (id, raw) in batch.items {
                    let spec = qsuite_factor::compile_expr(MarketDomain::CnA, &raw).unwrap();
                    assert!(batch.warmup_days >= spec.warmup_days);
                    let mut fp = self.arena.history_fp(id);
                    if self.arena.fault == Fault::ShortPayload {
                        fp.sample_days = 3;
                        fp.data.truncate(fp.sample_days * fp.security_count);
                    }
                    let mut wire = WireFingerprint::attach(fp, &mut blobs)?;
                    match self.arena.fault {
                        Fault::WrongKey => wire.fp_config_hash = FULL.into(),
                        Fault::WrongEnd => wire.end_date = END.into(),
                        Fault::ShortPayload => {
                            wire.sample_days = 4;
                            wire.expanded_len = 16;
                        }
                        Fault::WrongDimensions => wire.security_count += 1,
                        _ => {}
                    }
                    let id = if self.arena.fault == Fault::WrongId {
                        id + 100
                    } else {
                        id
                    };
                    fingerprints.push((id, wire));
                }
                Ok(ComputeResponse::FingerprintsComputed(
                    ComputeFingerprintsOutput {
                        meta: meta(batch.warmup_days),
                        fingerprints,
                        blobs,
                        perf: Default::default(),
                    },
                ))
            }
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::Fingerprints { sources },
                eval,
                fp,
                blobs: models,
            }) => {
                assert_eq!(eval.start, split.train_start);
                assert_eq!(eval.end, Some(split.train_end));
                assert_eq!(fp.sample_days, 60);
                let mut fingerprints = Vec::new();
                let mut blobs = Vec::new();
                for (id, source) in sources {
                    let WireFactorSource::Gru { model_blob, .. } = source else {
                        panic!("expected an archived GRU")
                    };
                    assert_eq!(model_blob.bytes(&models)?, MODEL);
                    self.trace.models.push(id);
                    fingerprints.push((
                        id,
                        WireFingerprint::attach(self.arena.history_fp(id), &mut blobs)?,
                    ));
                }
                Ok(ComputeResponse::EvalGru(Box::new(
                    EvalGruResponse::Fingerprints(ComputeFingerprintsOutput {
                        meta: meta(0),
                        fingerprints,
                        blobs,
                        perf: Default::default(),
                    }),
                )))
            }
            ComputeRequest::CurateScreen(batch) => {
                if batch.fp_config_hash == FULL {
                    assert_eq!(self.trace.validation, 1);
                } else {
                    assert_eq!(batch.fp_config_hash, self.arena.key());
                    assert_eq!(self.trace.validation, 0);
                    assert!(!batch.include_intra_candidates && !batch.signed);
                    self.trace
                        .transferred
                        .extend(batch.added_reps.iter().map(|r| r.factor_id));
                    if self.arena.fault == Fault::MissingComparison {
                        return Ok(ComputeResponse::CurationScreened(
                            CurateScreenOutput::Screened {
                                comparisons: 0,
                                matches: vec![vec![]; batch.candidates.len()],
                            },
                        ));
                    }
                }
                let hash = batch.fp_config_hash.clone();
                let response = self
                    .kernel
                    .execute_request(ComputeRequest::CurateScreen(batch), stop)?;
                if let ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                    comparisons,
                    ..
                }) = &response
                {
                    self.trace.screens.push((hash, *comparisons));
                }
                Ok(response)
            }
            other => {
                match &other {
                    ComputeRequest::EvalGpBatch(batch) => {
                        self.trace.validation += 1;
                        assert_eq!(batch.eval.start, split.val_start);
                        assert_eq!(batch.eval.end, Some(split.val_end));
                        assert!(batch.fp.is_none());
                    }
                    ComputeRequest::EvalCandidates(batch) => {
                        assert_eq!(batch.eval.start, split.train_start);
                        assert_eq!(batch.eval.end, Some(split.val_end));
                    }
                    ComputeRequest::ExactDedup(_) => {
                        self.trace.exact += 1;
                        if self.arena.fault == Fault::FinalExact {
                            return Err(ProtoError::Storage("final exact failed".into()));
                        }
                    }
                    _ => {}
                }
                self.other.execute_request(other, stop)
            }
        }
    }
}

#[test]
fn cold_partial_and_hot_cache_have_identical_first_scores() {
    let mut traces = Vec::new();
    for hits in 0..=2 {
        let arena = Arena::new(2);
        for &id in &arena.ids[..hits] {
            arena.seed(id)
        }
        let svc = &arena.fixture.store;
        let full_hashes = || {
            svc.list_fingerprints(FULL, &arena.ids)
                .unwrap()
                .into_iter()
                .map(|fp| (fp.factor_id, fp.blob_sha256))
                .collect::<Vec<_>>()
        };
        let full = full_hashes();
        assert_eq!(full.len(), 2);
        let trace = arena.run();
        println!("hits={hits}: {trace:?}");
        assert_eq!(
            trace.stats.evolution,
            GpEvolutionCorrelationStats {
                total: 2,
                cache_hits: hits,
                missing: 2 - hits,
                backfilled: 2 - hits,
                available: 2,
                compared: 1,
                penalized: 1,
                ..Default::default()
            }
        );
        assert_eq!(trace.backfills.concat(), arena.ids[hits..]);
        assert_eq!(trace.backfills.len(), usize::from(hits < 2));
        // The only above-threshold match is in the second shard. Use the maximum once.
        assert_eq!(
            trace.screens,
            [(arena.key(), 1), (arena.key(), 1), (FULL.into(), 2)]
        );
        assert_eq!(
            trace.stats.final_review,
            GpFinalReviewStats {
                total: 2,
                screened: 1,
                exact: 1
            }
        );
        assert_eq!(trace.exact, 1);
        assert!((trace.corr - 0.8).abs() < 1e-12);
        assert!((trace.fitness - 0.49).abs() < 1e-12);
        let rows = svc.list_fingerprints(&arena.key(), &arena.ids).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .all(|row| row.end_date == arena.split().train_end)
        );
        assert_eq!(full_hashes(), full);
        traces.push(trace);
    }
    assert!(
        traces.windows(2).all(|t| t[0].candidate == t[1].candidate
            && t[0].fitness.to_bits() == t[1].fitness.to_bits())
    );
}

#[test]
fn failed_final_exact_keeps_completed_screen_and_evolution_counts() {
    let mut arena = Arena::new(2);
    arena.fault = Fault::FinalExact;
    let trace = arena.execute();
    assert!(trace.error.unwrap().contains("final exact failed"));
    assert_eq!(trace.stats.evolution.compared, 1);
    assert_eq!(trace.stats.evolution.penalized, 1);
    assert_eq!(
        trace.stats.final_review,
        GpFinalReviewStats {
            total: 2,
            screened: 1,
            exact: 0,
        }
    );
}

#[test]
fn empty_arena_and_compared_below_or_at_threshold_are_distinct() {
    let empty = Arena::new(0).run();
    assert_eq!(
        empty.stats.evolution,
        GpEvolutionCorrelationStats::default()
    );
    assert!(empty.screens.is_empty() && empty.backfills.is_empty());
    assert_eq!(empty.fitness, 1.);
    for (row, corr) in [([1, 1, 1, 1], 0.5), ([0, 1, 0, 0], 0.)] {
        let mut arena = Arena::new(1);
        arena.history = row;
        let trace = arena.run();
        assert_eq!(trace.stats.evolution.compared, 1);
        assert_eq!(trace.stats.evolution.penalized, 0);
        assert_eq!(trace.corr, corr);
        assert_eq!(trace.fitness, 1.);
        assert_eq!(trace.exact, 1);
    }
}

#[test]
fn repeat_reuses_training_cache_until_snapshot_or_cutoff_changes() {
    let mut arena = Arena::new(1);
    let first = arena.key();
    let cold = arena.run();
    assert_eq!(cold.backfills.concat(), arena.ids);
    let warm = arena.run();
    assert_eq!(warm.stats.evolution.cache_hits, 1);
    assert!(warm.backfills.is_empty());
    arena.config.split.evo_train_ratio = 0.6;
    let changed_cutoff = arena.key();
    assert_ne!(changed_cutoff, first);
    assert_eq!(arena.run().backfills.concat(), arena.ids);
    arena.snapshot += 1;
    assert_ne!(arena.key(), changed_cutoff);
    assert_eq!(arena.run().backfills.concat(), arena.ids);
    for key in [first, changed_cutoff, arena.key(), FULL.to_owned()] {
        assert_eq!(
            arena
                .fixture
                .store
                .list_fingerprints(&key, &arena.ids)
                .unwrap()
                .len(),
            1
        );
    }
}

#[test]
fn full_interval_metadata_under_the_training_key_is_never_used_for_selection() {
    let arena = Arena::new(2);
    let [a, b] = arena.ids[..] else {
        unreachable!()
    };
    arena.seed(a);
    let mut stale = arena.training_fp([0, 1, 0, 0]);
    stale.end_date = END.parse().unwrap();
    arena
        .fixture
        .store
        .evals()
        .upsert_fingerprints(&[(b, &stale)])
        .unwrap();
    let result = arena.run();
    assert_eq!(result.backfills, [vec![b]]);
    assert_eq!(result.stats.evolution.cache_hits, 1);
    assert_eq!(result.stats.evolution.unreadable, 1);
    assert_eq!(result.stats.evolution.penalized, 1);
    assert_eq!(arena.run().stats.evolution.cache_hits, 2);
}

#[test]
fn corrupt_blob_and_wrong_dimensions_are_repaired_and_reused() {
    let arena = Arena::new(2);
    let svc = &arena.fixture.store;
    let [a, b] = arena.ids[..] else {
        unreachable!()
    };
    arena.seed(a);
    let rec = svc.list_fingerprints(&arena.key(), &[a]).unwrap().remove(0);
    let path =
        qsuite_storage::blobs::blob_path(&svc.blobs_dir(), rec.blob_sha256.as_str()).unwrap();
    std::fs::write(path, b"corrupt").unwrap();
    let wrong_dims = FactorFingerprint {
        security_count: 8,
        sample_days: 2,
        ..arena.history_fp(b)
    };
    svc.evals()
        .upsert_fingerprints(&[(b, &wrong_dims)])
        .unwrap();
    let trace = arena.run();
    assert_eq!(
        trace.stats.evolution,
        GpEvolutionCorrelationStats {
            total: 2,
            unreadable: 1,
            dimension_mismatch: 1,
            backfilled: 2,
            available: 2,
            compared: 1,
            penalized: 1,
            ..Default::default()
        }
    );
    assert_eq!(trace.backfills.concat(), arena.ids);
    assert_eq!(arena.run().stats.evolution.cache_hits, 2);
}

#[test]
fn undecodable_worker_output_is_not_counted_as_a_successful_backfill() {
    let mut arena = Arena::new(1);
    arena.fault = Fault::ShortPayload;
    let result = arena.execute();
    assert!(
        result
            .error
            .unwrap()
            .contains("unreadable GP training fingerprint")
    );
    assert_eq!(result.backfills, [arena.ids]);
    assert_eq!(
        result.stats.evolution,
        GpEvolutionCorrelationStats {
            total: 1,
            missing: 1,
            failed: 1,
            ..Default::default()
        }
    );
}

#[test]
fn worker_detects_short_zlib_stream_and_repairs_only_that_entry() {
    let mut arena = Arena::new(2);
    let svc = &arena.fixture.store;
    let [good, bad] = arena.ids[..] else {
        unreachable!()
    };
    arena.seed(good);
    // A valid CAS blob with three sample days is referenced by four-day metadata.
    let mut short = arena.history_fp(bad);
    short.sample_days = 3;
    short
        .data
        .truncate(short.security_count * short.sample_days);
    svc.evals().upsert_fingerprints(&[(bad, &short)]).unwrap();
    svc.write_tx(|tx| {
        let changed = tx.execute(
            "UPDATE factor_fingerprints SET sample_days=4 WHERE factor_id=?1 AND fp_config_hash=?2",
            rusqlite::params![bad, arena.key()],
        )?;
        assert_eq!(changed, 1);
        Ok(())
    })
    .unwrap();
    let rec = svc
        .list_fingerprints(&arena.key(), &[bad])
        .unwrap()
        .remove(0);
    let mut blobs = BlobAttachmentBuilder::new();
    let wire = pack_wire_fingerprint(&rec, &svc.blobs_dir(), &mut blobs).unwrap();
    assert!(wire.verify_compressed_attachment(blobs.as_bytes()).is_ok());
    assert!(wire.unpack(blobs.as_bytes()).is_err());

    arena.fault = Fault::FailFactor(bad);
    let failed = arena.execute();
    let error = failed.error.unwrap();
    assert!(
        error.contains("bad seed") && error.contains("affected=1"),
        "{error}"
    );
    assert_eq!(
        failed.stats.evolution,
        GpEvolutionCorrelationStats {
            total: 2,
            cache_hits: 1,
            unreadable: 1,
            available: 1,
            failed: 1,
            ..Default::default()
        }
    );
    arena.fault = Fault::None;
    let repaired = arena.run();
    assert_eq!(repaired.backfills, [vec![bad]]);
    assert_eq!(
        repaired.stats.evolution,
        GpEvolutionCorrelationStats {
            total: 2,
            cache_hits: 1,
            unreadable: 1,
            backfilled: 1,
            available: 2,
            compared: 1,
            penalized: 1,
            ..Default::default()
        }
    );
    assert!((repaired.fitness - 0.49).abs() < 1e-12);
    let warm = arena.run();
    assert!(warm.backfills.is_empty());
    assert_eq!(warm.stats.evolution.cache_hits, 2);
}

#[test]
fn lookup_failure_retries_and_reports_all_affected_factors() {
    let arena = Arena::new(2);
    arena
        .fixture
        .store
        .write_tx(|tx| {
            tx.execute(
                "ALTER TABLE factor_fingerprints RENAME TO unavailable_fingerprints",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let failed = arena.execute();
    let error = failed.error.unwrap();
    assert!(
        error.contains("query failed") && error.contains("affected=2"),
        "{error}"
    );
    assert!(failed.backfills.is_empty());
    assert_eq!(
        failed.stats.evolution,
        GpEvolutionCorrelationStats {
            total: 2,
            query_failures: 2,
            failed: 2,
            ..Default::default()
        }
    );
}

#[test]
fn backfill_retries_transient_failure_and_isolates_bad_factor() {
    let mut transient = Arena::new(1);
    transient.fault = Fault::FailOnce;
    let trace = transient.run();
    assert_eq!(trace.backfills.len(), 2);
    assert_eq!(trace.stats.evolution.backfilled, 1);
    assert_eq!(trace.stats.evolution.penalized, 1);

    let mut arena = Arena::new(2);
    arena.fault = Fault::FailFactor(arena.ids[1]);
    let failed = arena.execute();
    let error = failed.error.unwrap();
    assert!(
        error.contains("bad seed") && error.contains("affected=1"),
        "{error}"
    );
    assert_eq!(
        failed.stats.evolution,
        GpEvolutionCorrelationStats {
            total: 2,
            missing: 2,
            backfilled: 1,
            available: 1,
            failed: 1,
            ..Default::default()
        }
    );
    arena.fault = Fault::None;
    let retry = arena.run();
    assert_eq!(retry.backfills.concat(), [arena.ids[1]]);
    assert_eq!(retry.stats.evolution.cache_hits, 1);
}

#[test]
fn incompatible_worker_outputs_never_enter_fitness_or_cache() {
    for fault in [
        Fault::WrongKey,
        Fault::WrongEnd,
        Fault::WrongId,
        Fault::WrongDimensions,
        Fault::MissingCandidate,
        Fault::MissingComparison,
    ] {
        let mut arena = Arena::new(1);
        arena.fault = fault;
        let failed = arena.execute();
        assert!(failed.error.is_some(), "{fault:?}: {failed:?}");
        if matches!(
            fault,
            Fault::WrongKey | Fault::WrongEnd | Fault::WrongId | Fault::WrongDimensions
        ) {
            assert_eq!(failed.stats.evolution.failed, 1);
            assert!(
                arena
                    .fixture
                    .store
                    .list_fingerprints(&arena.key(), &arena.ids)
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[test]
fn two_generations_screen_both_shards_without_retransmitting_blobs() {
    let mut arena = Arena::new(2);
    arena.config.evolution.generations = 2;
    let trace = arena.run();
    assert_eq!(trace.transferred, arena.ids);
    assert_eq!(trace.stats.evolution.compared, 2);
    assert_eq!(trace.stats.evolution.penalized, 2);
    assert_eq!(
        trace
            .screens
            .iter()
            .filter(|(key, _)| key == &arena.key())
            .count(),
        4
    );
}

#[test]
fn mixed_expression_and_archived_model_use_the_same_training_context() {
    let mut arena = Arena::new(1);
    let svc = &arena.fixture.store;
    let sha = qsuite_storage::blobs::put_blob(&svc.blobs_dir(), MODEL).unwrap();
    let mut blobs = BlobAttachmentBuilder::new();
    let full = mock_wire_fp(FULL, &svc.blobs_dir(), &mut blobs)
        .unpack(blobs.as_bytes())
        .unwrap();
    let (model, _) = svc
        .create_gru_factor(CreateGruFactorInput {
            name: Some("historical_net"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena.id),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &sha,
            factor_set_id: None,
            gru_config: &Default::default(),
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &mock_report("archived-gru", END),
            fingerprint: Some(&full),
        })
        .unwrap();
    arena.ids.push(model.id);
    let trace = arena.run();
    assert_eq!(trace.models, [model.id]);
    assert_eq!(trace.backfills, [vec![arena.ids[0]]]);
    assert_eq!(trace.stats.evolution.backfilled, 2);
    assert_eq!(trace.stats.evolution.penalized, 1);
    assert!((trace.corr - 0.8).abs() < 1e-12);
    let repeat = arena.run();
    assert_eq!(repeat.stats.evolution.cache_hits, 2);
    assert!(repeat.models.is_empty() && repeat.backfills.is_empty());
}
