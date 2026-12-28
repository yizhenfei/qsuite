use super::result;
use crate::{
    BacktestArchive, BacktestStore, BacktestTaskRequest, BacktestTaskStatus, CreateStrategyInput,
    RecordBuildSuccessInput,
};
use qsuite_factor_service::{
    CreateStudyInput, HoldoutCombinePolicy, PhaseKind, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    blobs::put_blob,
    tasks::{TaskCheckpoint, TaskRecord, TaskStatus, TaskStore},
};

struct Fixture {
    manager: JobManager,
    store: BacktestStore,
    archive: BacktestArchive,
    input: qsuite_backtest_types::BacktestRunInput,
    study: i64,
    strategy: i64,
    build: i64,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        Self::for_market("cn_a")
    }

    fn for_market(market: &str) -> Self {
        let mut input = result();
        let (universe, benchmark) = if market == "crypto" {
            input.market = market.into();
            input.bar_interval = "1h".into();
            input.quote_currency = "USDT".into();
            input.benchmark = Some("BTCUSDT.BINANCE".into());
            input.trades[0].security_id = "BTCUSDT-PERP.BINANCE".into();
            ("BTCUSDT-PERP.BINANCE", "BTCUSDT.BINANCE")
        } else {
            ("000300.SH", "000300.SH")
        };
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
        let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
        let study = manager
            .factor_service()
            .create_study(CreateStudyInput {
                market,
                bar_interval: &input.bar_interval,
                fee_bps: 0.0,
                name: "archive",
                description: "",
                universe,
                benchmark,
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[StudySegmentInput {
                    name: "test".into(),
                    start_date: "2024-01-02".into(),
                    end_date: Some("2024-01-03".into()),
                }],
                phases: &[StudyPhaseBinding {
                    phase_kind: PhaseKind::StrategyBacktest,
                    segment_seq: 1,
                }],
                set_default: false,
                ignore_discovery_watermark: false,
                holdout_policy: HoldoutCombinePolicy::default(),
            })
            .unwrap()
            .id;
        let store = BacktestStore::from_pool(manager.db_pool().clone());
        let strategy = store
            .create_strategy(&CreateStrategyInput {
                market: market.into(),
                name: "strategy".into(),
                source_code: "pub struct S;".into(),
                ..Default::default()
            })
            .unwrap()
            .strategy;
        store.mark_strategy_building(strategy.id).unwrap();
        let build = store
            .record_strategy_build_success(
                strategy.id,
                &RecordBuildSuccessInput {
                    source_code: strategy.source_code,
                    source_sha256: "a".repeat(64),
                    ..Default::default()
                },
            )
            .unwrap();
        let blob = |data: &[u8]| {
            use std::io::Write;
            let mut gzip = flate2::write::GzEncoder::new(Vec::new(), Default::default());
            gzip.write_all(data).unwrap();
            put_blob(&layout.blobs_dir(), &gzip.finish().unwrap()).unwrap()
        };
        let archive = BacktestArchive {
            positions: if market == "crypto" {
                vec![blob(b"")]
            } else {
                vec![blob(b"date,quantity\n"), blob(b"2024-01-03,100\n")]
            },
            logs: vec![blob(b"done\n")],
        };
        Self {
            manager,
            store,
            study,
            strategy: strategy.id,
            build: build.id,
            archive,
            input,
            _dir: dir,
        }
    }

    fn claim(&self) -> TaskRecord {
        self.manager
            .db_pool()
            .write_tx(|tx| TaskStore::claim_next_task_in(tx, 32, "2026-01-01T00:00:00Z"))
            .unwrap()
            .unwrap()
    }

    fn start(&self, name: Option<&str>) -> TaskRecord {
        let request = BacktestTaskRequest {
            params: self.input.params.clone(),
            ..Default::default()
        };
        let task = self
            .store
            .create_backtest_task(self.study, 1, name, self.strategy, self.build, &request)
            .unwrap();
        let claimed = self.claim();
        assert_eq!(claimed.task_id, task.id);
        claimed
    }

    fn save(
        &self,
        task: &TaskRecord,
    ) -> Result<crate::BacktestTaskRecord, crate::BacktestStoreError> {
        let pool = self
            .manager
            .db_pool()
            .for_task(task.task_id, task.run_epoch);
        BacktestStore::from_pool(pool).complete_with_archive(
            task.task_id,
            "sha",
            self.input.clone(),
            Some(&self.archive),
        )
    }
    fn cancel(&self, t: &TaskRecord) {
        self.manager
            .db_pool()
            .write_tx(|tx| {
                TaskStore::cancel_task_in(
                    tx,
                    t.task_id,
                    Some(t.state_version),
                    None,
                    None,
                    "2026-01-01T00:00:01Z",
                )
            })
            .unwrap();
    }

    // Reproduce the previous publication boundary using the domain writer.
    // The old scheduler had not yet performed its separate terminal transition.
    fn previous_commit(&self, task: &TaskRecord, archive: Option<&BacktestArchive>) -> i64 {
        let saved = self.store.get_backtest_task(task.task_id).unwrap();
        self.manager
            .db_pool()
            .for_task(task.task_id, task.run_epoch)
            .write_tx(|tx| {
                BacktestStore::persist_result_in(tx, &saved, "sha", self.input.clone(), archive)
            })
            .unwrap();
        self.store
            .get_backtest_task(task.task_id)
            .unwrap()
            .run_id
            .unwrap()
    }

    fn stats(&self, id: i64) -> qsuite_storage::tasks::TaskStats {
        self.manager
            .db_pool()
            .read()
            .query_row(
                "SELECT * FROM task_stats WHERE task_id=?",
                [id],
                qsuite_storage::tasks::TaskStats::from_row,
            )
            .unwrap()
    }
}

#[test]
fn archive_commit_is_terminal_before_finish_and_stays_terminal_on_recovery() {
    let f = Fixture::new();
    for name in [None, Some("named")] {
        let claim = f.start(name);
        let saved = f.save(&claim).unwrap();
        let id = claim.task_id;
        let run = saved.run_id.unwrap();
        assert_eq!(saved.status, BacktestTaskStatus::Completed);
        let done = f.manager.task(id).unwrap();
        assert_eq!(done.status, TaskStatus::Completed);
        assert_eq!(done.state_version, claim.state_version + 1);
        assert!(done.finished_at.is_some());
        assert!(f.save(&claim).is_err());
        for _ in 0..2 {
            f.manager.recover_running_jobs().unwrap();
            assert_eq!(f.manager.task(id).unwrap(), done);
            assert_eq!(f.store.get_backtest_task(id).unwrap().run_id, Some(run));
            assert_eq!(
                f.store
                    .archive_chunk_in_study(f.study, 1, run, "positions", 1)
                    .unwrap(),
                Some((f.archive.positions[1].clone(), 2))
            );
        }
    }
    assert_eq!(f.store.list_runs(None).unwrap().len(), 2);
}

#[test]
fn uncommitted_restart_fences_old_epoch_and_cancel_wins_before_publication() {
    let f = Fixture::new();
    let old = f.start(None);
    f.manager.recover_running_jobs().unwrap();
    let new = f.claim();
    assert_eq!(new.task_id, old.task_id);
    assert!(new.run_epoch > old.run_epoch);
    assert!(f.save(&old).is_err());
    f.cancel(&new);
    assert!(f.save(&new).is_err());
    f.manager.recover_running_jobs().unwrap();
    assert_eq!(
        f.manager.task(old.task_id).unwrap().status,
        TaskStatus::Cancelled
    );
    assert_eq!(f.store.get_backtest_task(old.task_id).unwrap().run_id, None);
    assert!(f.store.list_runs(None).unwrap().is_empty());
}

#[test]
fn old_publication_finishes_once_without_a_claim_or_new_accounting() {
    let f = Fixture::new();
    for name in [None, Some("prior")] {
        let t = f.start(name);
        let id = t.task_id;
        let task = f.store.get_backtest_task(id).unwrap();
        let cursor = serde_json::json!({
            "build": task.strategy_build_id, "source_sha256": task.build_source_sha256,
            "segment": task.segment_seq, "request": task.request,
        });
        let cp = TaskCheckpoint {
            task_id: id,
            commit_seq: 1,
            schema_version: 1,
            snapshot_ref: None,
            artifact_refs: None,
            cursor_json: cursor.to_string(),
            updated_at: "2026-01-01T00:00:00Z".into(),
        };
        assert!(
            f.manager
                .db_pool()
                .write_tx(|tx| TaskStore::upsert_checkpoint_in(tx, t.run_epoch, &cp))
                .unwrap()
        );
        let run = f.previous_commit(&t, Some(&f.archive));
        let before = f.store.get_run(&run.to_string()).unwrap();
        let mut stats = f.stats(id);
        assert!(f.save(&t).is_err());
        f.manager.recover_running_jobs().unwrap();
        let done = f.manager.task(id).unwrap();
        assert_eq!(
            (done.status, done.run_epoch),
            (TaskStatus::Completed, t.run_epoch)
        );
        assert_eq!(done.state_version, t.state_version + 1);
        let after = f.stats(id);
        stats.is_finalized = true;
        stats.updated_at.clone_from(&after.updated_at);
        assert_eq!(stats, after);
        f.manager.recover_running_jobs().unwrap();
        assert_eq!(f.manager.task(id).unwrap(), done);
        assert_eq!(f.stats(id), after);
        assert_eq!(f.store.get_backtest_task(id).unwrap().run_id, Some(run));
        assert_eq!(f.store.get_run(&run.to_string()).unwrap(), before);
        let claimed = f
            .manager
            .db_pool()
            .write_tx(|tx| TaskStore::claim_next_task_in(tx, 32, "2026-01-01T00:00:03Z"))
            .unwrap();
        assert!(claimed.is_none());
    }
    assert_eq!(f.store.list_runs(None).unwrap().len(), 2);
}

#[test]
fn linked_result_without_an_archive_is_not_proof_of_completion() {
    let f = Fixture::new();
    let t = f.start(None);
    let run = f.previous_commit(&t, None);
    f.manager.recover_running_jobs().unwrap();
    let failed = f.manager.task(t.task_id).unwrap();
    assert_eq!(failed.status, TaskStatus::Failed);
    assert!(failed.error_message.unwrap().contains("归档"));
    assert_eq!(
        f.store.get_backtest_task(t.task_id).unwrap().run_id,
        Some(run)
    );
    assert_eq!(f.store.list_runs(None).unwrap().len(), 1);
    assert_eq!(f.stats(t.task_id).total_wall_ms, 0);
}

#[test]
fn accepted_cancellation_of_an_old_publication_keeps_its_receipt() {
    let f = Fixture::new();
    let t = f.start(None);
    let run = f.previous_commit(&t, Some(&f.archive));
    f.cancel(&t);
    f.manager.recover_running_jobs().unwrap();
    let cancelled = f.manager.task(t.task_id).unwrap();
    assert_eq!(cancelled.status, TaskStatus::Cancelled);
    assert_eq!(
        f.store.get_backtest_task(t.task_id).unwrap().run_id,
        Some(run)
    );
    f.manager.recover_running_jobs().unwrap();
    assert_eq!(f.manager.task(t.task_id).unwrap(), cancelled);
}

#[test]
fn crypto_empty_positions_chunk_is_a_valid_archive() {
    let f = Fixture::for_market("crypto");
    let t = f.start(None);
    let run = f.previous_commit(&t, Some(&f.archive));
    f.manager.recover_running_jobs().unwrap();
    let done = f.manager.task(t.task_id).unwrap();
    assert_eq!(
        (done.status, done.run_epoch),
        (TaskStatus::Completed, t.run_epoch)
    );
    assert_eq!(
        f.store
            .archive_chunk_in_study(f.study, 1, run, "positions", 0)
            .unwrap(),
        Some((f.archive.positions[0].clone(), 1))
    );
}
