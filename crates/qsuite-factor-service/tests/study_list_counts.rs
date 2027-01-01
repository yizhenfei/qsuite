use qsuite_factor_service::{
    CreateStudyInput, FactorService, FactorServiceError, HoldoutCombinePolicy, ListStudiesQuery,
    PhaseKind, StudyPhaseBinding, StudySegmentInput, migrate_factor_schema,
};
use qsuite_storage::sqlite::{SqliteConfig, SqlitePool};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("qsuite-study-counts-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_service(dir: &TempDir) -> FactorService {
    let db_path = dir.0.join("qsuite.db");
    let pool = SqlitePool::open_with_init(&db_path, &SqliteConfig::default(), 2, |conn| {
        qsuite_storage::tasks::migrate_task_schema(conn)
            .map_err(|e| FactorServiceError::Storage(e.to_string()))?;
        migrate_factor_schema(conn)?;
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    FactorService::from_pool(pool)
}

#[test]
fn list_studies_reports_combo_backtest_and_active_task_counts() {
    let dir = TempDir::new();
    let svc = open_service(&dir);
    let segments = [
        StudySegmentInput {
            name: "研发".into(),
            start_date: "2020-01-01".into(),
            end_date: Some("2024-12-31".into()),
        },
        StudySegmentInput {
            name: "留出".into(),
            start_date: "2025-01-02".into(),
            end_date: None,
        },
    ];
    let phases = [
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorScreening,
            segment_seq: 1,
        },
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorCombine,
            segment_seq: 1,
        },
        StudyPhaseBinding {
            phase_kind: PhaseKind::StrategyBacktest,
            segment_seq: 1,
        },
        StudyPhaseBinding {
            phase_kind: PhaseKind::HoldoutAudit,
            segment_seq: 2,
        },
    ];
    let s1 = svc
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "counts_alpha",
            description: "alpha",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            segments: &segments,
            phases: &phases,
            set_default: false,
        })
        .unwrap();
    let s2 = svc
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 3.0,
            name: "counts_empty",
            description: "",
            universe: "000905.SH",
            benchmark: "000905.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "vwap",
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            segments: &segments,
            phases: &phases,
            set_default: false,
        })
        .unwrap();

    // Without optional backtest tables, counts still succeed cleanly.
    let before = svc.list_studies(&ListStudiesQuery::default()).unwrap();
    let b1 = before.items.iter().find(|i| i.study.id == s1.id).unwrap();
    assert_eq!(b1.accepted_combo_count, 0);
    assert_eq!(b1.backtest_run_count, 0);
    assert_eq!(b1.active_task_count, 0);

    // Seed accepted/non-accepted factors across expr/lgbm/linear/gru, active/inactive tasks,
    // and minimal backtest_runs/backtest_tasks tables (including a duplicate task_id link).
    svc.write_tx(|tx| {
        tx.execute_batch(
            "CREATE TABLE backtest_runs (id INTEGER PRIMARY KEY, study_id INTEGER NOT NULL);
             CREATE TABLE backtest_tasks (task_id INTEGER PRIMARY KEY, study_id INTEGER NOT NULL);",
        )?;
        for (id, kind, status, hash) in [
            (101, "expr", "accepted", "h1"),
            (102, "lgbm", "accepted", "h2"),
            (103, "linear", "accepted", "h3"),
            (104, "gru", "accepted", "h4"),
            (105, "lgbm", "evaluated", "h5"),
            (106, "gru", "rejected", "h6"),
        ] {
            let (expr_toml, canon) = if kind == "expr" {
                (Some("[steps]\noutput='close'"), Some(hash))
            } else {
                (None, None)
            };
            tx.execute(
                "INSERT INTO factors(id,market,source,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,created_at,updated_at)
                 VALUES(?1,'cn_a','manual',?2,?3,?4,?5,?5,'2026-12-01','2026-12-01')",
                rusqlite::params![id, kind, expr_toml, hash, canon],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                 VALUES(?1,?2,?3,'manual','2026-12-01','2026-12-01')",
                rusqlite::params![s1.id, id, status],
            )?;
        }
        tx.execute(
            "INSERT INTO backtest_runs(id,study_id) VALUES(1,?1),(2,?1),(3,?1)",
            [s1.id],
        )?;
        for (tid, study_col, status) in [
            (201, Some(s1.id), "running"),
            (202, Some(s1.id), "queued"),
            (203, Some(s1.id), "paused"),
            (204, Some(s1.id), "completed"),
            (205, Some(s1.id), "failed"),
            (206, Some(s1.id), "cancelled"),
            (207, None, "running"), // linked only via backtest_tasks
        ] {
            tx.execute(
                "INSERT INTO tasks(task_id,kind,title,study_id,priority,status,enqueued_at,created_at,updated_at)
                 VALUES(?1,'combine','t',?2,0,?3,'2026-12-01','2026-12-01','2026-12-01')",
                rusqlite::params![tid, study_col, status],
            )?;
        }
        // Task 201 is already counted via tasks.study_id; task 207 is counted via backtest_tasks.
        tx.execute(
            "INSERT INTO backtest_tasks(task_id,study_id) VALUES(201,?1),(207,?1)",
            [s1.id],
        )?;
        Ok(())
    })
    .unwrap();

    let page = svc.list_studies(&ListStudiesQuery::default()).unwrap();
    let i1 = page.items.iter().find(|i| i.study.id == s1.id).unwrap();
    let i2 = page.items.iter().find(|i| i.study.id == s2.id).unwrap();
    assert_eq!(i1.accepted_expr_count, 1);
    assert_eq!(i1.accepted_combo_count, 3);
    assert_eq!(i1.backtest_run_count, 3);
    assert_eq!(i1.active_task_count, 4); // 201, 202, 203, 207 (no double count on 201)
    assert_eq!(i2.accepted_combo_count, 0);
    assert_eq!(i2.backtest_run_count, 0);
    assert_eq!(i2.active_task_count, 0);
    assert!(i2.study.ignore_discovery_watermark);
}
