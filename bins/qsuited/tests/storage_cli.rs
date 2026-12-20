use std::{
    collections::BTreeMap,
    fs::{self, File, FileTimes},
    path::{Path, PathBuf},
    process::{Command, Output},
    time::{Duration, SystemTime},
};

use chrono::{TimeDelta, Utc};
use qsuite_backtest_store::BACKTEST_MIGRATIONS;
use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
use qsuite_factor_store::{CURRENT_DB_VERSION, FACTOR_MIGRATIONS};
use qsuite_jobs::JOBS_MIGRATIONS;
use qsuite_storage::{PathSource, StorageLayout, fs::InstanceLock, sqlite};
use qsuite_store::DataStore;
use rusqlite::{Connection, params};
use serde_json::{Value, json};

const NOW: &str = "2024-01-02T00:00:00Z";
const GENERATED_CONFIG: &str = "[llm]\nmodel = 'legacy'\n";
const EXTERNAL_CONFIG: &str = "[llm]\nmodel = 'external'\n";
const JOB_LOG: &str = "legacy log\nsecond line\n";

struct Legacy {
    root: tempfile::TempDir,
    market: PathBuf,
    research: PathBuf,
    state: PathBuf,
    external_config: PathBuf,
    target: PathBuf,
}

impl Legacy {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let market = root.path().join("old market");
        let research = root.path().join("research #old?.db");
        let state = root.path().join("copied scheduler");
        let external_config = root.path().join("external.toml");
        let target = root.path().join("new home");
        fs::create_dir_all(&market).unwrap();
        fs::create_dir_all(state.join("configs")).unwrap();
        fs::create_dir_all(state.join("logs")).unwrap();
        fs::write(state.join("configs/job_7.toml"), GENERATED_CONFIG).unwrap();
        fs::write(state.join("logs/job_7.log"), JOB_LOG).unwrap();
        fs::write(&external_config, EXTERNAL_CONFIG).unwrap();
        seed_market(&market);
        seed_research(&research);
        seed_scheduler(&state, &external_config);
        Self {
            root,
            market,
            research,
            state,
            external_config,
            target,
        }
    }

    fn migrate(&self, home: &Path, dry_run: bool) -> Output {
        self.migration_command(home, dry_run).output().unwrap()
    }

    fn migration_command(&self, home: &Path, dry_run: bool) -> Command {
        let mut command = cli(self.root.path());
        command
            .args(["storage", "migrate", "--from-market"])
            .arg(&self.market)
            .arg("--from-research-db")
            .arg(&self.research)
            .arg("--from-scheduler-state")
            .arg(&self.state)
            .arg("--to-home")
            .arg(home);
        if dry_run {
            command.arg("--dry-run");
        }
        command
    }

    fn source_files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut files = BTreeMap::new();
        collect_files(&self.market, &mut files);
        collect_files(&self.state, &mut files);
        for path in fs::read_dir(self.root.path()).unwrap() {
            let path = path.unwrap().path();
            if path.is_file() {
                files.insert(path.clone(), fs::read(path).unwrap());
            }
        }
        files
    }

    fn open_target(&self) -> Connection {
        Connection::open_with_flags(
            self.target.join("db/qsuite.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    }
}

fn cli(cwd: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_qsuited"));
    command
        .current_dir(cwd)
        .env("HOME", cwd)
        .env_remove("QSUITE_CONFIG");
    command
}

fn storage_config(dir: &Path, home: &Path) -> PathBuf {
    let path = dir.join("qsuited.toml");
    fs::write(&path, format!("[paths]\nhome_dir = {}\n", json!(home))).unwrap();
    path
}

fn collect_files(dir: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            collect_files(&path, files);
        } else {
            files.insert(path.clone(), fs::read(path).unwrap());
        }
    }
}

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn fails(output: Output, message: &str) {
    assert!(!output.status.success(), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(message), "{stderr}");
}

fn seed_market(root: &Path) {
    let store = DataStore::new(root);
    for dates in [
        vec![CALENDAR_START_DATE, "1990-12-20".parse().unwrap()],
        vec![
            CALENDAR_START_DATE,
            "1990-12-20".parse().unwrap(),
            "1990-12-21".parse().unwrap(),
        ],
    ] {
        store
            .publish_trading_calendar(&TradingCalendar::new(dates).unwrap())
            .unwrap();
    }
    fs::create_dir_all(root.join("patches/reviewed")).unwrap();
    fs::write(root.join("patches/reviewed/a.toml"), "approved = true\n").unwrap();
    fs::create_dir(root.join("patches/empty")).unwrap();
    fs::write(root.join("data/unreferenced.parquet"), "orphan").unwrap();
}

fn seed_research(path: &Path) {
    let models = path.parent().unwrap().join("artifacts/models/legacy");
    fs::create_dir_all(&models).unwrap();
    fs::write(models.join("fold_0.txt"), "tree").unwrap();
    let db = Connection::open(path).unwrap();
    for migration in FACTOR_MIGRATIONS[..5]
        .iter()
        .filter(|migration| migration.version != 4)
        .chain(&BACKTEST_MIGRATIONS[..1])
    {
        db.execute_batch(migration.sql).unwrap();
    }
    db.execute_batch(
        "PRAGMA user_version = 4;
         ALTER TABLE factor_evals DROP COLUMN benchmark;
         INSERT INTO factors (id,name,expr_toml,expr_hash,status,source,created_at,updated_at)
           VALUES (10,'parent','parent = true','abc','accepted','manual','created','updated'),
                  (11,'child','child = true','def','accepted','llm','created','updated');
         INSERT INTO factor_parents VALUES (11,10);
         INSERT INTO factor_evals (
           id,factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,
           universe,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,
           param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,
           ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,
           limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,
           suspended_blocked_count,detail_json,evaluated_at
         ) VALUES (
           20,11,'eval','2024-01-02','2024-01-01','2024-01-02',2,'all',30,'none','open',
           0.1,1,10.0,1,'{}',2,3.0,4.0,5.0,6.0,0.1,1,0.5,2.0,3.0,0,0.0,0,0,'{}','evaluated'
         );
         INSERT INTO factor_fingerprints
           VALUES (30,11,'fp','2024-01-02','2024-01-01','2024-01-02','all','none',2,3,0.5,X'0102FF','created');
         INSERT INTO mining_runs (id,model,endpoint,config_hash,config_toml,status,started_at,updated_at)
           VALUES (40,'legacy','https://example.test','hash','config','completed','started','updated');
         INSERT INTO mining_attempts (id,run_id,round_no,candidate_index,factor_id,raw_expr_toml,outcome,diagnostic_json,created_at)
           VALUES (50,40,1,0,11,'raw','accepted','{}','created');
         INSERT INTO backtest_runs VALUES
           (21,'test','strategy','v1','description','sha','2024-01-01','2024-01-02','2024-01-02',
            NULL,'100000000.000001','100000001.000001','{}','{}','{}','created');
         INSERT INTO backtest_equity VALUES
           (21,'2024-01-02','0.01','100000000.990001','100000001.000001',NULL,NULL,NULL,0.0,1,'0.001');
         INSERT INTO backtest_trades VALUES
           (22,21,23,'2024-01-02','000001.SZ','Buy',1,'0.1000000001','0.1000000001','0','0','0','0');
         INSERT INTO factors (id,name,expr_toml,expr_hash,kind,status,source,created_at,updated_at)
           VALUES (12,'legacy_combo','','combo_hash','lgbm','evaluated','manual','created','updated');
         INSERT INTO factor_lgbm_specs VALUES (
           12,'000300.SH','000300.SH',60,'2025-01-02','2025-01-02','{}','[]',
           '[{\"fold_index\":0,\"pred_start\":\"2025-01-02\",\"pred_end\":\"2025-01-02\",\"best_iteration\":3,\"model_path\":\"legacy/fold_0.txt\",\"sha256\":\"dc9c5edb8b2d479e697b4b0b8ab874f32b325138598ce9e7b759eb8292110622\"}]','[]','[]',20
         );
         UPDATE sqlite_sequence SET seq=99 WHERE name='factors';",
    )
    .unwrap();
}

fn seed_scheduler(state: &Path, external_config: &Path) {
    let db = Connection::open(state.join("qsuited.db")).unwrap();
    db.execute_batch(JOBS_MIGRATIONS[0].sql).unwrap();
    let finished = (Utc::now() - TimeDelta::days(4)).to_rfc3339();
    db.execute(
        "INSERT INTO jobs (
           id,status,title,config_toml_path,pricing_model,currency,max_cost_per_factor,window_secs,
           active_ms,log_path,created_at,finished_at,updated_at
         ) VALUES
           (7,'completed','legacy','./old-state/configs/job_7.toml','legacy','CNY','0.00001',600,
            2999,'./old-state/logs/job_7.log',?1,?2,?1),
           (8,'queued','external',?3,'legacy','CNY','0.001',600,0,'./old-state/logs/job_8.log',?1,NULL,?1)",
        params![NOW, finished, external_config.to_str().unwrap()],
    )
    .unwrap();
    db.execute_batch(
        r#"PRAGMA user_version = 1;
         INSERT INTO mining_round_metrics VALUES
           (15,7,1,40,0,'2024-01-02T00:00:00Z',1,1,0,0,0,0,1,2,3,'tier','0.00010009','CNY',2999,'{}');
         INSERT INTO pricing_sources VALUES (6,'official','https://example.test',1,3600,NULL,NULL,NULL,'created','updated');
         INSERT INTO model_pricing VALUES ('legacy',6,'CNY',480,'[]','updated');
         INSERT INTO maintenance_events VALUES
           (17,'pricing_changed','resolved','price','summary',6,'{}','ack','created','resolved');
         INSERT INTO settings VALUES
           ('pricing_parser_llm','{"endpoint":"https://example.test/v1","model":"parser","api_key":"secret-parser-test"}','updated'),
           ('other','{"nested":[{"API_KEY":"secret-nested-test","retained":true}]}','updated'),
           ('api_key','"secret-raw-test"','updated');"#,
    )
    .unwrap();
}

#[test]
fn migrates_populated_legacy_layout_and_wal_without_touching_sources() {
    let legacy = Legacy::new();
    let writer = Connection::open(&legacy.research).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             UPDATE factors SET description = 'from committed WAL' WHERE id = 11;",
        )
        .unwrap();
    let before = legacy.source_files();
    assert!(
        before
            .keys()
            .any(|path| path.ends_with("research #old?.db-wal"))
    );

    let dry = success(legacy.migrate(&legacy.target, true));
    assert!(dry.contains("Dry run passed"));
    assert!(dry.contains("factor_fingerprints: 1 rows"));
    assert!(dry.contains("factor_lgbm_specs: 1 rows"));
    assert!(dry.contains("settings: 2 rows"));
    assert!(!legacy.target.exists());
    assert_eq!(legacy.source_files(), before);

    let output = success(legacy.migrate(&legacy.target, false));
    assert!(output.contains("Database integrity and foreign keys: ok"));
    assert!(!legacy.target.join("db/.tmp.qsuite.db").exists());
    assert!(!legacy.target.join(".storage-migration").exists());
    assert!(!output.contains("secret-"));
    let template = output.split_once("[paths]").unwrap().1;
    let config = legacy.target.join("usable.toml");
    fs::write(&config, format!("[paths]{template}")).unwrap();
    assert_eq!(legacy.source_files(), before);
    assert_eq!(
        fs::read_to_string(&legacy.external_config).unwrap(),
        EXTERNAL_CONFIG
    );

    let db = legacy.open_target();
    assert_eq!(sqlite::quick_check(&db).unwrap(), ["ok"]);
    assert!(
        !db.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
    assert_eq!(
        value::<i64>(
            &db,
            "SELECT count(*) FROM jobs j JOIN llm_models m ON m.id=j.model_id
             JOIN pricing_sources s ON s.id=m.pricing_source_id
             WHERE m.api_model=j.pricing_model AND m.provider_id=s.provider_id AND s.provider_id='deepseek'"
        ),
        2
    );
    for (table, expected) in [
        ("factors", 3),
        ("factor_parents", 1),
        ("factor_evals", 1),
        ("factor_fingerprints", 1),
        ("factor_lgbm_specs", 1),
        ("mining_runs", 1),
        ("mining_attempts", 1),
        ("mining_messages", 0),
        ("backtest_runs", 1),
        ("backtest_equity", 1),
        ("backtest_trades", 1),
        ("jobs", 2),
        ("mining_round_metrics", 1),
        ("pricing_sources", 1),
        ("llm_models", 1),
        ("llm_providers", 1),
        ("maintenance_events", 1),
        ("settings", 2),
    ] {
        let count: i64 = value(&db, &format!("SELECT count(*) FROM {table}"));
        assert_eq!(count, expected, "{table}");
    }
    assert_eq!(
        value::<i32>(
            &db,
            "SELECT max(version) FROM schema_migrations WHERE namespace = 'factor'"
        ),
        CURRENT_DB_VERSION
    );
    assert_eq!(
        value::<String>(
            &db,
            "SELECT name FROM schema_migrations WHERE namespace='factor' AND version=9"
        ),
        "research_studies"
    );
    assert_eq!(
        value::<i64>(&db, "SELECT count(*) FROM study_factors WHERE study_id=1"),
        3
    );
    assert_eq!(
        value::<i64>(
            &db,
            "SELECT count(*) FROM factors WHERE kind='expr' AND canonical_hash=expr_hash"
        ),
        2
    );
    assert_eq!(
        value::<i64>(
            &db,
            "SELECT canonical_hash IS NULL FROM factors WHERE id=12"
        ),
        1
    );
    assert_eq!(
        value::<String>(&db, "SELECT kind FROM factors WHERE id=10"),
        "expr"
    );
    assert_eq!(
        value::<String>(&db, "SELECT kind FROM factors WHERE id=12"),
        "lgbm"
    );
    assert_eq!(
        value::<i64>(
            &db,
            "SELECT oos_predicted_cells FROM factor_lgbm_specs WHERE factor_id=12"
        ),
        20
    );
    assert_eq!(
        value::<String>(&db, "SELECT description FROM factors WHERE id=11"),
        "from committed WAL"
    );
    assert_eq!(
        value::<i64>(&db, "SELECT seq FROM sqlite_sequence WHERE name='factors'"),
        99
    );
    assert_eq!(
        value::<String>(&db, "SELECT benchmark FROM factor_evals"),
        "000300.SH"
    );
    let layout = StorageLayout::new(legacy.target.clone(), PathSource::Cli);
    let sha = value::<String>(&db, "SELECT blob_sha256 FROM factor_fingerprints");
    assert_eq!(
        qsuite_storage::blobs::read_blob(&layout.blobs_dir(), &sha).unwrap(),
        [1, 2, 255]
    );
    assert_eq!(
        value::<String>(&db, "SELECT price FROM backtest_trades"),
        "0.1000000001"
    );
    assert_eq!(
        value::<i64>(&db, "SELECT active_secs FROM jobs WHERE task_id=7"),
        2
    );
    assert_eq!(
        value::<String>(&db, "SELECT updated_at FROM maintenance_events"),
        "resolved"
    );
    assert_eq!(
        value::<String>(&db, "SELECT round_cost FROM mining_round_metrics"),
        "0.00010009"
    );
    for (key, expected) in [
        (
            "pricing_parser_llm",
            json!({"endpoint": "https://example.test/v1", "model": "parser"}),
        ),
        ("other", json!({"nested": [{"retained": true}]})),
    ] {
        let raw: String = db
            .query_row(
                "SELECT value_json FROM settings WHERE key=?1",
                [key],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(serde_json::from_str::<Value>(&raw).unwrap(), expected);
    }
    let disk = fs::read(legacy.target.join("db/qsuite.db")).unwrap();
    assert!(
        !disk
            .windows(b"secret-".len())
            .any(|chunk| chunk == b"secret-")
    );
    for (id, config) in [(7, GENERATED_CONFIG), (8, EXTERNAL_CONFIG)] {
        let raw: String = db
            .query_row("SELECT config_toml FROM jobs WHERE task_id=?1", [id], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(raw, config);
        assert!(!legacy.target.join("jobs").exists());
    }
    assert_eq!(
        fs::read_to_string(legacy.target.join("logs/tasks/7/run.log")).unwrap(),
        JOB_LOG
    );
    assert!(!legacy.target.join("logs/tasks/8/run.log").exists());
    let market = legacy.target.join("market");
    assert_eq!(
        DataStore::new(&market)
            .verify_trading_calendar()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        market.join("manifest.history").read_dir().unwrap().count(),
        1
    );
    assert!(market.join("patches/empty").is_dir());
    assert_eq!(
        fs::read_to_string(market.join("patches/reviewed/a.toml")).unwrap(),
        "approved = true\n"
    );
    assert!(!market.join("data/unreferenced.parquet").exists());
    fails(legacy.migrate(&legacy.target, false), "already initialized");
    success(
        cli(legacy.root.path())
            .arg("--config")
            .arg(config)
            .args(["storage", "check"])
            .output()
            .unwrap(),
    );
}

#[test]
fn migrates_market_and_research_without_scheduler_state() {
    let root = tempfile::tempdir().unwrap();
    let market = root.path().join("old market");
    let research = root.path().join("research.db");
    let target = root.path().join("new home");
    fs::create_dir(&market).unwrap();
    seed_market(&market);
    seed_research(&research);
    {
        let db = Connection::open(&research).unwrap();
        let mining_messages = FACTOR_MIGRATIONS
            .iter()
            .find(|migration| migration.version == 4)
            .unwrap();
        db.execute_batch(mining_messages.sql).unwrap();
        db.execute_batch(
            "PRAGMA user_version = 4;
             INSERT INTO mining_messages (id,run_id,round_no,seq,role,content,reasoning_content,created_at)
             VALUES (51,40,1,3,'assistant','raw completion','raw reasoning','created');",
        )
        .unwrap();
    }

    let migrate = || {
        let mut command = cli(root.path());
        command
            .args(["storage", "migrate", "--from-market"])
            .arg(&market)
            .arg("--from-research-db")
            .arg(&research)
            .arg("--to-home")
            .arg(&target);
        command
    };
    let dry = success(migrate().arg("--dry-run").output().unwrap());
    assert!(dry.contains("Dry run passed"));
    assert!(dry.contains("Legacy database integrity and foreign keys: ok"));
    assert!(!target.exists());

    let output = success(migrate().output().unwrap());
    assert!(output.contains("Database integrity and foreign keys: ok"));
    let db = Connection::open_with_flags(
        target.join("db/qsuite.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    for (table, expected) in [
        ("factors", 3),
        ("factor_parents", 1),
        ("factor_evals", 1),
        ("factor_fingerprints", 1),
        ("mining_runs", 1),
        ("mining_attempts", 1),
        ("mining_messages", 1),
        ("backtest_runs", 1),
        ("backtest_equity", 1),
        ("backtest_trades", 1),
    ] {
        assert!(dry.contains(&format!("{table}: {expected} rows")), "{dry}");
        let count: i64 = value(&db, &format!("SELECT count(*) FROM {table}"));
        assert_eq!(count, expected, "{table}");
    }
    assert_eq!(
        value::<String>(
            &db,
            "SELECT reasoning_content FROM mining_messages WHERE id = 51 AND run_id = 40"
        ),
        "raw reasoning"
    );
    assert_eq!(
        value::<usize>(
            &db,
            "SELECT count(*) FROM schema_migrations WHERE namespace = 'jobs'"
        ),
        JOBS_MIGRATIONS.len()
    );
    for table in [
        "jobs",
        "mining_round_metrics",
        "pricing_sources",
        "llm_models",
        "maintenance_events",
        "settings",
    ] {
        assert!(!dry.contains(&format!("{table}:")), "{dry}");
        let count: i64 = value(&db, &format!("SELECT count(*) FROM {table}"));
        assert_eq!(count, 0, "{table}");
    }
    assert!(!target.join("jobs").exists());
    let market = target.join("market");
    assert_eq!(
        DataStore::new(&market)
            .verify_trading_calendar()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        fs::read_to_string(market.join("patches/reviewed/a.toml")).unwrap(),
        "approved = true\n"
    );
}

fn value<T: rusqlite::types::FromSql>(db: &Connection, sql: &str) -> T {
    db.query_row(sql, [], |row| row.get(0)).unwrap()
}

#[test]
fn resolves_absolute_managed_paths_from_the_moved_scheduler_state() {
    let legacy = Legacy::new();
    let original = legacy.root.path().join("original-state");
    let config = original.join("configs/job_7.toml");
    let log = original.join("logs/job_7.log");
    fs::create_dir_all(config.parent().unwrap()).unwrap();
    fs::create_dir_all(log.parent().unwrap()).unwrap();
    fs::write(&config, "outdated config").unwrap();
    fs::write(&log, "outdated log").unwrap();
    Connection::open(legacy.state.join("qsuited.db"))
        .unwrap()
        .execute(
            "UPDATE jobs SET config_toml_path=?1, log_path=?2 WHERE id=7",
            params![config.to_str().unwrap(), log.to_str().unwrap()],
        )
        .unwrap();
    success(legacy.migrate(&legacy.target, false));
    assert_eq!(
        value::<String>(
            &Connection::open(legacy.target.join("db/qsuite.db")).unwrap(),
            "SELECT config_toml FROM jobs WHERE task_id=7"
        ),
        GENERATED_CONFIG
    );
    assert_eq!(
        fs::read_to_string(legacy.target.join("logs/tasks/7/run.log")).unwrap(),
        JOB_LOG
    );
}

#[test]
fn accepts_overlapping_source_locations_with_distinct_databases() {
    let mut legacy = Legacy::new();
    let nested_state = legacy.market.join("scheduler");
    fs::rename(&legacy.state, &nested_state).unwrap();
    legacy.state = nested_state;

    let nested_research = legacy.state.join("research.db");
    fs::rename(
        legacy.research.parent().unwrap().join("artifacts"),
        nested_research.parent().unwrap().join("artifacts"),
    )
    .unwrap();
    fs::rename(&legacy.research, &nested_research).unwrap();
    legacy.research = nested_research;

    success(legacy.migrate(&legacy.target, true));
    #[cfg(unix)]
    {
        let alias = legacy.state.join("same-database.db");
        fs::hard_link(legacy.state.join("qsuited.db"), &alias).unwrap();
        let distinct = std::mem::replace(&mut legacy.research, alias);
        fails(legacy.migrate(&legacy.target, false), "paths overlap");
        legacy.research = distinct;
    }
    success(legacy.migrate(&legacy.target, false));
    assert!(legacy.target.join("db/qsuite.db").is_file());
}

#[cfg(unix)]
#[test]
fn checks_disk_space_before_creating_the_migration_database() {
    use std::os::unix::fs::PermissionsExt as _;

    let legacy = Legacy::new();
    let df = legacy.root.path().join("df");
    fs::write(
        &df,
        r#"#!/bin/sh
test -f "$MIGRATION_TEST_HOME/qsuited.lock" || exit 1
test ! -e "$MIGRATION_TEST_HOME/db/.tmp.qsuite.db" || exit 1
test ! -e "$MIGRATION_TEST_HOME/.storage-migration" || exit 1
printf '%s\n' 'Filesystem 1024-blocks Used Available Capacity Mounted on' '/dev/disk 100 100 0 100% /'
"#,
    )
    .unwrap();
    fs::set_permissions(&df, fs::Permissions::from_mode(0o700)).unwrap();
    let output = legacy
        .migration_command(&legacy.target, false)
        .env("PATH", legacy.root.path())
        .env("MIGRATION_TEST_HOME", &legacy.target)
        .output()
        .unwrap();
    fails(output, "insufficient disk space");
    assert!(!legacy.target.join("db").exists());
    assert!(!legacy.target.join(".storage-migration").exists());
    success(legacy.migrate(&legacy.target, false));
}

#[cfg(unix)]
#[test]
fn migration_preserves_a_database_that_appears_after_preflight() {
    use std::os::unix::fs::PermissionsExt as _;

    let legacy = Legacy::new();
    let db_dir = legacy.target.join("db");
    fs::create_dir_all(&db_dir).unwrap();
    let df = legacy.root.path().join("df");
    fs::write(
        &df,
        r#"#!/bin/sh
printf '%s' 'existing database' > "$2/qsuite.db" || exit 1
printf '%s\n' 'Filesystem 1024-blocks Used Available Capacity Mounted on' '/dev/disk 1000000000 0 1000000000 0% /'
"#,
    )
    .unwrap();
    fs::set_permissions(&df, fs::Permissions::from_mode(0o700)).unwrap();
    let output = legacy
        .migration_command(&legacy.target, false)
        .env("PATH", legacy.root.path())
        .output()
        .unwrap();
    fails(output, "already initialized");
    assert_eq!(
        fs::read_to_string(db_dir.join("qsuite.db")).unwrap(),
        "existing database"
    );
    assert!(!db_dir.join(".tmp.qsuite.db").exists());
}

#[test]
fn refuses_overlaps_locks_and_invalid_inputs_then_allows_retry() {
    let legacy = Legacy::new();
    fails(
        legacy.migrate(&legacy.market.join("nested"), false),
        "paths overlap",
    );
    assert!(!legacy.market.join("nested").exists());

    let layout = StorageLayout::new(legacy.target.clone(), PathSource::Cli);
    let lock = InstanceLock::acquire(
        &layout,
        Utc::now(),
        "test",
        "127.0.0.1:7878".parse().unwrap(),
    )
    .unwrap();
    for dry_run in [true, false] {
        fails(legacy.migrate(&legacy.target, dry_run), "locked");
    }
    drop(lock);

    let db = Connection::open(legacy.state.join("qsuited.db")).unwrap();
    db.pragma_update(None, "foreign_keys", false).unwrap();
    db.execute("UPDATE mining_round_metrics SET job_id=999", [])
        .unwrap();
    fails(legacy.migrate(&legacy.target, true), "foreign_key_check");
    fails(legacy.migrate(&legacy.target, false), "foreign_key_check");
    assert!(!layout.db_path().exists());
    assert!(!layout.db_dir().join(".tmp.qsuite.db").exists());
    assert!(!layout.tasks_logs_dir().exists());
    db.execute("UPDATE mining_round_metrics SET job_id=7", [])
        .unwrap();

    let retained = legacy.target.join("user-data");
    fs::write(&retained, "original contents").unwrap();
    fails(legacy.migrate(&legacy.target, false), "existing data");
    assert_eq!(fs::read_to_string(&retained).unwrap(), "original contents");
    fs::remove_file(retained).unwrap();
    success(legacy.migrate(&legacy.target, false));
    assert!(layout.db_path().is_file());
}

#[cfg(unix)]
#[test]
fn retries_after_interruption_between_file_and_database_publication() {
    let legacy = Legacy::new();
    let stage = legacy.target.join(".storage-migration");
    let relative = "logs/tasks/7/run.log";
    let tmp = "db/.tmp.qsuite.db";
    fs::create_dir_all(stage.join("logs/tasks/7")).unwrap();
    fs::create_dir_all(legacy.target.join("logs/tasks/7")).unwrap();
    fs::write(stage.join("in-progress"), "qsuited storage migration v1\n").unwrap();
    fs::write(stage.join(relative), "partial former migration").unwrap();
    fs::hard_link(stage.join(relative), legacy.target.join(relative)).unwrap();
    fs::create_dir_all(stage.join("db")).unwrap();
    fs::create_dir_all(legacy.target.join("db")).unwrap();
    fs::write(stage.join(tmp), "partial former database").unwrap();
    fs::write(legacy.target.join(tmp), "unrelated file").unwrap();
    fails(legacy.migrate(&legacy.target, false), "existing data");
    assert_eq!(
        fs::read_to_string(legacy.target.join(tmp)).unwrap(),
        "unrelated file"
    );
    fs::remove_file(legacy.target.join(tmp)).unwrap();
    fs::hard_link(stage.join(tmp), legacy.target.join(tmp)).unwrap();

    let result = success(legacy.migrate(&legacy.target, true));
    assert!(result.contains("interrupted migration"));
    assert_eq!(
        fs::read_to_string(legacy.target.join(relative)).unwrap(),
        "partial former migration"
    );
    assert!(!legacy.target.join("db/qsuite.db").exists());
    assert_eq!(
        fs::read_to_string(legacy.target.join(tmp)).unwrap(),
        "partial former database"
    );

    success(legacy.migrate(&legacy.target, false));
    assert_eq!(
        fs::read_to_string(legacy.target.join(relative)).unwrap(),
        JOB_LOG
    );
    assert!(legacy.target.join("db/qsuite.db").is_file());
    assert!(!legacy.target.join(tmp).exists());
    assert!(!stage.exists());
}

#[cfg(unix)]
#[test]
fn refuses_symbolic_link_escapes_and_bad_market_digests() {
    use std::os::unix::fs::symlink;

    let legacy = Legacy::new();
    let alias = legacy.root.path().join("alias");
    symlink(&legacy.market, &alias).unwrap();
    fails(
        legacy.migrate(&alias.join("nested"), false),
        "symbolic link",
    );

    let asset = legacy.state.join("configs/job_7.toml");
    fs::remove_file(&asset).unwrap();
    symlink(&legacy.external_config, &asset).unwrap();
    fails(legacy.migrate(&legacy.target, true), "symbolic link");
    fs::remove_file(&asset).unwrap();
    fs::write(asset, GENERATED_CONFIG).unwrap();

    let parquet = DataStore::new(&legacy.market)
        .read_manifest()
        .unwrap()
        .tables
        .trading_calendar
        .unwrap()
        .path;
    let parquet = legacy.market.join(parquet);
    let original = fs::read(&parquet).unwrap();
    fs::remove_file(&parquet).unwrap();
    symlink(&legacy.external_config, &parquet).unwrap();
    fails(legacy.migrate(&legacy.target, false), "symbolic link");

    fs::remove_file(&parquet).unwrap();
    fs::write(&parquet, "corrupt").unwrap();
    fails(legacy.migrate(&legacy.target, false), "checksum");
    assert!(!legacy.target.exists());
    fs::write(&parquet, original).unwrap();
    success(legacy.migrate(&legacy.target, false));
}

#[test]
fn check_backup_and_gc_run_offline() {
    let legacy = Legacy::new();
    success(legacy.migrate(&legacy.target, false));
    let config = storage_config(legacy.root.path(), &legacy.target);
    let mut check = cli(legacy.root.path());
    let output = success(
        check
            .args(["storage", "check", "--config"])
            .arg(&config)
            .output()
            .unwrap(),
    );
    assert!(output.contains("Database integrity and foreign keys: ok"));
    assert!(output.contains("Model blobs: ok (1 verified)"));
    assert!(output.contains("Fingerprint blobs: ok (1 verified)"));
    assert!(output.contains("Market snapshot: ok"));
    let db_path = legacy.target.join("db/qsuite.db");
    let db_bytes = fs::metadata(&db_path).unwrap().len();
    assert!(output.contains(&format!("Database size: {db_bytes} bytes")));
    assert!(output.contains("WAL size: 0 bytes"));
    let total_bytes = qsuite_storage::fs::disk_usage(&legacy.target)
        .unwrap()
        .total_bytes;
    for name in ["Home", "Backup"] {
        let stats = output
            .lines()
            .find_map(|line| line.strip_prefix(&format!("{name} disk: ")))
            .unwrap();
        let (free, capacity) = stats.split_once(" free bytes / ").unwrap();
        assert!(free.parse::<u64>().unwrap() <= total_bytes);
        assert!(capacity.starts_with(&format!("{total_bytes} total bytes (")));
        assert!(capacity.ends_with("% free)"));
    }
    assert!(!legacy.target.join("backups").exists());
    assert!(!legacy.target.join("db/qsuite.db-shm").exists());
    assert!(!legacy.target.join("db/qsuite.db-wal").exists());

    let source_db = Connection::open(&db_path).unwrap();
    source_db
        .execute_batch(
            "PRAGMA journal_mode = WAL;
         PRAGMA wal_autocheckpoint = 0;
         UPDATE tasks SET title='backup from WAL' WHERE task_id=7;",
        )
        .unwrap();
    let wal_bytes = fs::metadata(legacy.target.join("db/qsuite.db-wal"))
        .unwrap()
        .len();
    assert!(wal_bytes > 0);
    let output = success(check.output().unwrap());
    assert!(output.contains(&format!("WAL size: {wal_bytes} bytes")));

    let default_backup = success(
        cli(legacy.root.path())
            .arg("--config")
            .arg(&config)
            .args(["storage", "backup"])
            .output()
            .unwrap(),
    );
    let daily = legacy.target.join("backups/daily");
    let default_path = daily.read_dir().unwrap().next().unwrap().unwrap().path();
    assert!(default_backup.contains(default_path.to_str().unwrap()));
    assert_eq!(
        value::<String>(
            &Connection::open(default_path).unwrap(),
            "SELECT title FROM tasks WHERE task_id=7"
        ),
        "backup from WAL"
    );

    let backup = legacy.root.path().join("online backup.db");
    success(
        cli(legacy.root.path())
            .arg("--config")
            .arg(&config)
            .args(["storage", "backup", "--dest"])
            .arg(&backup)
            .output()
            .unwrap(),
    );
    let backup_db = Connection::open(backup).unwrap();
    assert_eq!(sqlite::quick_check(&backup_db).unwrap(), ["ok"]);
    assert_eq!(
        value::<String>(&backup_db, "SELECT title FROM tasks WHERE task_id=7"),
        "backup from WAL"
    );
    drop(source_db);

    let market = legacy.target.join("market");
    let malformed_archive = market.join("manifest.history/20000101T000000.000000000Z.json");
    fs::write(&malformed_archive, "invalid JSON").unwrap();
    let orphan = market.join("data/orphan.parquet");
    fs::write(&orphan, "unreferenced").unwrap();
    File::open(&orphan)
        .unwrap()
        .set_times(
            FileTimes::new()
                .set_modified(SystemTime::now() - Duration::from_secs(2 * 24 * 60 * 60)),
        )
        .unwrap();
    let active_path = DataStore::new(&market)
        .read_manifest()
        .unwrap()
        .tables
        .trading_calendar
        .unwrap()
        .path;
    let job_log = legacy.target.join("logs/tasks/7/run.log");
    let gzip = legacy.target.join("logs/tasks/7/run.log.gz");
    let gc = |dry_run| {
        let mut command = cli(legacy.root.path());
        command.args(["storage", "gc", "--config"]).arg(&config);
        if dry_run {
            command.arg("--dry-run");
        }
        command.output().unwrap()
    };
    let dry = success(gc(true));
    assert!(dry.contains("1 compressed"), "{dry}");
    assert!(
        dry.contains("1 files, 12 bytes, 1 manifests pruned"),
        "{dry}"
    );
    assert!(malformed_archive.exists());
    assert!(orphan.exists());
    assert!(job_log.exists());
    assert!(!gzip.exists());

    let original = fs::read(market.join(&active_path)).unwrap();
    fs::write(market.join(&active_path), b"broken").unwrap();
    fails(gc(false), "integrity mismatch");
    fails(check.output().unwrap(), "integrity mismatch");
    assert!(orphan.exists());
    assert!(job_log.exists());
    fs::write(market.join(&active_path), original).unwrap();

    let result = success(gc(false));
    assert!(result.contains("1 compressed"), "{result}");
    assert!(
        result.contains("1 files, 12 bytes, 1 manifests pruned"),
        "{result}"
    );
    assert!(!malformed_archive.exists());
    assert!(!orphan.exists());
    assert!(market.join(active_path).exists());
    assert_eq!(
        market.join("manifest.history").read_dir().unwrap().count(),
        1
    );
    assert!(!job_log.exists());
    assert!(gzip.exists());
    assert_eq!(
        value::<String>(
            &Connection::open(legacy.target.join("db/qsuite.db")).unwrap(),
            "SELECT config_toml FROM jobs WHERE task_id=7"
        ),
        GENERATED_CONFIG
    );
}

#[test]
fn gc_dry_run_reads_live_wal_without_a_temporary_database() {
    let legacy = Legacy::new();
    success(legacy.migrate(&legacy.target, false));
    let config = storage_config(legacy.root.path(), &legacy.target);
    let db = legacy.target.join("db/qsuite.db");
    let writer = Connection::open(&db).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE probe(n)",
        )
        .unwrap();
    let version: i64 = value(&writer, "PRAGMA data_version");
    let blobs = StorageLayout::new(legacy.target.clone(), PathSource::Cli).blobs_dir();
    let sha = qsuite_storage::blobs::put_blob(&blobs, b"orphan").unwrap();
    let orphan = qsuite_storage::blobs::blob_path(&blobs, &sha).unwrap();
    File::open(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let dry = success(
        cli(legacy.root.path())
            .args(["storage", "gc", "--dry-run", "--config"])
            .arg(&config)
            .env("TMPDIR", &db)
            .output()
            .unwrap(),
    );
    assert!(
        dry.contains("Dry run, job logs: 1 compressed, 0 deleted"),
        "{dry}"
    );
    assert!(
        dry.contains("Dry run, model blobs: 1 files, 6 bytes"),
        "{dry}"
    );
    assert_eq!(value::<i64>(&writer, "PRAGMA data_version"), version);
    assert!(orphan.exists());
    assert!(legacy.target.join("logs/tasks/7/run.log").exists());
}

#[test]
fn gc_skips_read_only_market_and_still_maintains_job_logs() {
    let legacy = Legacy::new();
    success(legacy.migrate(&legacy.target, false));
    let config = legacy.root.path().join("qsuited.toml");
    fs::write(
        &config,
        "[paths]\nhome_dir = 'new home'\nmarket_dir = 'old market'\nmarket_read_only = true",
    )
    .unwrap();
    let orphan = legacy.market.join("data/orphan.parquet");
    File::create(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let manifest = legacy.market.join("manifest.json");
    fs::write(&manifest, "broken market manifest").unwrap();
    let mut before = BTreeMap::new();
    collect_files(&legacy.market, &mut before);

    for dry_run in [true, false] {
        let mut command = cli(legacy.root.path());
        command.args(["storage", "gc", "--config"]).arg(&config);
        if dry_run {
            command.arg("--dry-run");
        }
        let result = success(command.output().unwrap());
        assert!(
            result.contains("Market Parquet GC skipped (read-only market"),
            "{result}"
        );
        let market_summary = if dry_run {
            "Dry run, market Parquet: 0 files, 0 bytes, 0 manifests pruned"
        } else {
            "market Parquet: 0 files, 0 bytes, 0 manifests pruned"
        };
        assert!(
            result.lines().any(|line| line == market_summary),
            "{result}"
        );
        assert!(result.contains("1 compressed, 0 deleted"), "{result}");
        let mut after = BTreeMap::new();
        collect_files(&legacy.market, &mut after);
        assert_eq!(after, before);
        assert_eq!(legacy.target.join("logs/tasks/7/run.log").exists(), dry_run);
        assert_eq!(
            legacy.target.join("logs/tasks/7/run.log.gz").exists(),
            !dry_run
        );
    }
}

#[test]
fn check_reports_status_for_closed_wal_database_without_sidecar_changes() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let directory = home.join("db");
    fs::create_dir_all(&directory).unwrap();
    let path = directory.join("qsuite.db");
    let writer = Connection::open(&path).unwrap();
    assert_eq!(value::<String>(&writer, "PRAGMA journal_mode = WAL"), "wal");
    writer
        .execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1);")
        .unwrap();
    writer.close().unwrap();

    let wal = directory.join("qsuite.db-wal");
    let shm = directory.join("qsuite.db-shm");
    assert!(!wal.exists());
    assert!(!shm.exists());
    let db_contents = fs::read(&path).unwrap();
    let db_bytes = db_contents.len();
    let db_modified = fs::metadata(&path).unwrap().modified().unwrap();

    for empty_wal in [false, true] {
        let wal_modified = empty_wal.then(|| {
            File::create(&wal)
                .unwrap()
                .metadata()
                .unwrap()
                .modified()
                .unwrap()
        });
        let directory_modified = fs::metadata(&directory).unwrap().modified().unwrap();
        let output = success(
            cli(root.path())
                .env("TMPDIR", root.path().join("missing-temp-dir"))
                .args(["storage", "check", "--config"])
                .arg(storage_config(root.path(), &home))
                .output()
                .unwrap(),
        );
        for line in [
            "Database integrity and foreign keys: ok",
            "Market snapshot: no manifest",
            "WAL size: 0 bytes",
            "Home disk: ",
            "Backup disk: ",
            &format!("Database size: {db_bytes} bytes"),
        ] {
            assert!(output.contains(line), "{output}");
        }
        assert!(!shm.exists());
        if let Some(modified) = wal_modified {
            let metadata = fs::metadata(&wal).unwrap();
            assert_eq!(metadata.len(), 0);
            assert_eq!(metadata.modified().unwrap(), modified);
        } else {
            assert!(!wal.exists());
        }
        assert!(
            fs::read(&path).unwrap() == db_contents,
            "database contents changed"
        );
        assert_eq!(
            fs::metadata(&directory).unwrap().modified().unwrap(),
            directory_modified
        );
        assert_eq!(
            fs::metadata(&path).unwrap().modified().unwrap(),
            db_modified
        );
    }
}

#[test]
fn check_reads_wal_foreign_keys_without_writing_database_sidecars() {
    let root = tempfile::tempdir().unwrap();
    let live = root.path().join("live");
    let interrupted = root.path().join("interrupted");
    for home in [&live, &interrupted] {
        fs::create_dir_all(home.join("db")).unwrap();
    }
    let db = Connection::open(live.join("db/qsuite.db")).unwrap();
    db.execute_batch(
        "PRAGMA foreign_keys = OFF;
         CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(parent_id INTEGER REFERENCES parent(id));
         PRAGMA journal_mode = WAL;
         PRAGMA wal_autocheckpoint = 0;
         INSERT INTO child VALUES (1);",
    )
    .unwrap();
    for name in ["db/qsuite.db", "db/qsuite.db-wal"] {
        fs::copy(live.join(name), interrupted.join(name)).unwrap();
    }

    for home in [&live, &interrupted] {
        let mut before = BTreeMap::new();
        collect_files(home, &mut before);
        before.remove(&home.join("db/qsuite.db-shm"));
        let missing_tmp = root.path().join("missing-temp-dir");
        fails(
            cli(root.path())
                .env("TMPDIR", &missing_tmp)
                .args(["storage", "check", "--config"])
                .arg(storage_config(root.path(), home))
                .output()
                .unwrap(),
            "foreign_key_check",
        );
        assert!(!missing_tmp.exists());
        let mut after = BTreeMap::new();
        collect_files(home, &mut after);
        after.remove(&home.join("db/qsuite.db-shm"));
        assert_eq!(before, after);
    }
}

#[test]
fn check_succeeds_on_active_wal_database_without_temp_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    fs::create_dir_all(home.join("db")).unwrap();
    let db_path = home.join("db/qsuite.db");
    let writer = Connection::open(&db_path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA wal_autocheckpoint = 0;
             CREATE TABLE events(id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
             INSERT INTO events(payload) VALUES ('initial');",
        )
        .unwrap();
    assert!(home.join("db/qsuite.db-wal").metadata().unwrap().len() > 0);
    let config = storage_config(root.path(), &home);

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_writer = std::sync::Arc::clone(&stop);
    let writer_thread = std::thread::spawn(move || {
        let mut seq = 0_u64;
        while !stop_writer.load(std::sync::atomic::Ordering::Relaxed) {
            seq += 1;
            writer
                .execute(
                    "INSERT INTO events(payload) VALUES (?1)",
                    [format!("row-{seq}")],
                )
                .unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        writer
    });

    let output = cli(root.path())
        .env("TMPDIR", root.path().join("missing-temp-dir"))
        .args(["storage", "check", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let _writer = writer_thread.join().unwrap();

    let stdout = success(output);
    assert!(
        stdout.contains("Database integrity and foreign keys: ok"),
        "{stdout}"
    );
    assert!(!root.path().join("missing-temp-dir").exists());
}

#[cfg(unix)]
#[test]
fn init_dev_home_clones_blobs_and_rejects_missing_referenced_artifacts() {
    let legacy = Legacy::new();
    success(legacy.migrate(&legacy.target, false));
    fs::create_dir_all(legacy.target.join("artifacts")).unwrap();
    fs::write(legacy.target.join("artifacts/obsolete"), b"obsolete").unwrap();
    let dummy_lgbm = legacy.root.path().join("lib_lightgbm.dylib");
    fs::write(&dummy_lgbm, b"stub").unwrap();
    let source_cfg = legacy.root.path().join("prod_source.toml");
    fs::write(
        &source_cfg,
        format!(
            "[paths]\nhome_dir = {}\n\n[lightgbm]\nlibrary_path = {}\n",
            json!(legacy.target),
            json!(dummy_lgbm),
        ),
    )
    .unwrap();

    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("scripts/init-dev-home.sh");
    let bin_dir = Path::new(env!("CARGO_BIN_EXE_qsuited")).parent().unwrap();

    for (name, extra) in [("ws_ro", &[][..]), ("ws_rw", &["--writable-market"][..])] {
        let ws = legacy.root.path().join(name);
        fs::create_dir_all(&ws).unwrap();
        assert!(
            Command::new("git")
                .args(["init", "-q"])
                .current_dir(&ws)
                .status()
                .unwrap()
                .success()
        );
        let out = Command::new(&script)
            .arg("--source-config")
            .arg(&source_cfg)
            .args(extra)
            .current_dir(&ws)
            .env("QSUITE_BIN_DIR", bin_dir)
            .env_remove("QSUITE_CONFIG")
            .output()
            .unwrap();
        success(out);

        assert!(!ws.join(".dev-home/artifacts").exists());
        let dev_cfg = ws.join("qsuited.toml");
        let cfg_text = fs::read_to_string(&dev_cfg).unwrap();
        assert!(
            cfg_text.contains("[lightgbm]") && cfg_text.contains("lib_lightgbm.dylib"),
            "{cfg_text}"
        );
        let check_out = success(
            cli(&ws)
                .args(["storage", "check", "--config"])
                .arg(&dev_cfg)
                .output()
                .unwrap(),
        );
        assert!(
            check_out.contains("Model blobs: ok (1 verified)"),
            "{check_out}"
        );
        assert!(
            check_out.contains("Fingerprint blobs: ok (1 verified)"),
            "{check_out}"
        );
        assert!(
            check_out.contains("Database integrity and foreign keys: ok"),
            "{check_out}"
        );
    }

    fs::remove_dir_all(legacy.target.join("blobs")).unwrap();
    let broken_ws = legacy.root.path().join("ws_broken");
    fs::create_dir_all(&broken_ws).unwrap();
    assert!(
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(&broken_ws)
            .status()
            .unwrap()
            .success()
    );
    let broken_out = Command::new(&script)
        .arg("--source-config")
        .arg(&source_cfg)
        .current_dir(&broken_ws)
        .env("QSUITE_BIN_DIR", bin_dir)
        .env_remove("QSUITE_CONFIG")
        .output()
        .unwrap();
    fails(broken_out, "sandbox is missing");
    assert!(!broken_ws.join("qsuited.toml").exists());
    assert!(!broken_ws.join(".dev-home").exists());
}

#[test]
fn gc_honors_persistent_pins_instance_lock_and_aborts_on_corrupt_pin() {
    let legacy = Legacy::new();
    success(legacy.migrate(&legacy.target, false));
    let config = legacy.root.path().join("qsuited.toml");
    fs::write(
        &config,
        format!(
            "[paths]\nhome_dir = {}\n[storage]\nmarket_snapshots_keep = 0\n",
            json!(legacy.target)
        ),
    )
    .unwrap();
    let market = legacy.target.join("market");
    let store = DataStore::new(&market);
    let history = market.join("manifest.history");
    let (v1_id, v1_hist, v1_bytes) = fs::read_dir(&history)
        .unwrap()
        .find_map(|e| {
            let path = e.unwrap().path();
            if path.extension().is_some_and(|ext| ext == "json") {
                let bytes = fs::read(&path).unwrap();
                Some((qsuite_store::manifest_id_of_bytes(&bytes), path, bytes))
            } else {
                None
            }
        })
        .unwrap();
    let v1_manifest: qsuite_store::Manifest = serde_json::from_slice(&v1_bytes).unwrap();
    let v1_parquet = market.join(v1_manifest.tables.trading_calendar.unwrap().path);
    File::open(&v1_parquet)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let orphan = market.join("data/orphan.parquet");
    fs::write(&orphan, "unreferenced").unwrap();
    File::open(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();

    // Pin v1 from a paused task in the SQLite database.
    let db_path = legacy.target.join("db/qsuite.db");
    let db = Connection::open(&db_path).unwrap();
    db.execute(
        "INSERT INTO tasks(task_id,kind,title,priority,status,run_epoch,state_version,created_at,enqueued_at,updated_at)
         VALUES(99,'backtest','pinned',0,'paused',1,1,'2024-01-01T00:00:00Z','2024-01-01T00:00:00Z','2024-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    db.execute(
        "INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,snapshot_ref,cursor_json,updated_at)
         VALUES(99,1,1,?1,'{}','2024-01-01T00:00:00Z')",
        [&v1_id],
    )
    .unwrap();
    drop(db);

    let gc = |dry_run| {
        let mut command = cli(legacy.root.path());
        command.args(["storage", "gc", "--config"]).arg(&config);
        if dry_run {
            command.arg("--dry-run");
        }
        command.output().unwrap()
    };

    // Dry-run and real GC with keep=0 both preserve pinned v1.
    let dry = success(gc(true));
    assert!(dry.contains("0 manifests pruned"), "{dry}");
    assert!(v1_hist.is_file());
    assert!(v1_parquet.is_file());

    // Holding InstanceLock refuses non-dry-run offline GC.
    let layout = StorageLayout::new(legacy.target.clone(), PathSource::Cli);
    let lock = InstanceLock::acquire(
        &layout,
        Utc::now(),
        "test",
        std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
    )
    .unwrap();
    fails(gc(false), "another QSuite instance holds");
    drop(lock);

    // Corrupting the pinned manifest aborts GC without deleting orphan.
    fs::write(&v1_hist, b"corrupt").unwrap();
    fails(gc(false), "digest mismatch");
    assert!(orphan.is_file());
    fs::write(&v1_hist, &v1_bytes).unwrap();

    // Real GC preserves pinned v1 & its Parquet file while removing orphan (and migrates legacy name to <id>.json).
    let out = success(gc(false));
    assert!(
        out.contains("1 files, 12 bytes, 0 manifests pruned"),
        "{out}"
    );
    assert!(!orphan.exists());
    let v1_hex = history.join(format!("{v1_id}.json"));
    assert!(v1_hex.is_file());
    assert!(v1_parquet.is_file());

    // Completing the task allows subsequent GC to reclaim v1.
    let db = Connection::open(&db_path).unwrap();
    db.execute("UPDATE tasks SET status='completed' WHERE task_id=99", [])
        .unwrap();
    drop(db);
    let out = success(gc(false));
    assert!(out.contains("1 manifests pruned"), "{out}");
    assert!(!v1_hex.exists());
    assert!(!v1_parquet.exists());
    let _ = store;
}
