use std::{
    collections::BTreeMap,
    fs::{self, File, FileTimes},
    path::{Path, PathBuf},
    process::{Command, Output},
    time::{Duration, SystemTime},
};

use chrono::{TimeDelta, Utc};
use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
use qsuite_storage::{PathSource, StorageLayout, fs::InstanceLock, sqlite};
use qsuite_store::DataStore;
use rusqlite::{Connection, params};
use serde_json::json;

const GENERATED_CONFIG: &str = "[llm]\nmodel = 'legacy'\n";
const JOB_LOG: &str = "legacy log\nsecond line\n";

struct SeededHome {
    root: tempfile::TempDir,
    target: PathBuf,
}

impl SeededHome {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("new home");
        let layout = StorageLayout::new(target.clone(), PathSource::Cli);
        layout.ensure_dirs().unwrap();
        seed_market(&layout.market_dir());

        let blobs_dir = layout.blobs_dir();
        let model_sha = qsuite_storage::blobs::put_blob(&blobs_dir, b"model-bundle").unwrap();
        let fp_sha = qsuite_storage::blobs::put_blob(&blobs_dir, &[1, 2, 255]).unwrap();

        let mut db = Connection::open(layout.db_path()).unwrap();
        db.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
        qsuite_jobs::store::initialize_shared_database(&mut db, Some(&layout), false).unwrap();

        let finished = (Utc::now() - TimeDelta::days(4)).to_rfc3339();
        let created = "2024-01-02T00:00:00Z";
        db.execute_batch(&format!(
            "INSERT INTO factors (id,name,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,kind,source,created_at,updated_at)
               VALUES (10,'parent','parent = true','abc','abc','abc','expr','manual','{created}','{created}'),
                      (11,'child','child = true','def','def','def','expr','llm','{created}','{created}'),
                      (12,'combo',NULL,'combo_hash',NULL,NULL,'lgbm','combine','{created}','{created}');
             INSERT INTO factor_parents VALUES (11,10);
             INSERT INTO factor_fingerprints (
               id,factor_id,fp_config_hash,data_latest_date,start_date,end_date,
               universe,neutralize,sample_days,security_count,coverage_ratio,created_at,blob_sha256
             ) VALUES (
               30,11,'fp','2024-01-02','2024-01-01','2024-01-02','all','none',2,3,0.5,'{created}','{fp_sha}'
             );
             INSERT INTO factor_combine_specs (
               factor_id,train_universe,train_benchmark,train_min_list_days,
               train_start_date,train_end_date,combine_config_json,input_factors_json,
               folds_json,feature_importance_json,oos_predicted_cells,model_blob_sha256
             ) VALUES (
               12,'000300.SH','000300.SH',60,'2025-01-02','2025-01-02','{{}}','[]','[]','[]',20,'{model_sha}'
             );"
        ))
        .unwrap();
        db.execute(
            "INSERT INTO tasks (task_id,kind,title,priority,status,run_epoch,state_version,created_at,enqueued_at,finished_at,updated_at)
             VALUES (7,'mining','legacy',0,'completed',1,1,?1,?1,?2,?1)",
            params![created, finished],
        )
        .unwrap();
        db.execute(
            "INSERT OR IGNORE INTO mining_arenas(id,market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,start_date,end_date,status,created_at,updated_at)
             VALUES (1,'cn_a','1d',0.0,'storage_cli_range','','all-stock','000300.SH',60,'sector','open','2024-01-01','2024-12-31','active',?1,?1)",
            params![created],
        )
        .unwrap();
        db.execute(
            "INSERT INTO jobs (task_id,mining_arena_id,pricing_model,currency,max_cost_per_factor,window_secs,config_toml)
             VALUES (7,1,'legacy','CNY','0.00001',600,?1)",
            params![GENERATED_CONFIG],
        )
        .unwrap();
        drop(db);

        let log_dir = layout.tasks_logs_dir().join("7");
        fs::create_dir_all(&log_dir).unwrap();
        fs::write(log_dir.join("run.log"), JOB_LOG).unwrap();

        Self { root, target }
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
}

fn value<T: rusqlite::types::FromSql>(db: &Connection, sql: &str) -> T {
    db.query_row(sql, [], |row| row.get(0)).unwrap()
}

#[test]
fn storage_layout_does_not_precreate_market_patches() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let layout = StorageLayout::new(home.clone(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    assert!(layout.market_dir().is_dir());
    assert!(!layout.market_dir().join("patches").exists());
}

#[test]
fn storage_migrate_is_rejected_as_unknown_subcommand() {
    let root = tempfile::tempdir().unwrap();
    fails(
        cli(root.path())
            .args(["storage", "migrate"])
            .output()
            .unwrap(),
        "unrecognized subcommand 'migrate'",
    );
}

#[test]
fn storage_commands_refuse_legacy_split_databases() {
    for legacy_name in ["factors.db", "jobs.db", "backtest.db"] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        fs::create_dir_all(home.join("db")).unwrap();
        fs::write(home.join("db").join(legacy_name), b"legacy").unwrap();
        let config = storage_config(root.path(), &home);
        for args in [
            vec!["storage", "check", "--config"],
            vec!["storage", "backup", "--config"],
            vec!["storage", "gc", "--dry-run", "--config"],
        ] {
            fails(
                cli(root.path()).args(args).arg(&config).output().unwrap(),
                legacy_name,
            );
            assert!(
                !home.join("db/qsuite.db").exists(),
                "must not create empty qsuite.db when {legacy_name} exists"
            );
        }
    }
}

#[test]
fn storage_upgrade_config_validates_and_rewrites_mining_and_gru() {
    let root = tempfile::tempdir().unwrap();
    let mining_in = root.path().join("mining.toml");
    let mining_out = root.path().join("mining.upgraded.toml");
    fs::write(
        &mining_in,
        "[llm]\nmodel = 'm'\nendpoint = 'https://example.test/v1'\napi_key_env = 'KEY'\nmax_repairs = 3\nlibrary_sample_limit = 50\n[gate0_complexity]\nmax_ast_nodes = 12\n[gate1_quality]\nmin_rank_ic_mean = 0.02\n[gate2_dedup]\nmax_abs_corr = 0.7\n[budget]\nmax_rounds = 10\nmax_accepted = 5\npatience_rounds = 3\n",
    )
    .unwrap();

    // Check-only mode does not overwrite input.
    let check_out = success(
        cli(root.path())
            .args(["storage", "upgrade-config", "--kind", "mining", "--input"])
            .arg(&mining_in)
            .output()
            .unwrap(),
    );
    assert!(check_out.contains("changed=true"), "{check_out}");
    assert!(
        fs::read_to_string(&mining_in)
            .unwrap()
            .contains("gate1_quality")
    );

    // Same input and output is rejected.
    fails(
        cli(root.path())
            .args(["storage", "upgrade-config", "--kind", "mining", "--input"])
            .arg(&mining_in)
            .arg("--output")
            .arg(&mining_in)
            .output()
            .unwrap(),
        "must differ",
    );

    // Output mode writes upgraded TOML.
    let write_out = success(
        cli(root.path())
            .args(["storage", "upgrade-config", "--kind", "mining", "--input"])
            .arg(&mining_in)
            .arg("--output")
            .arg(&mining_out)
            .output()
            .unwrap(),
    );
    assert!(write_out.contains("renamed section [gate1_quality] -> [quality_gate]"));
    let upgraded = fs::read_to_string(&mining_out).unwrap();
    assert!(upgraded.contains("[complexity_gate]"));
    assert!(upgraded.contains("[quality_gate]"));
    assert!(upgraded.contains("[dedup_gate]"));
    assert!(!upgraded.contains("max_repairs"));
    assert!(!upgraded.contains("library_sample_limit"));
    assert!(!upgraded.contains("max_accepted"));
    assert!(!upgraded.contains("patience_rounds"));

    let gru_in = root.path().join("gru.toml");
    let gru_out = root.path().join("gru.upgraded.toml");
    fs::write(
        &gru_in,
        "[gate1]\nmin_rank_ic_mean = 0.02\n[gate2]\nmax_abs_corr = 0.7\n",
    )
    .unwrap();
    let gru_stdout = success(
        cli(root.path())
            .args(["storage", "upgrade-config", "--kind", "gru", "--input"])
            .arg(&gru_in)
            .arg("--output")
            .arg(&gru_out)
            .output()
            .unwrap(),
    );
    assert!(gru_stdout.contains("renamed section [gate1] -> [quality_gate]"));
    let gru_upgraded = fs::read_to_string(&gru_out).unwrap();
    assert!(gru_upgraded.contains("[quality_gate]"));
    assert!(gru_upgraded.contains("[dedup_gate]"));
}

#[test]
fn check_backup_and_gc_run_offline() {
    let seeded = SeededHome::new();
    fs::remove_dir_all(seeded.target.join("backups")).unwrap();
    let config = storage_config(seeded.root.path(), &seeded.target);
    fs::write(
        &config,
        fs::read_to_string(&config).unwrap()
            + "[storage]\ndisk_warn_free_bytes = 1048576\ndisk_warn_free_percent = 1\n",
    )
    .unwrap();
    let mut check = cli(seeded.root.path());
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
    let db_path = seeded.target.join("db/qsuite.db");
    let db_bytes = fs::metadata(&db_path).unwrap().len();
    assert!(output.contains(&format!("Database size: {db_bytes} bytes")));
    assert!(output.contains("WAL size: 0 bytes"));
    let total_bytes = qsuite_storage::fs::disk_usage(&seeded.target)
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
    assert!(!seeded.target.join("backups").exists());
    assert!(!seeded.target.join("db/qsuite.db-shm").exists());
    assert!(!seeded.target.join("db/qsuite.db-wal").exists());

    let source_db = Connection::open(&db_path).unwrap();
    source_db
        .execute_batch(
            "PRAGMA journal_mode = WAL;
         PRAGMA wal_autocheckpoint = 0;
         UPDATE tasks SET title='backup from WAL' WHERE task_id=7;",
        )
        .unwrap();
    let wal_bytes = fs::metadata(seeded.target.join("db/qsuite.db-wal"))
        .unwrap()
        .len();
    assert!(wal_bytes > 0);
    let output = success(check.output().unwrap());
    assert!(output.contains(&format!("WAL size: {wal_bytes} bytes")));

    let default_backup = success(
        cli(seeded.root.path())
            .arg("--config")
            .arg(&config)
            .args(["storage", "backup"])
            .output()
            .unwrap(),
    );
    let daily = seeded.target.join("backups/daily");
    let default_path = daily.read_dir().unwrap().next().unwrap().unwrap().path();
    assert!(default_backup.contains(default_path.to_str().unwrap()));
    assert_eq!(
        value::<String>(
            &Connection::open(default_path).unwrap(),
            "SELECT title FROM tasks WHERE task_id=7"
        ),
        "backup from WAL"
    );

    let backup = seeded.root.path().join("online backup.db");
    success(
        cli(seeded.root.path())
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

    let market = seeded.target.join("market");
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
    let job_log = seeded.target.join("logs/tasks/7/run.log");
    let gzip = seeded.target.join("logs/tasks/7/run.log.gz");
    let gc = |dry_run| {
        let mut command = cli(seeded.root.path());
        command.args(["storage", "gc", "--config"]).arg(&config);
        if dry_run {
            command.arg("--dry-run");
        }
        command.output().unwrap()
    };
    let dry = success(gc(true));
    assert!(dry.contains("1 compressed"), "{dry}");
    assert!(
        dry.contains("0 files, 0 bytes, 0 manifests pruned"),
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
        result.contains("0 files, 0 bytes, 0 manifests pruned"),
        "{result}"
    );
    assert_eq!(fs::read(malformed_archive).unwrap(), b"invalid JSON");
    assert_eq!(fs::read(orphan).unwrap(), b"unreferenced");
    assert!(market.join(active_path).exists());
    assert_eq!(
        market.join("manifest.history").read_dir().unwrap().count(),
        2
    );
    assert!(!job_log.exists());
    assert!(gzip.exists());
    assert_eq!(
        value::<String>(
            &Connection::open(seeded.target.join("db/qsuite.db")).unwrap(),
            "SELECT config_toml FROM jobs WHERE task_id=7"
        ),
        GENERATED_CONFIG
    );
}

#[test]
fn gc_dry_run_reads_live_wal_without_a_temporary_database() {
    let seeded = SeededHome::new();
    let config = storage_config(seeded.root.path(), &seeded.target);
    let db = seeded.target.join("db/qsuite.db");
    let writer = Connection::open(&db).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE probe(n)",
        )
        .unwrap();
    let version: i64 = value(&writer, "PRAGMA data_version");
    let blobs = StorageLayout::new(seeded.target.clone(), PathSource::Cli).blobs_dir();
    let sha = qsuite_storage::blobs::put_blob(&blobs, b"orphan").unwrap();
    let orphan = qsuite_storage::blobs::blob_path(&blobs, &sha).unwrap();
    File::open(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let dry = success(
        cli(seeded.root.path())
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
    assert!(seeded.target.join("logs/tasks/7/run.log").exists());
}

#[test]
fn gc_skips_read_only_market_and_still_maintains_job_logs() {
    let seeded = SeededHome::new();
    let market = seeded.root.path().join("readonly market");
    fs::create_dir_all(&market).unwrap();
    seed_market(&market);
    let config = seeded.root.path().join("qsuited.toml");
    fs::write(
        &config,
        "[paths]\nhome_dir = 'new home'\nmarket_dir = 'readonly market'\nmarket_read_only = true",
    )
    .unwrap();
    let orphan = market.join("data/orphan.parquet");
    File::create(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    let manifest = market.join("manifest.json");
    fs::write(&manifest, "broken market manifest").unwrap();
    let mut before = BTreeMap::new();
    collect_files(&market, &mut before);

    for dry_run in [true, false] {
        let mut command = cli(seeded.root.path());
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
        collect_files(&market, &mut after);
        assert_eq!(after, before);
        assert_eq!(seeded.target.join("logs/tasks/7/run.log").exists(), dry_run);
        assert_eq!(
            seeded.target.join("logs/tasks/7/run.log.gz").exists(),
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
    let seeded = SeededHome::new();
    fs::create_dir_all(seeded.target.join("artifacts")).unwrap();
    fs::write(seeded.target.join("artifacts/obsolete"), b"obsolete").unwrap();
    let dummy_lgbm = seeded.root.path().join("lib_lightgbm.dylib");
    fs::write(&dummy_lgbm, b"stub").unwrap();
    let source_cfg = seeded.root.path().join("prod_source.toml");
    fs::write(
        &source_cfg,
        format!(
            "[paths]\nhome_dir = {}\n\n[lightgbm]\nlibrary_path = {}\n",
            json!(seeded.target),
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
        let ws = seeded.root.path().join(name);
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

    fs::remove_dir_all(seeded.target.join("blobs")).unwrap();
    let broken_ws = seeded.root.path().join("ws_broken");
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
    let seeded = SeededHome::new();
    let config = seeded.root.path().join("qsuited.toml");
    fs::write(
        &config,
        format!(
            "[paths]\nhome_dir = {}\n[storage]\nmarket_snapshots_keep = 0\n",
            json!(seeded.target)
        ),
    )
    .unwrap();
    let market = seeded.target.join("market");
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
    File::open(&v1_hist)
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
    let db_path = seeded.target.join("db/qsuite.db");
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
        let mut command = cli(seeded.root.path());
        command.args(["storage", "gc", "--config"]).arg(&config);
        if dry_run {
            command.arg("--dry-run");
        }
        command.output().unwrap()
    };

    // Dry-run and real GC with keep=0 both preserve pinned v1 and match plan_market_gc_at.
    let direct_plan = qsuite_store::plan_market_gc_at(
        &market,
        qsuite_store::MarketGcConfig {
            keep_history: 0,
            min_age: qsuite_store::MIN_MARKET_GC_AGE,
        },
        SystemTime::now(),
        &std::collections::HashSet::from([v1_id.clone()]),
    )
    .unwrap();
    let dry = success(gc(true));
    assert!(
        dry.contains(&format!(
            "Dry run, market Parquet: {} files, {} bytes, {} manifests pruned",
            direct_plan.parquet_orphans.count,
            direct_plan.parquet_orphans.bytes,
            direct_plan.expired_manifests.count
        )),
        "{dry}"
    );
    assert!(v1_hist.is_file());
    assert!(v1_parquet.is_file());

    // Holding InstanceLock refuses non-dry-run offline GC.
    let layout = StorageLayout::new(seeded.target.clone(), PathSource::Cli);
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
    File::open(&v1_hist)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();

    // Real GC preserves both pinned v1 and files with no proof of sole ownership.
    let out = success(gc(false));
    assert!(
        out.contains("0 files, 0 bytes, 0 manifests pruned"),
        "{out}"
    );
    assert_eq!(fs::read(orphan).unwrap(), b"unreferenced");
    let v1_hex = history.join(format!("{v1_id}.json"));
    assert!(v1_hex.is_file());
    assert!(v1_parquet.is_file());

    // Completing the task allows only the v1 manifest to expire.
    let db = Connection::open(&db_path).unwrap();
    db.execute("UPDATE tasks SET status='completed' WHERE task_id=99", [])
        .unwrap();
    drop(db);
    let out = success(gc(false));
    assert!(out.contains("1 manifests pruned"), "{out}");
    assert!(!v1_hex.exists());
    assert!(v1_parquet.is_file());
    let _ = store;
}
