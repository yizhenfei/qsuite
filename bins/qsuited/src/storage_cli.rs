use std::{
    fmt::Write as _,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::Duration,
};

use chrono::Utc;
use clap::{Args, Subcommand};
use qsuite_jobs::{Store, maintain_job_logs, maintenance::backup_now, preview_job_logs_in};
use qsuite_storage::{StorageError, config, fs::disk_usage, sqlite};
use qsuite_store::{
    MarketGcConfig, execute_market_gc_coordinated, plan_market_gc_at,
    reclaim_archived_raw_and_logs_batch, validate_market_manifest,
};
use rusqlite::{Connection, OpenFlags};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MARKET_GC_MIN_AGE: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Subcommand)]
pub enum Command {
    #[command(
        subcommand,
        about = "Inspect, maintain, or upgrade QSuite storage configs"
    )]
    Storage(Operation),
}

#[derive(Subcommand)]
pub enum Operation {
    #[command(about = "Check database integrity and the active market snapshot")]
    Check(Paths),
    #[command(about = "Create a consistent online database backup")]
    Backup {
        #[command(flatten)]
        paths: Paths,
        #[arg(long, value_name = "FILE")]
        dest: Option<PathBuf>,
    },
    #[command(about = "Clean up old job logs and unreferenced market snapshots")]
    Gc {
        #[command(flatten)]
        paths: Paths,
        #[arg(long)]
        dry_run: bool,
    },
    #[command(about = "Check or upgrade legacy mining/GRU TOML configuration files")]
    UpgradeConfig {
        #[arg(long, value_name = "FILE")]
        input: PathBuf,
        #[arg(long, value_name = "FILE")]
        output: Option<PathBuf>,
        #[arg(long, value_parser = ["mining", "gru"])]
        kind: String,
    },
}

#[derive(Args)]
pub struct Paths {
    #[arg(from_global)]
    config: Option<PathBuf>,
}

pub fn run(Command::Storage(operation): Command) -> Result<()> {
    match operation {
        Operation::Check(paths) => {
            let (layout, settings) = config::resolve_with_settings(paths.config)?;
            layout.check_no_legacy_split_dbs()?;
            let db = layout.db_path().canonicalize()?;
            let db_bytes = fs::metadata(&db)?.len();
            let wal_bytes = wal_size(&db)?;
            let (model_blobs, fp_blobs, archives) =
                check_live_or_closed_database(&db, &(&settings).into())?;
            for sha in model_blobs.union(&fp_blobs).chain(&archives) {
                qsuite_storage::blobs::verify_blob(&layout.blobs_dir(), sha)?;
            }
            println!("Model blobs: ok ({} verified)", model_blobs.len());
            println!("Fingerprint blobs: ok ({} verified)", fp_blobs.len());
            println!("Backtest archive blobs: ok ({} verified)", archives.len());
            let home_disk = disk_usage(&layout.home_dir)?;
            let backup_disk = disk_usage(&nearest_existing_dir(&layout.backup_dir)?)?;

            println!("Database integrity and foreign keys: ok");
            let market = layout.market_dir();
            if has_market_manifest(&market)? {
                let manifest = validate_market_manifest(&market)?;
                println!("Market snapshot: ok ({})", manifest.latest_trade_date);
            } else {
                println!("Market snapshot: no manifest");
            }
            println!("Database size: {db_bytes} bytes");
            println!("WAL size: {wal_bytes} bytes");
            for (name, disk) in [("Home", home_disk), ("Backup", backup_disk)] {
                println!(
                    "{name} disk: {} free bytes / {} total bytes ({}% free)",
                    disk.free_bytes, disk.total_bytes, disk.free_percent
                );
            }
        }
        Operation::Backup { paths, dest } => {
            let (layout, settings) = config::resolve_with_settings(paths.config)?;
            layout.check_no_legacy_split_dbs()?;
            for path in backup_now(&layout, &settings, Utc::now(), dest.as_deref())? {
                println!("Backup: {}", path.display());
            }
        }
        Operation::Gc { paths, dry_run } => {
            let (file, location) = config::load(paths.config)?;
            let armed = file.maintenance;
            let settings = file.storage.clone();
            let layout = config::resolve_layout(location, file.paths)?;
            layout.check_no_legacy_split_dbs()?;
            let (cargo_bin, qworker_bin) = resolve_gc_compiler_bins(&layout, &file.binaries);
            let _instance_lock = if dry_run {
                None
            } else {
                Some(qsuite_storage::fs::InstanceLock::acquire(
                    &layout,
                    Utc::now(),
                    env!("CARGO_PKG_VERSION"),
                    std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
                )?)
            };
            if !dry_run && (armed || layout.home_dir.join("qsuited.toml.normal").try_exists()?) {
                return Err("cannot run offline GC during maintenance".into());
            }
            let db_path = layout.db_path();
            let sqlite_cfg: sqlite::SqliteConfig = (&settings).into();
            let mut db = sqlite::open_read_only(&db_path, &sqlite_cfg)?;
            if sqlite::validate_migrations(&mut db, "jobs", qsuite_jobs::JOBS_MIGRATIONS)?
                != qsuite_jobs::JOBS_MIGRATIONS.len() as i64
            {
                return Err("jobs storage schema is not up to date".into());
            }
            let market = layout.market_dir();
            let keep = settings.market_snapshots_keep;
            let market_read_only = layout.market_read_only;
            let load_pins = || -> std::result::Result<
                std::collections::HashSet<String>,
                qsuite_store::StoreError,
            > {
                let conn = sqlite::open_read_only(&db_path, &sqlite_cfg).map_err(|e| {
                    qsuite_store::StoreError::InvariantViolation(format!(
                        "open read-only db for GC pins: {e}"
                    ))
                })?;
                let tx = conn.unchecked_transaction().map_err(|e| {
                    qsuite_store::StoreError::InvariantViolation(format!(
                        "begin read tx for GC pins: {e}"
                    ))
                })?;
                qsuite_storage::tasks::TaskStore::persistent_pinned_manifests_in(&tx).map_err(
                    |e| {
                        qsuite_store::StoreError::InvariantViolation(format!(
                            "read persistent market pins: {e}"
                        ))
                    },
                )
            };
            let now_sys = std::time::SystemTime::now();
            let now_utc = Utc::now();
            let gc_cfg = MarketGcConfig {
                keep_history: keep,
                min_age: MARKET_GC_MIN_AGE,
            };
            let preview = if !market_read_only && has_market_manifest(&market)? {
                let pins = load_pins()?;
                Some(plan_market_gc_at(&market, gc_cfg, now_sys, &pins)?)
            } else {
                None
            };
            let jobs = if dry_run {
                preview_job_logs_in(&db, &layout, &settings, now_utc)?
            } else {
                let store = Store::open(&layout, &settings, false)?;
                maintain_job_logs(&store, &layout, &settings, now_utc, false)?
            };
            println!(
                "{}job logs: {} compressed, {} deleted",
                if dry_run { "Dry run, " } else { "" },
                jobs.compressed_logs,
                jobs.deleted_logs
            );
            for failure in &jobs.failures {
                tracing::warn!(
                    job_id = failure.job_id,
                    operation = %failure.operation,
                    path = %failure.path.display(),
                    error = %failure.error,
                    "job log maintenance failed"
                );
            }
            if market_read_only {
                println!(
                    "Market Parquet GC skipped (read-only market {})",
                    market.display()
                );
            }
            let summary = match (dry_run, preview) {
                (false, Some(_)) => {
                    execute_market_gc_coordinated(&market, gc_cfg, now_sys, || {
                        Ok::<_, qsuite_store::StoreError>((load_pins()?, ()))
                    })?
                }
                (_, preview) => preview.unwrap_or_default(),
            };
            let report = summary.to_gc_report();
            println!(
                "{}market Parquet: {} files, {} bytes, {} manifests pruned",
                if dry_run { "Dry run, " } else { "" },
                report.deleted_parquet_files,
                report.freed_bytes,
                report.pruned_manifests
            );
            if summary.stale_staging.count > 0 {
                println!(
                    "{}market staging: {} dirs removed",
                    if dry_run { "Dry run, " } else { "" },
                    summary.stale_staging.count
                );
            }
            for warning in &summary.warnings {
                tracing::warn!(%warning, "market GC warning");
            }
            if !market_read_only {
                let archive = qsuite_storage::archive::ArchiveStore::new(&layout.backup_dir);
                let reclaimed = reclaim_archived_raw_and_logs_batch(
                    &market,
                    now_utc,
                    Some(&archive),
                    usize::MAX,
                    dry_run,
                )?;
                if reclaimed.deleted_raw_generations > 0
                    || reclaimed.deleted_audit_segments > 0
                    || reclaimed.uneligible_bytes > 0
                {
                    println!(
                        "{}archived raw/logs: {} raw generations, {} log segments deleted, {} bytes freed, {} bytes retained",
                        if dry_run { "Dry run, " } else { "" },
                        reclaimed.deleted_raw_generations,
                        reclaimed.deleted_audit_segments,
                        reclaimed.freed_bytes,
                        reclaimed.uneligible_bytes
                    );
                }
                for warning in &reclaimed.warnings {
                    tracing::warn!(%warning, "archived raw/logs GC warning");
                }
            }
            let prefix = if dry_run { "Dry run, " } else { "" };
            let active_blobs = {
                let tx = db.transaction()?;
                qsuite_jobs::maintenance::active_blob_hashes_in(&tx)?
            };
            let blobs_report = qsuite_storage::blobs::gc_unreferenced_blobs(
                &layout.blobs_dir(),
                &active_blobs,
                qsuite_jobs::maintenance::MODEL_BLOB_GC_MIN_AGE,
                dry_run,
            )?;
            println!(
                "{prefix}model blobs: {} files, {} bytes",
                blobs_report.deleted_blobs, blobs_report.freed_bytes
            );
            let active_sources =
                qsuite_backtest_store::BacktestStore::active_strategy_source_hashes_in(&db)?;
            let compiler = qsuite_strategy_compiler::StrategyCompiler::new(
                layout.clone(),
                cargo_bin,
                qworker_bin,
            );
            let strat_report = compiler.gc_cache(&active_sources, dry_run)?;
            println!(
                "{prefix}strategy cache: {} plugins, {} dirs, {} bytes",
                strat_report.deleted_plugins, strat_report.deleted_dirs, strat_report.freed_bytes
            );
            if !jobs.failures.is_empty() {
                return Err(format!(
                    "job log maintenance failed for {} operation(s)",
                    jobs.failures.len()
                )
                .into());
            }
        }
        Operation::UpgradeConfig {
            input,
            output,
            kind,
        } => {
            let raw = fs::read_to_string(&input)?;
            let outcome = match kind.as_str() {
                "mining" => qsuite_mining::upgrade_mining_toml(&raw)?,
                "gru" => upgrade_gru_toml_local(&raw)?,
                other => return Err(format!("unsupported config kind: {other}").into()),
            };
            if let Some(dest) = output {
                if dest.canonicalize().ok() == input.canonicalize().ok() {
                    return Err("output path must differ from input path".into());
                }
                qsuite_storage::fs::atomic_write_str(&dest, &outcome.toml)?;
                println!(
                    "Upgraded {kind} config written to {} (changed={})",
                    dest.display(),
                    outcome.changed
                );
            } else {
                println!(
                    "Checked {kind} config {} (changed={})",
                    input.display(),
                    outcome.changed
                );
            }
            for (old, new) in &outcome.renamed_sections {
                println!("  renamed section [{old}] -> [{new}]");
            }
            for key in &outcome.removed_keys {
                println!("  removed key {key}");
            }
        }
    }
    Ok(())
}

fn resolve_gc_compiler_bins(
    layout: &qsuite_storage::StorageLayout,
    binaries: &config::BinariesConfig,
) -> (PathBuf, PathBuf) {
    let default_jobs = qsuite_jobs::JobsConfig::new(layout.clone());
    (
        binaries.cargo.clone().unwrap_or(default_jobs.cargo_bin),
        binaries.qworker.clone().unwrap_or(default_jobs.qworker_bin),
    )
}

fn nearest_existing_dir(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    for ancestor in absolute.ancestors() {
        match fs::metadata(ancestor) {
            Ok(metadata) if metadata.is_dir() => return Ok(ancestor.to_path_buf()),
            Ok(_) => return Err(format!("expected a directory at {}", ancestor.display()).into()),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Err(format!("no existing directory for {}", path.display()).into())
}

fn wal_size(db: &Path) -> std::io::Result<u64> {
    let mut path = db.as_os_str().to_owned();
    path.push("-wal");
    match fs::metadata(path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

fn shm_exists(db: &Path) -> std::io::Result<bool> {
    let mut path = db.as_os_str().to_owned();
    path.push("-shm");
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn has_market_manifest(market: &Path) -> Result<bool> {
    match market.join(qsuite_store::MANIFEST_FILE).symlink_metadata() {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn check_database(db: &Connection) -> Result<()> {
    check_database_schema(db, "main")
}

type BlobHashes = (
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
);

fn check_live_or_closed_database(path: &Path, cfg: &sqlite::SqliteConfig) -> Result<BlobHashes> {
    with_read_only_database(path, cfg, |db| check_database_connection(db))
}

pub(crate) fn with_read_only_database<T>(
    path: &Path,
    cfg: &sqlite::SqliteConfig,
    check: impl Fn(&mut Connection) -> Result<T>,
) -> Result<T> {
    if wal_size(path)? == 0 && !shm_exists(path)? {
        let result = open_immutable_database(path, cfg).and_then(|mut db| check(&mut db));
        if wal_size(path)? == 0 && !shm_exists(path)? {
            return result;
        }
    }
    check(&mut sqlite::open_read_only(path, cfg)?)
}

fn open_immutable_database(path: &Path, cfg: &sqlite::SqliteConfig) -> Result<Connection> {
    let mut uri = read_only_uri(path)?;
    uri.push_str("&immutable=1");
    let db = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    let busy_timeout = i32::try_from(cfg.busy_timeout_ms)
        .map_err(|_| StorageError::InvalidSqliteConfig("sqlite_busy_timeout_ms"))?;
    let cache_size = i32::try_from(cfg.cache_size_kb)
        .ok()
        .filter(|size| *size >= 0)
        .ok_or(StorageError::InvalidSqliteConfig("sqlite_cache_size_kb"))?;
    db.pragma_update(None, "busy_timeout", busy_timeout)?;
    db.pragma_update(None, "cache_size", -cache_size)?;
    db.execute_batch("PRAGMA query_only = ON; PRAGMA temp_store = MEMORY;")?;
    Ok(db)
}

fn check_database_connection(db: &Connection) -> Result<BlobHashes> {
    let tx = db.unchecked_transaction()?;
    check_database(&tx)?;
    let hashes = (
        qsuite_factor_service::active_model_blob_hashes_in(&tx)?,
        qsuite_factor_service::active_fingerprint_blob_hashes_in(&tx)?,
        qsuite_backtest_store::BacktestStore::active_archive_hashes_in(&tx)?,
    );
    tx.commit()?;
    Ok(hashes)
}

fn read_only_uri(path: &Path) -> Result<String> {
    let absolute = std::path::absolute(path)?;
    let mut uri = String::from("file:");
    for byte in path_text(&absolute)?.bytes() {
        if byte.is_ascii_alphanumeric() || b"/-._~".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}")?;
        }
    }
    uri.push_str("?mode=ro");
    Ok(uri)
}

fn path_text(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| format!("path must be UTF-8: {}", path.display()).into())
}

fn check_database_schema(db: &Connection, schema: &str) -> Result<()> {
    let issues = db
        .prepare(&format!("PRAGMA {schema}.quick_check"))?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if issues != ["ok"] {
        return Err(format!(
            "SQLite quick_check failed for {schema}: {}",
            issues.join("; ")
        )
        .into());
    }
    let mut statement = db.prepare(&format!("PRAGMA {schema}.foreign_key_check"))?;
    if let Some(row) = statement.query([])?.next()? {
        let table: String = row.get(0)?;
        let row_id: Option<i64> = row.get(1)?;
        let parent: String = row.get(2)?;
        return Err(format!(
            "SQLite foreign_key_check failed: {table} row {row_id:?} references {parent}"
        )
        .into());
    }
    Ok(())
}

fn upgrade_gru_toml_local(
    raw: &str,
) -> std::result::Result<qsuite_mining::UpgradeTomlOutcome, String> {
    let mut table: toml::Table =
        toml::from_str(raw).map_err(|e| format!("invalid GRU TOML: {}", e.message()))?;
    let mut renamed_sections = Vec::new();
    for (old, new) in [("gate1", "quality_gate"), ("gate2", "dedup_gate")] {
        let Some(old_val) = table.remove(old) else {
            continue;
        };
        if let Some(existing) = table.get_mut(new) {
            if let (Some(old_tbl), Some(new_tbl)) = (old_val.as_table(), existing.as_table_mut()) {
                for (k, v) in old_tbl {
                    match new_tbl.get(k) {
                        Some(cur) if cur != v => {
                            return Err(format!(
                                "conflicting synonym field [{old}].{k} vs [{new}].{k}"
                            ));
                        }
                        Some(_) => {}
                        None => {
                            new_tbl.insert(k.clone(), v.clone());
                        }
                    }
                }
            } else if *existing != old_val {
                return Err(format!("conflicting synonym sections [{old}] and [{new}]"));
            }
        } else {
            table.insert(new.to_owned(), old_val);
        }
        renamed_sections.push((old.to_owned(), new.to_owned()));
    }
    let changed = !renamed_sections.is_empty();
    let upgraded_toml = if changed {
        toml::to_string(&table)
            .map_err(|e| format!("failed to serialize upgraded GRU TOML: {e}"))?
    } else {
        raw.to_owned()
    };
    Ok(qsuite_mining::UpgradeTomlOutcome {
        toml: upgraded_toml,
        changed,
        renamed_sections,
        removed_keys: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upgrade_gru_toml_local_renames_legacy_sections() {
        let out =
            upgrade_gru_toml_local("[gate1]\nmin_ir = 0.8\n[gate2]\nsample_days = 60\n").unwrap();
        assert!(out.changed);
        assert!(out.toml.contains("[quality_gate]"));
        assert!(out.toml.contains("[dedup_gate]"));
        let unchanged = upgrade_gru_toml_local("[quality_gate]\nmin_ir = 0.8\n").unwrap();
        assert!(!unchanged.changed);
        let merged = upgrade_gru_toml_local(
            "[gate1]\nmin_ir = 0.8\nmin_fitness = 0.3\n[quality_gate]\nmin_ir = 0.8\n",
        )
        .unwrap();
        assert!(merged.changed);
        assert!(merged.toml.contains("min_fitness = 0.3"));
        assert!(upgrade_gru_toml_local("gate1 = 1\n[quality_gate]\nmin_ir = 1.0\n").is_err());
        assert!(
            upgrade_gru_toml_local("[gate1]\nmin_ir = 0.8\n[quality_gate]\nmin_ir = 1.0\n")
                .is_err()
        );
    }

    #[test]
    fn gc_compiler_bins_use_configured_or_default_qworker_not_qsuite() {
        let dir = tempfile::tempdir().unwrap();
        let layout = qsuite_storage::StorageLayout::new(
            dir.path().to_path_buf(),
            qsuite_storage::PathSource::Derived,
        );
        let (_, default_qworker) =
            resolve_gc_compiler_bins(&layout, &config::BinariesConfig::default());
        assert_ne!(
            default_qworker.file_stem().and_then(|s| s.to_str()),
            Some("qsuite")
        );
        let custom = config::BinariesConfig {
            qworker: Some(PathBuf::from("/opt/qsuite/qworker")),
            cargo: Some(PathBuf::from("/opt/rust/cargo")),
        };
        let (cargo, qworker) = resolve_gc_compiler_bins(&layout, &custom);
        assert_eq!(cargo, PathBuf::from("/opt/rust/cargo"));
        assert_eq!(qworker, PathBuf::from("/opt/qsuite/qworker"));
    }
}
