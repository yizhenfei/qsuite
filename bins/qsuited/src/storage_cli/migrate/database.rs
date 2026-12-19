use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
};

use qsuite_backtest_store::BACKTEST_MIGRATIONS;
use qsuite_factor_store::FACTOR_MIGRATIONS;
use qsuite_jobs::JOBS_MIGRATIONS;
use qsuite_storage::{StorageLayout, sqlite};
use qsuite_store::hash_and_size_file;
use rusqlite::{Connection, params};

use super::super::{check_database_connection, check_immutable_database, read_only_uri};
use super::{Assets, Result, checked_absolute, disjoint, regular_file};

type Fingerprint = (u64, String);
pub(super) type Summary = Vec<(&'static str, u64)>;

const FACTOR: &[&str] = &["factors", "factor_parents", "factor_evals"];
const FINGERPRINT: &[&str] = &["factor_fingerprints"];
const MINING: &[&str] = &["mining_runs", "mining_attempts", "mining_messages"];
const LGBM_SPECS: &[&str] = &["factor_lgbm_specs"];
const BACKTEST: &[&str] = &["backtest_runs", "backtest_equity", "backtest_trades"];
const JOBS: &[&str] = &[
    "jobs",
    "mining_round_metrics",
    "pricing_sources",
    "model_pricing",
    "maintenance_events",
    "settings",
];

pub(super) struct Sources {
    research: Source,
    scheduler: Option<Source>,
}

struct Source {
    path: PathBuf,
    main: Fingerprint,
    wal: Option<Fingerprint>,
}

impl Sources {
    pub(super) fn new(research: &Path, scheduler: Option<&Path>) -> Result<Self> {
        if let Some(scheduler) = scheduler {
            disjoint(research, scheduler)?;
        }
        Ok(Self {
            research: Source::read(research)?,
            scheduler: scheduler.map(Source::read).transpose()?,
        })
    }

    pub(super) fn bytes(&self) -> u128 {
        std::iter::once(&self.research)
            .chain(&self.scheduler)
            .map(|source| {
                u128::from(source.main.0) + u128::from(source.wal.as_ref().map_or(0, |wal| wal.0))
            })
            .sum()
    }

    pub(super) fn verify_unchanged(&self) -> Result<()> {
        self.research.verify_unchanged()?;
        if let Some(scheduler) = &self.scheduler {
            scheduler.verify_unchanged()?;
        }
        Ok(())
    }

    pub(super) fn import(
        &self,
        conn: &mut Connection,
        layout: &StorageLayout,
        inspect_assets: Option<(&mut Assets, Option<&Path>)>,
        prepared: Option<&Assets>,
    ) -> Result<Summary> {
        let dry_run = inspect_assets.is_some();
        conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA trusted_schema = OFF;")?;
        for (namespace, migrations) in [
            ("factor", &FACTOR_MIGRATIONS[..5]),
            ("backtest", &BACKTEST_MIGRATIONS[..1]),
            ("jobs", &JOBS_MIGRATIONS[..2]),
        ] {
            sqlite::migrate(conn, namespace, migrations)?;
        }
        let research = "legacy_research";
        let scheduler = "legacy_scheduler";
        let sources = std::iter::once((&self.research, research))
            .chain(self.scheduler.iter().map(|source| (source, scheduler)));
        let copies = sources
            .clone()
            .any(|(source, _)| source.has_wal())
            .then(tempfile::tempdir)
            .transpose()?;
        for (source, schema) in sources.clone() {
            if source.has_wal() {
                let directory = copies.as_ref().ok_or("missing WAL snapshot directory")?;
                let snapshot = directory.path().join(format!("{schema}.db"));
                source.copy_snapshot(&snapshot)?;
                attach(conn, schema, &snapshot, false)?;
            } else {
                attach(conn, schema, &source.path, true)?;
            }
        }

        let tx = conn.transaction()?;
        let research_tables = tables(
            &tx,
            research,
            4,
            &[FACTOR, FINGERPRINT, MINING, LGBM_SPECS, BACKTEST],
        )?;
        let job_tables = self
            .scheduler
            .as_ref()
            .map(|_| tables(&tx, scheduler, 1, &[JOBS]))
            .transpose()?;
        for (_, schema) in sources.clone() {
            super::super::check_database_schema(&tx, schema)?;
        }
        if let Some((assets, Some(state))) = inspect_assets {
            job_assets(&tx, state, layout, assets)?;
        }
        let mut summary = Vec::new();
        for (schema, tables) in std::iter::once((research, research_tables))
            .chain(job_tables.map(|tables| (scheduler, tables)))
        {
            for table in tables {
                let count = if table == "settings" {
                    import_settings(&tx, dry_run)?
                } else {
                    import_table(&tx, schema, table, dry_run)?
                };
                summary.push((table, count));
            }
            if !dry_run {
                import_sequences(&tx, schema)?;
            }
        }
        if !dry_run {
            super::super::check_database(&tx)?;
        }
        self.verify_unchanged()?;
        tx.commit()?;
        for (_, schema) in sources {
            conn.execute_batch(&format!("DETACH DATABASE {schema}"))?;
        }
        let research_dir = self
            .research
            .path
            .parent()
            .ok_or("research database has no parent")?;
        let legacy_models = research_dir.join("artifacts/models");
        let blobs = layout.home_dir.join(super::STAGE).join("blobs");
        qsuite_factor_store::migrate_factor_namespace_with_paths(
            conn,
            Some(&legacy_models),
            Some(&blobs),
        )?;
        sqlite::migrate(conn, "backtest", BACKTEST_MIGRATIONS)?;
        sqlite::migrate_with(
            conn,
            "jobs",
            JOBS_MIGRATIONS,
            |tx, migration| -> Result<()> {
                if migration.version == 15 {
                    if let Some(assets) = prepared {
                        for (id, config) in &assets.configs {
                            if tx.execute(
                                "UPDATE jobs SET config_toml=?1 WHERE id=?2",
                                params![config, id],
                            )? != 1
                            {
                                return Err(format!(
                                    "could not migrate configuration for job {id}"
                                )
                                .into());
                            }
                        }
                    }
                    tx.execute_batch("ALTER TABLE jobs DROP COLUMN config_toml_path; ALTER TABLE jobs DROP COLUMN log_path;")?;
                }
                Ok(())
            },
        )?;
        qsuite_storage::tasks::migrate_task_schema(conn)?;
        Ok(summary)
    }
}

impl Source {
    fn read(path: &Path) -> Result<Self> {
        let wal = sidecar(path, "-wal");
        let shm = sidecar(path, "-shm");
        let journal = sidecar(path, "-journal");
        regular_file(path)?
            .ok_or_else(|| format!("legacy database is missing: {}", path.display()))?;
        regular_file(&shm)?;
        if regular_file(&journal)?.is_some_and(|meta| meta.len() != 0) {
            return Err(format!(
                "legacy database has an outstanding rollback journal: {}",
                path.display()
            )
            .into());
        }
        Ok(Self {
            path: path.to_path_buf(),
            main: hash_and_size_file(path)?,
            wal: regular_file(&wal)?
                .map(|_| hash_and_size_file(&wal))
                .transpose()?,
        })
    }

    fn verify_unchanged(&self) -> Result<()> {
        let current = Self::read(&self.path)?;
        if self.main != current.main || self.wal != current.wal {
            return Err(format!(
                "legacy database changed during migration: {}",
                self.path.display()
            )
            .into());
        }
        Ok(())
    }

    fn has_wal(&self) -> bool {
        self.wal.as_ref().is_some_and(|wal| wal.0 > 0)
    }

    fn copy_snapshot(&self, destination: &Path) -> Result<()> {
        fs::copy(&self.path, destination)?;
        let copied_wal = if self.wal.is_some() {
            let destination_wal = sidecar(destination, "-wal");
            fs::copy(sidecar(&self.path, "-wal"), &destination_wal)?;
            Some(hash_and_size_file(&destination_wal)?)
        } else {
            None
        };
        if hash_and_size_file(destination)? != self.main || copied_wal != self.wal {
            return Err(format!(
                "legacy database changed during snapshot: {}",
                self.path.display()
            )
            .into());
        }
        Ok(())
    }
}

fn attach(conn: &Connection, schema: &str, path: &Path, immutable: bool) -> Result<()> {
    let mut uri = read_only_uri(path)?;
    if immutable {
        uri.push_str("&immutable=1");
    }
    conn.execute(&format!("ATTACH DATABASE ?1 AS {schema}"), [&uri])?;
    Ok(())
}

pub(in crate::storage_cli) fn check_source_database(
    path: &Path,
    cfg: &sqlite::SqliteConfig,
) -> Result<super::super::BlobHashes> {
    let source = Source::read(path)?;
    if !source.has_wal() {
        let result = check_immutable_database(path, cfg);
        source.verify_unchanged()?;
        return result;
    }
    let directory = tempfile::tempdir()?;
    let snapshot = directory.path().join("qsuite.db");
    source.copy_snapshot(&snapshot)?;
    source.verify_unchanged()?;
    let db = sqlite::open_read_only(&snapshot, cfg)?;
    check_database_connection(&db)
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path.as_os_str());
    name.push(suffix);
    PathBuf::from(name)
}

fn tables(
    db: &Connection,
    schema: &str,
    max_version: u32,
    groups: &[&[&'static str]],
) -> Result<Vec<&'static str>> {
    let version: u32 = db.query_row(&format!("PRAGMA {schema}.user_version"), [], |row| {
        row.get(0)
    })?;
    if version > max_version {
        return Err(format!("unsupported {schema} schema version {version}").into());
    }
    let found = db.prepare("SELECT name FROM pragma_table_list WHERE schema = ?1 AND type IN ('table', 'virtual', 'shadow') AND name NOT GLOB 'sqlite_*'")?
        .query_map([schema], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    if let Some(unknown) = found
        .iter()
        .find(|table| !groups.iter().any(|group| group.contains(&table.as_str())))
    {
        return Err(format!("unexpected table {schema}.{unknown}").into());
    }
    let mut selected = Vec::new();
    for (index, group) in groups.iter().enumerate() {
        if index == 0 || group.iter().any(|table| found.contains(*table)) {
            for &table in *group {
                if found.contains(table) {
                    selected.push(table);
                } else if table != "mining_messages" {
                    return Err(format!("required table {schema}.{table} is missing").into());
                }
            }
        }
    }
    Ok(selected)
}

fn columns(db: &Connection, schema: &str, table: &str) -> Result<Vec<(String, i64)>> {
    Ok(db
        .prepare("SELECT name, hidden FROM pragma_table_xinfo(?1, ?2) ORDER BY cid")?
        .query_map([table, schema], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

fn import_table(db: &Connection, schema: &str, table: &str, dry_run: bool) -> Result<u64> {
    let from = columns(db, schema, table)?;
    let to = columns(db, "main", table)?;
    for (name, hidden) in &from {
        let matches = to.iter().any(|(target, kind)| {
            target == name && (*kind == *hidden || (table == "jobs" && name == "active_secs"))
        });
        if !matches {
            return Err(format!("unsupported column {schema}.{table}.{name}").into());
        }
    }
    let mut mapped = Vec::new();
    for (name, hidden) in &to {
        if *hidden != 0 {
            continue;
        }
        let column = format!("\"{}\"", name.replace('"', "\"\""));
        let source = if from.iter().any(|(source, _)| source == name) {
            column.clone()
        } else {
            match (table, name.as_str()) {
                ("factors", "kind")
                | ("factor_evals", "benchmark")
                | ("maintenance_events", "is_storage_alert") => {
                    continue;
                }
                ("maintenance_events", "updated_at") => {
                    "coalesce(resolved_at, created_at)".to_owned()
                }
                _ => {
                    return Err(
                        format!("required column {schema}.{table}.{name} is missing").into(),
                    );
                }
            }
        };
        mapped.push((column, source));
    }
    let count = count_rows(db, schema, table)?;
    if !dry_run {
        let (columns, sources): (Vec<_>, Vec<_>) = mapped.into_iter().unzip();
        let columns = columns.join(", ");
        let sources = sources.join(", ");
        db.execute(
            &format!("INSERT INTO main.{table} ({columns}) SELECT {sources} FROM {schema}.{table}"),
            [],
        )?;
        verify_count(db, table, count)?;
    }
    Ok(count)
}

fn import_settings(db: &Connection, dry_run: bool) -> Result<u64> {
    let schema = "legacy_scheduler";
    if columns(db, schema, "settings")?
        .into_iter()
        .collect::<BTreeSet<_>>()
        != columns(db, "main", "settings")?.into_iter().collect()
    {
        return Err("unsupported legacy settings columns".into());
    }
    let mut select =
        db.prepare("SELECT key, value_json, updated_at FROM legacy_scheduler.settings")?;
    let mut insert =
        db.prepare("INSERT INTO settings (key, value_json, updated_at) VALUES (?1, ?2, ?3)")?;
    let mut rows = select.query([])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        if key.eq_ignore_ascii_case("api_key") {
            continue;
        }
        let raw: String = row.get(1)?;
        let mut value: serde_json::Value =
            serde_json::from_str(&raw).map_err(|_| "invalid JSON in legacy settings")?;
        let sanitized = if strip_api_keys(&mut value) {
            serde_json::to_string(&value)?
        } else {
            raw
        };
        if !dry_run {
            insert.execute(params![key, sanitized, row.get::<_, String>(2)?])?;
        }
        count += 1;
    }
    if !dry_run {
        verify_count(db, "settings", count)?;
    }
    Ok(count)
}

fn strip_api_keys(value: &mut serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(entries) => {
            let before = entries.len();
            entries.retain(|key, _| !key.eq_ignore_ascii_case("api_key"));
            let removed = before != entries.len();
            entries
                .values_mut()
                .fold(removed, |changed, value| strip_api_keys(value) | changed)
        }
        serde_json::Value::Array(entries) => entries
            .iter_mut()
            .fold(false, |changed, value| strip_api_keys(value) | changed),
        _ => false,
    }
}

fn import_sequences(db: &Connection, schema: &str) -> Result<()> {
    let has_sequences = db.query_row(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM {schema}.sqlite_schema WHERE name = 'sqlite_sequence')"
        ),
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if has_sequences {
        db.execute(
            &format!(
                "UPDATE main.sqlite_sequence
            SET seq = MAX(seq, COALESCE((SELECT old.seq FROM {schema}.sqlite_sequence AS old
                                        WHERE old.name = main.sqlite_sequence.name), seq))"
            ),
            [],
        )?;
        db.execute(&format!("INSERT INTO main.sqlite_sequence (name, seq)
            SELECT old.name, old.seq FROM {schema}.sqlite_sequence AS old
            WHERE NOT EXISTS (SELECT 1 FROM main.sqlite_sequence WHERE name = old.name)
              AND EXISTS (SELECT 1 FROM {schema}.sqlite_schema WHERE type = 'table' AND name = old.name)"), [])?;
    }
    Ok(())
}

fn count_rows(db: &Connection, schema: &str, table: &str) -> Result<u64> {
    Ok(db.query_row(
        &format!("SELECT COUNT(*) FROM {schema}.{table}"),
        [],
        |row| row.get(0),
    )?)
}

fn verify_count(db: &Connection, table: &str, expected: u64) -> Result<()> {
    let actual = count_rows(db, "main", table)?;
    if expected != actual {
        return Err(
            format!("{table} row count mismatch: expected {expected}, found {actual}").into(),
        );
    }
    Ok(())
}

fn job_assets(
    db: &Connection,
    state: &Path,
    layout: &StorageLayout,
    assets: &mut Assets,
) -> Result<()> {
    let mut query =
        db.prepare("SELECT id, config_toml_path, log_path FROM legacy_scheduler.jobs ORDER BY id")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let config: String = row.get(1)?;
        let log: String = row.get(2)?;
        let target_log = layout.task_log_path(id);
        let managed_config = Path::new("configs").join(format!("job_{id}.toml"));
        let managed_log = Path::new("logs").join(format!("job_{id}.log"));
        let recorded_log = Path::new(&log);
        if !log.is_empty() && !recorded_log.ends_with(&managed_log) {
            return Err(format!("unexpected legacy log path for job {id}: {log}").into());
        }
        if recorded_log.is_absolute() {
            checked_absolute(recorded_log)?;
        }
        let recorded_config = Path::new(&config);
        let original_state = recorded_log.parent().and_then(Path::parent);
        let is_managed_config = config.is_empty()
            || (recorded_config.is_relative() && recorded_config.ends_with(&managed_config))
            || original_state.is_some_and(|old| old.join(&managed_config) == recorded_config);
        let config_source = if is_managed_config {
            checked_absolute(&state.join(managed_config))?
        } else if recorded_config.is_absolute() {
            checked_absolute(recorded_config)?
        } else {
            return Err(
                format!("unexpected relative configuration path for job {id}: {config}").into(),
            );
        };
        let log_source = checked_absolute(&state.join(managed_log))?;
        disjoint(&layout.home_dir, &config_source)?;
        disjoint(&layout.home_dir, &log_source)?;
        if regular_file(&config_source)?.is_some() {
            assets
                .configs
                .insert(id, fs::read_to_string(&config_source)?);
        } else if !config.is_empty() {
            return Err(format!(
                "missing configuration for job {id}: {}",
                config_source.display()
            )
            .into());
        }
        if regular_file(&log_source)?.is_some() {
            assets.add_file(
                log_source,
                target_log.strip_prefix(&layout.home_dir)?.to_path_buf(),
            )?;
        }
    }
    Ok(())
}
