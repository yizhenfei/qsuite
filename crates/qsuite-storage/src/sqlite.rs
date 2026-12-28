use std::{
    fmt,
    fs::File,
    io,
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex},
    thread,
    time::{Duration, Instant},
};

use chrono::{SecondsFormat, Utc};
use rusqlite::{Connection, ErrorCode, OpenFlags, Transaction, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::{
    Result, StorageError, StorageSettings,
    error::require_path,
    fs::{ensure_dir, sync_file_for_path},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqliteConfig {
    pub busy_timeout_ms: u64,
    pub cache_size_kb: i64,
}

impl Default for SqliteConfig {
    fn default() -> Self {
        Self {
            busy_timeout_ms: 10_000,
            cache_size_kb: 65_536,
        }
    }
}

impl From<&StorageSettings> for SqliteConfig {
    fn from(settings: &StorageSettings) -> Self {
        Self {
            busy_timeout_ms: settings.sqlite_busy_timeout_ms,
            cache_size_kb: settings.sqlite_cache_size_kb.into(),
        }
    }
}

#[derive(Clone)]
pub struct SqlitePool(Arc<PoolInner>, Option<(i64, i64)>);

struct PoolInner {
    path: PathBuf,
    config: SqliteConfig,
    read_capacity: usize,
    writer: Mutex<Option<Connection>>,
    readers: Mutex<Vec<Connection>>,
    reader_available: Condvar,
}

impl fmt::Debug for SqlitePool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlitePool")
            .field("path", &self.0.path)
            .field("config", &self.0.config)
            .field("read_capacity", &self.0.read_capacity)
            .finish()
    }
}

pub struct PooledReader<'a> {
    pool: &'a PoolInner,
    conn: Option<Connection>,
}

impl Deref for PooledReader<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn.as_ref().expect("checked out reader")
    }
}

impl DerefMut for PooledReader<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        self.conn.as_mut().expect("checked out reader")
    }
}

impl Drop for PooledReader<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool
                .readers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(conn);
            self.pool.reader_available.notify_one();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskWriteFence {
    /// Default mutating fence: only allows `status IN ('running', 'pausing')`, forbidding
    /// cancelling tasks from writing new business artifacts (factors, models, evaluations).
    ActiveMutating,
    /// Controlled finalization/audit fence: allows `status IN ('running', 'pausing', 'cancelling')`
    /// solely for recording already-incurred external side effects (billed LLM response),
    /// accumulating `active_ms`, or cleaning up wave state during shutdown/cancellation.
    FinalizeOrAudit,
}

impl SqlitePool {
    pub fn open(
        path: impl AsRef<Path>,
        cfg: &SqliteConfig,
        read_connections: usize,
    ) -> Result<Self> {
        Self::open_with_init(path, cfg, read_connections, |_| Ok::<_, StorageError>(()))
    }

    pub fn open_with_init<E: From<StorageError>>(
        path: impl AsRef<Path>,
        cfg: &SqliteConfig,
        read_connections: usize,
        init: impl FnOnce(&mut Connection) -> std::result::Result<(), E>,
    ) -> std::result::Result<Self, E> {
        let path = path.as_ref().to_path_buf();
        if path == Path::new(":memory:") {
            return Err(StorageError::io(
                "open SQLite pool",
                &path,
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SQLite pool requires a database file",
                ),
            )
            .into());
        }
        let mut writer = open_read_write(&path, cfg)?;
        init(&mut writer)?;
        let read_capacity = read_connections.max(1);
        let readers = (0..read_capacity)
            .map(|_| open_read_only(&path, cfg))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self(
            Arc::new(PoolInner {
                path,
                config: *cfg,
                read_capacity,
                writer: Mutex::new(Some(writer)),
                readers: Mutex::new(readers),
                reader_available: Condvar::new(),
            }),
            None,
        ))
    }

    /// Opens a read-only pool if and only if the database file already exists.
    /// Never creates a database file or parent directory.
    pub fn open_read_only_if_exists(
        path: impl AsRef<Path>,
        cfg: &SqliteConfig,
        read_connections: usize,
    ) -> Result<Option<Self>> {
        let path = path.as_ref().to_path_buf();
        if !path
            .try_exists()
            .map_err(|e| StorageError::io("stat SQLite database", &path, e))?
        {
            return Ok(None);
        }
        let read_capacity = read_connections.max(1);
        let readers = (0..read_capacity)
            .map(|_| open_read_only(&path, cfg))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(Self(
            Arc::new(PoolInner {
                path,
                config: *cfg,
                read_capacity,
                writer: Mutex::new(None),
                readers: Mutex::new(readers),
                reader_available: Condvar::new(),
            }),
            None,
        )))
    }

    pub fn for_task(&self, id: i64, epoch: i64) -> Self {
        Self(self.0.clone(), Some((id, epoch)))
    }

    pub fn path(&self) -> &Path {
        &self.0.path
    }
    pub fn config(&self) -> &SqliteConfig {
        &self.0.config
    }

    pub fn read(&self) -> PooledReader<'_> {
        let pool = &self.0;
        let mut readers = pool.readers.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(conn) = readers.pop() {
                return PooledReader {
                    pool,
                    conn: Some(conn),
                };
            }
            readers = pool
                .reader_available
                .wait(readers)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    pub fn with_writer<T, E>(
        &self,
        work: impl FnOnce(&mut Connection) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let mut guard = self.0.writer.lock().unwrap_or_else(|e| e.into_inner());
        work(guard.as_mut().expect("writable SQLite pool"))
    }

    pub fn write_tx<T, E: From<rusqlite::Error>>(
        &self,
        work: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        self.write_tx_with_fence(TaskWriteFence::ActiveMutating, work)
    }

    pub fn write_tx_finalizing<T, E: From<rusqlite::Error>>(
        &self,
        work: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        self.write_tx_with_fence(TaskWriteFence::FinalizeOrAudit, work)
    }

    pub fn write_tx_with_fence<T, E: From<rusqlite::Error>>(
        &self,
        fence: TaskWriteFence,
        work: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let mut guard = self.0.writer.lock().unwrap_or_else(|e| e.into_inner());
        let Some(conn) = guard.as_mut() else {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_READONLY),
                Some("SQLite pool is read-only".into()),
            )
            .into());
        };
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some((id, epoch)) = self.1 {
            let sql = match fence {
                TaskWriteFence::ActiveMutating => {
                    "SELECT 1 FROM tasks WHERE task_id=? AND run_epoch=? AND status IN ('running','pausing')"
                }
                TaskWriteFence::FinalizeOrAudit => {
                    "SELECT 1 FROM tasks WHERE task_id=? AND run_epoch=? AND status IN ('running','pausing','cancelling')"
                }
            };
            tx.query_row(sql, [id, epoch], |_| Ok(()))?;
        }
        let out = work(&tx)?;
        tx.commit()?;
        Ok(out)
    }
}

pub fn open_read_write(path: &Path, cfg: &SqliteConfig) -> Result<Connection> {
    if let Some(parent) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        ensure_dir(parent, 0o750)?;
    }
    let conn = open(
        path,
        cfg,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
    )?;
    if path != Path::new(":memory:") {
        enable_wal(&conn, path, Duration::from_millis(cfg.busy_timeout_ms))?;
    }
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    Ok(conn)
}

pub fn open_read_only(path: &Path, cfg: &SqliteConfig) -> Result<Connection> {
    let conn = open(path, cfg, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.pragma_update(None, "query_only", true)?;
    Ok(conn)
}

fn open(path: &Path, cfg: &SqliteConfig, flags: OpenFlags) -> Result<Connection> {
    require_path(path, "SQLite database")?;
    i32::try_from(cfg.busy_timeout_ms)
        .map_err(|_| StorageError::InvalidSqliteConfig("sqlite_busy_timeout_ms"))?;
    let cache_size_kb = i32::try_from(cfg.cache_size_kb)
        .ok()
        .filter(|&kb| kb >= 0)
        .ok_or(StorageError::InvalidSqliteConfig("sqlite_cache_size_kb"))?;
    let conn = Connection::open_with_flags(path, flags)?;
    conn.busy_timeout(Duration::from_millis(cfg.busy_timeout_ms))?;
    conn.pragma_update(None, "foreign_keys", true)?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    conn.pragma_update(None, "cache_size", -cache_size_kb)?;
    Ok(conn)
}

fn enable_wal(conn: &Connection, path: &Path, timeout: Duration) -> Result<()> {
    let start = Instant::now();
    loop {
        let result = conn
            .pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))
            .and_then(|mode| {
                if mode.eq_ignore_ascii_case("wal") {
                    return Ok(mode);
                }
                conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            });
        let retry_error = match result {
            Ok(mode) if mode.eq_ignore_ascii_case("wal") => return Ok(()),
            Ok(mode) => StorageError::JournalMode {
                path: path.to_path_buf(),
                mode,
            },
            Err(error)
                if matches!(
                    error.sqlite_error_code(),
                    Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
                ) =>
            {
                error.into()
            }
            Err(error) => return Err(error.into()),
        };
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return Err(retry_error);
        }
        thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

#[derive(Clone, Copy)]
pub struct Migration {
    pub namespace: &'static str,
    pub version: i64,
    pub name: &'static str,
    pub sql: &'static str,
    pub disable_foreign_keys: bool,
}

const MIGRATION_TABLE: &str = "CREATE TABLE IF NOT EXISTS schema_migrations (
    namespace TEXT NOT NULL,
    version INTEGER NOT NULL,
    name TEXT NOT NULL,
    checksum_sha256 TEXT NOT NULL,
    applied_at TEXT NOT NULL,
    PRIMARY KEY (namespace, version)
)";

fn validate_sequence(namespace: &str, migrations: &[Migration]) -> Result<i64> {
    for (index, migration) in migrations.iter().enumerate() {
        if migration.namespace != namespace {
            return Err(StorageError::MigrationNamespace {
                version: migration.version,
                expected: namespace.into(),
                found: migration.namespace,
            });
        }
        let expected = index as i64 + 1;
        check_sequence(namespace, expected, migration.version)?;
    }
    Ok(migrations.len() as i64)
}

fn check_sequence(namespace: &str, expected: i64, found: i64) -> Result<()> {
    if expected != found {
        return Err(StorageError::MigrationSequence {
            namespace: namespace.into(),
            expected,
            found,
        });
    }
    Ok(())
}

fn check_supported(namespace: &str, found: i64, supported: i64) -> Result<()> {
    if found > supported {
        return Err(StorageError::UnsupportedSchemaVersion {
            namespace: namespace.into(),
            found,
            supported,
        });
    }
    Ok(())
}

fn checksum(migration: &Migration) -> String {
    format!("{:x}", Sha256::digest(migration.sql.as_bytes()))
}

fn applied_version(
    conn: &Connection,
    namespace: &str,
    migrations: &[Migration],
    supported: i64,
) -> Result<i64> {
    let mut stmt = conn.prepare(
        "SELECT version, checksum_sha256 FROM schema_migrations WHERE namespace = ?1 ORDER BY version",
    )?;
    let applied = stmt
        .query_map([namespace], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if let Some((version, _)) = applied.last() {
        check_supported(namespace, *version, supported)?;
    }
    for (index, (version, found)) in applied.iter().enumerate() {
        check_sequence(namespace, index as i64 + 1, *version)?;
        let expected = checksum(&migrations[index]);
        if found != &expected {
            return Err(StorageError::MigrationChecksumMismatch {
                namespace: namespace.into(),
                version: *version,
                expected,
                found: found.clone(),
            });
        }
    }
    Ok(applied.len() as i64)
}

pub fn validate_migrations(
    conn: &mut Connection,
    namespace: &str,
    migrations: &[Migration],
) -> Result<i64> {
    let supported = validate_sequence(namespace, migrations)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
    let tracked = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'schema_migrations')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    let version = if tracked {
        applied_version(&tx, namespace, migrations, supported)?
    } else {
        0
    };
    tx.commit()?;
    Ok(version)
}

pub fn record_migration_in(tx: &Transaction<'_>, migration: &Migration) -> Result<()> {
    record(tx, migration)
}

fn record(tx: &Transaction<'_>, migration: &Migration) -> Result<()> {
    tx.execute(
        "INSERT INTO schema_migrations(namespace, version, name, checksum_sha256, applied_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            migration.namespace,
            migration.version,
            migration.name,
            checksum(migration),
            Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
        ],
    )?;
    Ok(())
}

pub fn migrate(conn: &mut Connection, namespace: &str, migrations: &[Migration]) -> Result<()> {
    migrate_with(conn, namespace, migrations, |_, _| Ok(()))
}

/// Opens a SQLite connection at `path` with `PRAGMA foreign_keys = ON`.
pub fn open_foreign_keys_connection(path: impl AsRef<Path>) -> Result<Connection> {
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "foreign_keys", true)?;
    Ok(conn)
}

/// Opens a SQLite database at `path` (with `foreign_keys = ON`) and applies
/// `namespace` migrations up to `version` (`1..=migrations.len()`).
///
/// Designed for incremental migration tests: open a fixture at version `N`, seed
/// legacy rows, then run the full migrator to test `N -> N + 1` (or `N -> latest`).
/// Reopening a database already at `version` is idempotent; `version <= 0`,
/// `version > migrations.len()`, or downgrading a newer database returns `Err`.
pub fn open_at_version(
    path: impl AsRef<Path>,
    namespace: &str,
    migrations: &[Migration],
    version: i64,
) -> Result<Connection> {
    open_at_version_with(path, namespace, migrations, version, |_, _| {
        Ok::<_, StorageError>(())
    })
}

/// Opens a SQLite database at `path` (with `foreign_keys = ON`) and applies
/// `namespace` migrations up to `version` (`1..=migrations.len()`), invoking
/// `on_apply` for migrations that carry procedural Rust steps.
pub fn open_at_version_with<E: From<StorageError>>(
    path: impl AsRef<Path>,
    namespace: &str,
    migrations: &[Migration],
    version: i64,
    on_apply: impl FnMut(&Transaction<'_>, &Migration) -> std::result::Result<(), E>,
) -> std::result::Result<Connection, E> {
    let supported = validate_sequence(namespace, migrations).map_err(E::from)?;
    if version <= 0 {
        return Err(StorageError::InvalidBaselineVersion {
            namespace: namespace.into(),
            version,
        }
        .into());
    }
    check_supported(namespace, version, supported).map_err(E::from)?;
    let mut conn = open_foreign_keys_connection(path).map_err(E::from)?;
    migrate_with(
        &mut conn,
        namespace,
        &migrations[..version as usize],
        on_apply,
    )?;
    Ok(conn)
}

pub fn migrate_with<E: From<StorageError>>(
    conn: &mut Connection,
    namespace: &str,
    migrations: &[Migration],
    mut on_apply: impl FnMut(&Transaction<'_>, &Migration) -> std::result::Result<(), E>,
) -> std::result::Result<(), E> {
    let supported = validate_sequence(namespace, migrations)?;
    let mut disable_foreign_keys = false;
    loop {
        if disable_foreign_keys {
            conn.pragma_update(None, "foreign_keys", false)
                .map_err(StorageError::from)?;
        }
        let result = (|| -> std::result::Result<Option<bool>, E> {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(StorageError::from)?;
            tx.execute_batch(MIGRATION_TABLE)
                .map_err(StorageError::from)?;
            let applied = applied_version(&tx, namespace, migrations, supported)?;
            if let Some(migration) = migrations.get(applied as usize) {
                if migration.disable_foreign_keys != disable_foreign_keys {
                    return Ok(Some(migration.disable_foreign_keys));
                }
                tx.execute_batch(migration.sql)
                    .map_err(StorageError::from)?;
                on_apply(&tx, migration)?;
                record(&tx, migration)?;
                if disable_foreign_keys {
                    let mut check = tx
                        .prepare("PRAGMA foreign_key_check")
                        .map_err(StorageError::from)?;
                    if check
                        .query([])
                        .map_err(StorageError::from)?
                        .next()
                        .map_err(StorageError::from)?
                        .is_some()
                    {
                        return Err(StorageError::MigrationForeignKeyViolation {
                            namespace: namespace.into(),
                            version: migration.version,
                        }
                        .into());
                    }
                }
            }
            tx.commit().map_err(StorageError::from)?;
            Ok(migrations
                .get(applied as usize + 1)
                .map(|next| next.disable_foreign_keys))
        })();
        if disable_foreign_keys {
            conn.pragma_update(None, "foreign_keys", true)
                .map_err(StorageError::from)?;
        }
        match result? {
            Some(next_mode) => disable_foreign_keys = next_mode,
            None => return Ok(()),
        }
    }
}

pub fn record_baseline(
    conn: &mut Connection,
    namespace: &str,
    migrations: &[Migration],
    version: i64,
) -> Result<()> {
    let supported = validate_sequence(namespace, migrations)?;
    if version < 0 {
        return Err(StorageError::InvalidBaselineVersion {
            namespace: namespace.into(),
            version,
        });
    }
    check_supported(namespace, version, supported)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(MIGRATION_TABLE)?;
    let applied = applied_version(&tx, namespace, migrations, supported)?;
    for migration in &migrations[applied.min(version) as usize..version as usize] {
        record(&tx, migration)?;
    }
    tx.commit()?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointResult {
    pub busy: i64,
    pub log_frames: i64,
    pub checkpointed_frames: i64,
}

pub fn wal_checkpoint_truncate(conn: &Connection) -> Result<CheckpointResult> {
    Ok(
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok(CheckpointResult {
                busy: row.get(0)?,
                log_frames: row.get(1)?,
                checkpointed_frames: row.get(2)?,
            })
        })?,
    )
}

pub fn optimize(conn: &Connection) -> Result<()> {
    conn.execute_batch("PRAGMA optimize")?;
    Ok(())
}

pub fn quick_check(conn: &Connection) -> Result<Vec<String>> {
    let mut stmt = conn.prepare("PRAGMA quick_check")?;
    Ok(stmt
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn vacuum_into(conn: &Connection, destination: &Path) -> Result<()> {
    vacuum_into_with_stage(conn, destination, |_, _| Ok(()))
}

/// Register a private staging file before SQLite starts writing to it.
pub fn vacuum_into_with_stage(
    conn: &Connection,
    destination: &Path,
    register: impl FnOnce(&Path, &File) -> io::Result<()>,
) -> Result<()> {
    require_path(destination, "SQLite backup destination")?;
    if let (Some(source), Ok(target)) = (conn.path(), destination.canonicalize())
        && Path::new(source)
            .canonicalize()
            .is_ok_and(|source| source == target)
    {
        return Err(StorageError::io(
            "replace backup",
            destination,
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "destination is the source database",
            ),
        ));
    }
    let parent = destination
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    #[cfg(unix)]
    let parent_file = File::open(parent)
        .map_err(|error| StorageError::io("open backup directory", parent, error))?;
    let temp = tempfile::Builder::new()
        .prefix(".vacuum.")
        .tempfile_in(parent)
        .map_err(|error| StorageError::io("create temporary backup for", destination, error))?;
    register(temp.path(), temp.as_file())
        .map_err(|error| StorageError::io("register backup stage", destination, error))?;
    let path = temp.path().to_str().ok_or_else(|| {
        StorageError::io(
            "encode temporary backup for",
            destination,
            io::Error::new(io::ErrorKind::InvalidInput, "SQLite path must be UTF-8"),
        )
    })?;
    conn.execute("VACUUM INTO ?1", [path])?;
    sync_file_for_path(temp.as_file(), destination)
        .map_err(|error| StorageError::io("sync temporary backup for", destination, error))?;
    temp.persist(destination)
        .map_err(|error| StorageError::io("replace backup", destination, error.error))?;
    #[cfg(unix)]
    sync_file_for_path(&parent_file, parent)
        .map_err(|error| StorageError::io("sync backup directory", parent, error))?;
    Ok(())
}
