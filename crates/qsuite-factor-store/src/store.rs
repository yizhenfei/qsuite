use crate::*;
use chrono::{DateTime, NaiveDate, Utc};
use qsuite_factor::{FactorSpec, check_factor};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

mod eval;
mod fingerprint;
pub(crate) mod mining;

#[derive(Debug, Clone)]
pub struct FactorStore {
    path: PathBuf,
}

type Result<T> = std::result::Result<T, FactorStoreError>;
const TIMESTAMP_FORMAT: &str = "%Y-%m-%dT%H:%M:%SZ";

fn now() -> String {
    Utc::now().format(TIMESTAMP_FORMAT).to_string()
}
fn normalize_since(since: &str) -> Result<String> {
    const DATE_FORMAT: &str = "%Y-%m-%d";
    let timestamp = if since.len() == 10 {
        NaiveDate::parse_from_str(since, DATE_FORMAT)
            .ok()
            .filter(|date| date.format(DATE_FORMAT).to_string() == since)
            .and_then(|date| date.and_hms_opt(0, 0, 0))
            .map(|date| date.and_utc())
    } else {
        DateTime::parse_from_rfc3339(since)
            .ok()
            .map(|date| date.to_utc())
    };
    timestamp
        .map(|date| date.format(TIMESTAMP_FORMAT).to_string())
        .ok_or_else(|| {
            FactorStoreError::InvalidInput(format!(
                "invalid since {since:?} (expected YYYY-MM-DD or RFC3339)"
            ))
        })
}
fn version(conn: &Connection) -> Result<i32> {
    let found = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if !(0..=MAX_COMPAT_DB_VERSION).contains(&found) {
        return Err(FactorStoreError::UnsupportedVersion {
            found,
            supported: MAX_COMPAT_DB_VERSION,
        });
    }
    Ok(found)
}
fn has_benchmark_column(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('factor_evals') WHERE name='benchmark')",
        [],
        |row| row.get(0),
    )
}
fn resolve(conn: &Connection, raw: &str) -> Result<i64> {
    let id = match TargetRef::parse(raw)? {
        TargetRef::Id(id) => {
            conn.query_row("SELECT id FROM factors WHERE id=?1", [id], |r| r.get(0))
        }
        TargetRef::Name(name) => {
            conn.query_row("SELECT id FROM factors WHERE name=?1", [name], |r| r.get(0))
        }
    };
    id.optional()?
        .ok_or_else(|| FactorStoreError::NotFound(raw.into()))
}
fn record(conn: &Connection, id: i64) -> Result<FactorRecord> {
    let mut stmt = conn.prepare_cached("SELECT * FROM factors WHERE id=?1")?;
    let mut rows = stmt.query([id])?;
    let r = rows
        .next()?
        .ok_or_else(|| FactorStoreError::NotFound(id.to_string()))?;
    let mut parents = conn.prepare_cached(
        "SELECT parent_id FROM factor_parents WHERE child_id=?1 ORDER BY parent_id",
    )?;
    Ok(FactorRecord {
        id,
        name: r.get("name")?,
        description: r.get("description")?,
        expr_toml: r.get("expr_toml")?,
        expr_hash: r.get("expr_hash")?,
        status: parse_stored(r.get("status")?)?,
        status_note: r.get("status_note")?,
        source: parse_stored(r.get("source")?)?,
        created_at: r.get("created_at")?,
        updated_at: r.get("updated_at")?,
        parent_ids: parents
            .query_map([id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?,
    })
}
fn parse_stored<T: std::str::FromStr>(value: String) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    value
        .parse::<T>()
        .map_err(|e| FactorStoreError::Storage(e.to_string()))
}
fn check_name(conn: &Connection, name: Option<&str>, skip: i64) -> Result<()> {
    if let Some(name) = name
        && let Some(existing_id) = conn
            .query_row(
                "SELECT id FROM factors WHERE name=?1 AND id!=?2",
                params![name, skip],
                |r| r.get(0),
            )
            .optional()?
    {
        return Err(FactorStoreError::DuplicateName {
            existing_id,
            name: name.into(),
        });
    }
    Ok(())
}
impl FactorStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    fn open_rw(&self) -> Result<Connection> {
        if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(&self.path)?;
        conn.execute_batch(
            "PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON; PRAGMA journal_mode=WAL;",
        )?;
        if version(&conn)? < CURRENT_DB_VERSION || !has_benchmark_column(&conn)? {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let v = version(&tx)?;
            if v == 0 {
                tx.execute_batch(include_str!("schema.sql"))?;
            }
            if v < CURRENT_DB_VERSION {
                tx.execute_batch(include_str!("schema_v2.sql"))?;
                tx.execute_batch(include_str!("schema_v3.sql"))?;
                tx.pragma_update(None, "user_version", CURRENT_DB_VERSION)?;
            }
            if !has_benchmark_column(&tx)? {
                tx.execute(
                    "ALTER TABLE factor_evals ADD COLUMN benchmark TEXT NOT NULL DEFAULT '000300.SH'",
                    [],
                )?;
            }
            tx.commit()?;
        }
        Ok(conn)
    }
    fn open_ro_if_exists(&self) -> Result<Option<Connection>> {
        if !self.path.try_exists()? {
            return Ok(None);
        }
        let conn = Connection::open_with_flags(&self.path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.execute_batch("PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;")?;
        Ok((version(&conn)? != 0).then_some(conn))
    }
    fn existing_rw(&self, target: &str) -> Result<Connection> {
        if !self.path.try_exists()? {
            return Err(FactorStoreError::NotFound(target.into()));
        }
        self.open_rw()
    }
    pub fn create_factor(&self, input: CreateFactorInput<'_>) -> Result<FactorRecord> {
        let spec = FactorSpec::parse_toml(input.expr_toml).map_err(FactorStoreError::Factor)?;
        let checked = check_factor(&spec).map_err(FactorStoreError::Factor)?;
        if let Some(name) = input.name {
            validate_factor_name(name)?;
        }
        let mut conn = self.open_rw()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let hash = checked.expr_hash;
        if let Some(existing_id) = tx
            .query_row("SELECT id FROM factors WHERE expr_hash=?1", [&hash], |r| {
                r.get(0)
            })
            .optional()?
        {
            return Err(FactorStoreError::DuplicateExprHash {
                existing_id,
                expr_hash: hash,
            });
        }
        check_name(&tx, input.name, 0)?;
        let parents = input
            .parents
            .iter()
            .map(|p| resolve(&tx, p))
            .collect::<Result<BTreeSet<_>>>()?;
        tx.execute("INSERT INTO factors (name,description,expr_toml,expr_hash,status,source,created_at,updated_at)
                    VALUES (?1,?2,?3,?4,'draft',?5,?6,?6)",
                    params![input.name,input.description,input.expr_toml,hash,input.source.to_string(),now()])?;
        let id = tx.last_insert_rowid();
        for parent in parents {
            tx.execute(
                "INSERT INTO factor_parents(child_id,parent_id) VALUES (?1,?2)",
                [id, parent],
            )?;
        }
        let factor = record(&tx, id)?;
        tx.commit()?;
        Ok(factor)
    }
    pub fn get_factor(&self, target: &str) -> Result<FactorRecord> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::NotFound(target.into()))?;
        let tx = conn.transaction()?;
        record(&tx, resolve(&tx, target)?)
    }
    pub fn update_factor_status(&self, input: UpdateStatusInput<'_>) -> Result<FactorRecord> {
        if let Some(name) = input.name {
            validate_factor_name(name)?;
        }
        let mut conn = self.existing_rw(input.target)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = resolve(&tx, input.target)?;
        let status = input.new_status.to_string();
        if matches!(
            input.new_status,
            FactorStatus::Accepted | FactorStatus::Evaluated
        ) && !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM factor_evals WHERE factor_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(FactorStoreError::InvalidStatusTransition(format!(
                "cannot mark factor as '{status}' without at least one evaluation record"
            )));
        }
        check_name(&tx, input.name, id)?;
        tx.execute("UPDATE factors SET status=?1, status_note=coalesce(?2,status_note),
            name=coalesce(?3,name), description=coalesce(?4,description), updated_at=?5 WHERE id=?6",
            params![status,input.status_note,input.name,input.description,now(),id])?;
        let factor = record(&tx, id)?;
        tx.commit()?;
        Ok(factor)
    }
}
