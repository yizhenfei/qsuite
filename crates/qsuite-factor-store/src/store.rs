use crate::*;
use chrono::{DateTime, NaiveDate, Utc};
use qsuite_factor::{FactorSpec, check_factor};
use qsuite_storage::sqlite::{self, Migration, SqliteConfig};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

mod eval;
mod fingerprint;
mod lgbm;
pub(crate) mod mining;

#[derive(Debug, Clone)]
pub struct FactorStore {
    path: PathBuf,
    config: SqliteConfig,
}

type Result<T> = std::result::Result<T, FactorStoreError>;
const NAMESPACE: &str = "factor";
pub const FACTOR_MIGRATIONS: &[Migration] = &[
    Migration {
        namespace: NAMESPACE,
        version: 1,
        name: "init_factors",
        sql: include_str!("schema.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 2,
        name: "factor_fingerprints",
        sql: include_str!("schema_v2.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 3,
        name: "mining_runs_and_attempts",
        sql: include_str!("schema_v3.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 4,
        name: "mining_messages",
        sql: include_str!("schema_v4.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 5,
        name: "factor_lgbm_specs",
        sql: include_str!("schema_v5.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 6,
        name: "rename_mining_outcomes",
        sql: include_str!("schema_v6.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 7,
        name: "factor_source_model",
        sql: include_str!("schema_v7.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 8,
        name: "factor_canonical_hashes",
        sql: include_str!("schema_v8.sql"),
    },
];

fn needs_backfill(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM factors WHERE kind = 'expr' AND canonical_hash IS NULL)
         OR EXISTS(SELECT 1 FROM mining_attempts WHERE expr_hash IS NOT NULL AND canonical_hash IS NULL)",
        [], |row| row.get(0),
    )?)
}

pub fn migrate_factor_schema(conn: &mut Connection) -> Result<()> {
    sqlite::migrate(conn, NAMESPACE, FACTOR_MIGRATIONS)?;
    if !needs_backfill(conn)? {
        return Ok(());
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    for (table, column, predicate) in [
        ("factors", "expr_toml", "kind = 'expr'"),
        ("mining_attempts", "raw_expr_toml", "expr_hash IS NOT NULL"),
    ] {
        let mut select = tx.prepare(&format!(
            "SELECT id, {column}, expr_hash FROM {table} WHERE {predicate} AND canonical_hash IS NULL
             AND id > ?1 ORDER BY id LIMIT 512"
        ))?;
        let mut update =
            tx.prepare(&format!("UPDATE {table} SET canonical_hash=?1 WHERE id=?2"))?;
        let mut last = i64::MIN;
        loop {
            let rows = select
                .query_map([last], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if rows.is_empty() {
                break;
            }
            for (id, raw, fallback) in rows {
                let hash = FactorSpec::parse_toml(&raw)
                    .and_then(|spec| check_factor(&spec))
                    .map_or(fallback, |checked| checked.canonical_hash);
                update.execute(params![hash, id])?;
                last = id;
            }
        }
    }
    tx.commit()?;
    Ok(())
}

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
    let parent_ids = parents
        .query_map([id], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    record_from_row(r, parent_ids)
}

fn record_from_row(r: &rusqlite::Row<'_>, parent_ids: Vec<i64>) -> Result<FactorRecord> {
    Ok(FactorRecord {
        id: r.get("id")?,
        kind: parse_stored(r.get("kind")?)?,
        name: r.get("name")?,
        description: r.get("description")?,
        expr_toml: r.get("expr_toml")?,
        expr_hash: r.get("expr_hash")?,
        canonical_hash: r.get("canonical_hash")?,
        status: parse_stored(r.get("status")?)?,
        status_note: r.get("status_note")?,
        source: parse_stored(r.get("source")?)?,
        source_model: r.get("source_model")?,
        created_at: r.get("created_at")?,
        updated_at: r.get("updated_at")?,
        parent_ids,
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
fn check_hash(conn: &Connection, hash: &str) -> Result<()> {
    if let Some(existing_id) = conn
        .query_row("SELECT id FROM factors WHERE expr_hash=?1", [hash], |r| {
            r.get(0)
        })
        .optional()?
    {
        return Err(FactorStoreError::DuplicateExprHash {
            existing_id,
            expr_hash: hash.into(),
        });
    }
    Ok(())
}
impl FactorStore {
    pub fn lookup_factor_hashes(
        &self,
        hashes: &[&str],
    ) -> Result<std::collections::HashMap<String, (i64, FactorStatus)>> {
        let mut found = std::collections::HashMap::new();
        if hashes.is_empty() {
            return Ok(found);
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(found);
        };
        for chunk in hashes.chunks(900) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut stmt = conn.prepare(&format!(
                "SELECT expr_hash,id,status FROM factors WHERE expr_hash IN ({placeholders})"
            ))?;
            let mut rows = stmt.query(rusqlite::params_from_iter(chunk))?;
            while let Some(row) = rows.next()? {
                found.insert(row.get(0)?, (row.get(1)?, parse_stored(row.get(2)?)?));
            }
        }
        Ok(found)
    }
    pub fn list_accepted_expressions(&self) -> Result<Vec<FactorRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(
            "SELECT f.*,p.parent_id FROM factors f LEFT JOIN factor_parents p ON p.child_id=f.id
            WHERE f.status='accepted' AND f.kind='expr' ORDER BY f.id,p.parent_id",
        )?;
        let mut rows = stmt.query([])?;
        let mut records = Vec::<FactorRecord>::new();
        while let Some(row) = rows.next()? {
            let id: i64 = row.get("id")?;
            if records.last().is_none_or(|r| r.id != id) {
                records.push(record_from_row(row, Vec::new())?);
            }
            if let Some(parent) = row.get::<_, Option<i64>>("parent_id")? {
                records
                    .last_mut()
                    .expect("current record")
                    .parent_ids
                    .push(parent);
            }
        }
        Ok(records)
    }
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::with_config(path, &SqliteConfig::default())
    }

    pub fn with_config(path: impl Into<PathBuf>, config: &SqliteConfig) -> Self {
        Self {
            path: path.into(),
            config: *config,
        }
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    fn open_rw(&self) -> Result<Connection> {
        let mut conn = sqlite::open_read_write(&self.path, &self.config)?;
        migrate_factor_schema(&mut conn)?;
        Ok(conn)
    }

    fn open_ro_if_exists(&self) -> Result<Option<Connection>> {
        if !self.path.try_exists()? {
            return Ok(None);
        }
        let mut conn = sqlite::open_read_only(&self.path, &self.config)?;
        let has_factors: bool = conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'factors')",
            [],
            |row| row.get(0),
        )?;
        match sqlite::validate_migrations(&mut conn, NAMESPACE, FACTOR_MIGRATIONS)? {
            0 if has_factors => Err(FactorStoreError::Storage(
                "factor schema has no migration metadata. Record a migration baseline before reading."
                    .into(),
            )),
            0 => Ok(None),
            version if version == i64::from(CURRENT_DB_VERSION) && !needs_backfill(&conn)? => Ok(Some(conn)),
            _ => {
                drop(conn);
                self.open_rw()?;
                Ok(Some(sqlite::open_read_only(&self.path, &self.config)?))
            }
        }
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
        check_hash(&tx, &hash)?;
        check_name(&tx, input.name, 0)?;
        let parents = input
            .parents
            .iter()
            .map(|p| resolve(&tx, p))
            .collect::<Result<BTreeSet<_>>>()?;
        let source_model = input.source_model.map(str::trim).filter(|s| !s.is_empty());
        tx.execute("INSERT INTO factors (name,description,expr_toml,expr_hash,status,source,source_model,created_at,updated_at,canonical_hash)
                    VALUES (?1,?2,?3,?4,'draft',?5,?6,?7,?7,?8)",
                    params![input.name,input.description,input.expr_toml,hash,input.source.to_string(),source_model,now(),checked.canonical_hash])?;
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
        self.update_factor(UpdateFactorInput {
            target: input.target,
            status: Some(input.new_status),
            name: input.name.map(Some),
            description: input.description.map(Some),
            status_note: input.status_note.map(Some),
        })
    }

    pub fn update_factor(&self, input: UpdateFactorInput<'_>) -> Result<FactorRecord> {
        let mut conn = self.existing_rw(input.target)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = resolve(&tx, input.target)?;
        let existing = record(&tx, id)?;
        let status = input.status.unwrap_or(existing.status).to_string();
        if matches!(
            input.status,
            Some(FactorStatus::Accepted | FactorStatus::Evaluated)
        ) && !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM factor_evals WHERE factor_id=?1)",
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(FactorStoreError::InvalidStatusTransition(format!(
                "cannot mark factor as '{status}' without at least one evaluation record"
            )));
        }
        if let Some(Some(name)) = input.name {
            validate_factor_name(name)?;
            check_name(&tx, Some(name), id)?;
        }
        tx.execute(
            "UPDATE factors SET status=?1, status_note=?2, name=?3, description=?4,
             updated_at=?5 WHERE id=?6",
            params![
                status,
                input.status_note.unwrap_or(existing.status_note.as_deref()),
                input.name.unwrap_or(existing.name.as_deref()),
                input.description.unwrap_or(existing.description.as_deref()),
                now(),
                id,
            ],
        )?;
        let factor = record(&tx, id)?;
        tx.commit()?;
        Ok(factor)
    }
}
