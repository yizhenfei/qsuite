use super::*;
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};
controlled_enum!(MiningRunStatus, "lowercase", Running => "running", Completed => "completed", Stopped => "stopped", Failed => "failed");
controlled_enum!(MiningOutcome, "snake_case", ParseError => "parse_error", TypeError => "type_error", ComplexityExceeded => "complexity_exceeded", HashDup => "hash_dup", Gate1Failed => "gate1_failed", Gate2Dup => "gate2_dup", Accepted => "accepted");
macro_rules! mining_record {
    ($name:ident, $label:ident: $enum:ty, $($field:ident: $ty:ty),+ $(,)?) => {
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        pub struct $name { pub $label: $enum, $(pub $field: $ty),+ }
        impl $name {
            fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
                let index = row.as_ref().column_index(stringify!($label))?;
                let label = row.get::<_, String>(index)?.parse().map_err(|error: FactorStoreError|
                    rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, Box::new(error)))?;
                Ok(Self { $label: label, $($field: row.get(stringify!($field))?),+ })
            }
        }
    };
}
mining_record! {
    MiningRunRecord, status: MiningRunStatus,
    id: i64, model: String, endpoint: String, config_hash: String, config_toml: String,
    rounds_completed: usize, total_generated: usize, total_accepted: usize,
    prompt_tokens: u64, completion_tokens: u64, started_at: String, updated_at: String,
}
mining_record! {
    MiningAttemptRecord, outcome: MiningOutcome,
    id: i64, run_id: i64, round_no: usize, candidate_index: usize, factor_id: Option<i64>,
    expr_hash: Option<String>, hypothesis: Option<String>, raw_expr_toml: String,
    repair_count: usize, diagnostic_json: String, created_at: String,
}
pub struct CreateMiningRunInput<'a> {
    pub model: &'a str,
    pub endpoint: &'a str,
    pub config_hash: &'a str,
    pub config_toml: &'a str,
}
pub struct UpdateMiningRunInput {
    pub run_id: i64,
    pub status: MiningRunStatus,
    pub rounds_completed: usize,
    pub total_generated: usize,
    pub total_accepted: usize,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
}
pub struct CreateMiningAttemptInput<'a> {
    pub run_id: i64,
    pub round_no: usize,
    pub candidate_index: usize,
    pub factor_id: Option<i64>,
    pub expr_hash: Option<&'a str>,
    pub hypothesis: Option<&'a str>,
    pub raw_expr_toml: &'a str,
    pub repair_count: usize,
    pub outcome: MiningOutcome,
    pub diagnostic_json: &'a str,
}

#[rustfmt::skip]
impl FactorStore {
    pub fn create_mining_run(&self, input: CreateMiningRunInput<'_>) -> Result<MiningRunRecord> {
        Ok(self.open_rw()?.query_row(
            "INSERT INTO mining_runs (model,endpoint,config_hash,config_toml,status,started_at,updated_at)
             VALUES (?1,?2,?3,?4,'running',?5,?5) RETURNING *",
            params![input.model, input.endpoint, input.config_hash, input.config_toml, now()],
            MiningRunRecord::read,
        )?)
    }
    pub fn get_mining_run(&self, run_id: i64) -> Result<MiningRunRecord> {
        let missing = || FactorStoreError::NotFound(format!("mining run #{run_id}"));
        let conn = self.open_ro_if_exists()?.ok_or_else(missing)?;
        if version(&conn)? < 3 { return Err(missing()); }
        conn.query_row("SELECT * FROM mining_runs WHERE id=?1", [run_id], MiningRunRecord::read)
            .optional()?.ok_or_else(missing)
    }
    pub fn update_mining_run(&self, input: UpdateMiningRunInput) -> Result<MiningRunRecord> {
        let target = format!("mining run #{}", input.run_id);
        self.existing_rw(&target)?.query_row(
            "UPDATE mining_runs SET status=?1, rounds_completed=?2, total_generated=?3,
             total_accepted=?4, prompt_tokens=?5, completion_tokens=?6, updated_at=?7 WHERE id=?8 RETURNING *",
            params![input.status.to_string(), input.rounds_completed, input.total_generated,
                input.total_accepted, input.prompt_tokens, input.completion_tokens, now(), input.run_id],
            MiningRunRecord::read,
        ).optional()?.ok_or(FactorStoreError::NotFound(target))
    }
    pub fn record_mining_attempt(&self, input: CreateMiningAttemptInput<'_>) -> Result<MiningAttemptRecord> {
        Ok(self.existing_rw(&format!("mining run #{}", input.run_id))?.query_row(
            "INSERT INTO mining_attempts (run_id,round_no,candidate_index,factor_id,expr_hash,hypothesis,
             raw_expr_toml,repair_count,outcome,diagnostic_json,created_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11) RETURNING *",
            params![input.run_id, input.round_no, input.candidate_index, input.factor_id, input.expr_hash,
                input.hypothesis, input.raw_expr_toml, input.repair_count,
                input.outcome.to_string(), input.diagnostic_json, now()],
            MiningAttemptRecord::read,
        )?)
    }
    pub fn list_mining_attempts(&self, run_id: i64) -> Result<Vec<MiningAttemptRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else { return Ok(Vec::new()); };
        if version(&conn)? < 3 { return Ok(Vec::new()); }
        let sql = "SELECT * FROM mining_attempts WHERE run_id=?1 ORDER BY round_no,candidate_index,id";
        let mut stmt = conn.prepare(sql)?;
        Ok(stmt.query_map([run_id], MiningAttemptRecord::read)?.collect::<rusqlite::Result<_>>()?)
    }
}
