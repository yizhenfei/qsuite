use super::*;
use qsuite_factor::{BuiltinField, Dataset, ExprKind};
use serde::{Deserialize, Serialize};
use std::{cmp::Reverse, collections::VecDeque, fmt, str::FromStr};
controlled_enum!(MiningRunStatus, "lowercase", Running => "running", Completed => "completed", Stopped => "stopped", Failed => "failed");
controlled_enum!(MiningOutcome, "snake_case", ParseError => "parse_error", TypeError => "type_error", ComplexityExceeded => "complexity_exceeded", HashDup => "hash_dup", QualityFailed => "quality_failed", TooCorrelated => "too_correlated", Accepted => "accepted");
controlled_enum!(MiningMessageRole, "lowercase", System => "system", User => "user", Assistant => "assistant");
mining_record! {
    MiningRunRecord, status: MiningRunStatus,
    id: i64, study_id:i64, model: String, endpoint: String, config_hash: String, config_toml: String,
    rounds_completed: usize, total_generated: usize, total_accepted: usize,
    prompt_tokens: u64, completion_tokens: u64, started_at: String, updated_at: String,
}
mining_record! {
    MiningAttemptRecord, outcome: MiningOutcome,
    id: i64, run_id: i64, round_no: usize, candidate_index: usize, factor_id: Option<i64>,
    expr_hash: Option<String>, canonical_hash: Option<String>, hypothesis: Option<String>, raw_expr_toml: String,
    repair_count: usize, diagnostic_json: String, created_at: String,
}
mining_record! {
    MiningMessageRecord, role: MiningMessageRole,
    id: i64, run_id: i64, round_no: usize, seq: usize, content: String,
    reasoning_content: Option<String>, parse_error: Option<String>, prompt_tokens: Option<u64>,
    cached_tokens: Option<u64>, completion_tokens: Option<u64>, llm_ms: Option<u64>, created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectedAvoidEntry {
    pub factor_id: i64,
    pub expr_toml: String,
    pub dup_count: usize,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrowdedFactorEntry {
    pub factor_id: i64,
    pub expr_toml: String,
    pub blocked_count: usize,
}

fn dataset_family(expr_toml: &str) -> usize {
    use Dataset::*;
    let Ok(spec) = FactorSpec::parse_toml(expr_toml) else {
        return 5;
    };
    let mut family = 5;
    let mut pending: Vec<_> = spec.steps.iter().map(|step| &step.expr).collect();
    while let Some(expr) = pending.pop() {
        match &expr.kind {
            ExprKind::Ident(name) => {
                family = family.min(
                    match BuiltinField::from_ident(name).and_then(BuiltinField::dataset) {
                        Some(
                            Forecast | Express | ShareFloat | HolderTrade | Repurchase | PledgeStat
                            | HolderNumber,
                        ) => return 0,
                        Some(MarginTrading) => 1,
                        Some(FinancialReport) => 2,
                        Some(MoneyFlow) => 3,
                        Some(DailyBasic | FundShare) => 4,
                        None => 5,
                    },
                );
            }
            ExprKind::Call { args, .. } => pending.extend(args),
            ExprKind::IntLit(_) | ExprKind::FloatLit(_) => {}
        }
    }
    family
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
    pub canonical_hash: Option<&'a str>,
    pub hypothesis: Option<&'a str>,
    pub raw_expr_toml: &'a str,
    pub repair_count: usize,
    pub outcome: MiningOutcome,
    pub diagnostic_json: &'a str,
}
pub struct CreateMiningMessageInput<'a> {
    pub run_id: i64,
    pub round_no: usize,
    pub seq: usize,
    pub role: MiningMessageRole,
    pub content: &'a str,
    pub reasoning_content: Option<&'a str>,
    pub parse_error: Option<&'a str>,
    pub prompt_tokens: Option<u64>,
    pub cached_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub llm_ms: Option<u64>,
}

impl FactorStore {
    pub fn create_mining_run(&self, input: CreateMiningRunInput<'_>) -> Result<MiningRunRecord> {
        self.create_mining_run_in_study(self.resolve_study(None)?.id, input)
    }
    pub fn create_mining_run_in_study(
        &self,
        study_id: i64,
        input: CreateMiningRunInput<'_>,
    ) -> Result<MiningRunRecord> {
        self.write_tx(|tx| {
            require_phase(&load_study(tx, Some(study_id))?, PhaseKind::FactorMining)?;
            let run=tx.query_row(
                "INSERT INTO mining_runs (model,endpoint,config_hash,config_toml,status,started_at,updated_at,study_id)
                 VALUES (?1,?2,?3,?4,'running',?5,?5,?6) RETURNING *",
                params![input.model, input.endpoint, input.config_hash, input.config_toml, now(),study_id],
                MiningRunRecord::read,
            )?;

            Ok(run)
        })
    }
    pub fn get_mining_run(&self, run_id: i64) -> Result<MiningRunRecord> {
        let missing = || FactorStoreError::NotFound(format!("mining run #{run_id}"));
        let conn = self.open_ro_if_exists()?.ok_or_else(missing)?;
        conn.query_row(
            "SELECT * FROM mining_runs WHERE id=?1",
            [run_id],
            MiningRunRecord::read,
        )
        .optional()?
        .ok_or_else(missing)
    }
    pub fn update_mining_run(&self, input: UpdateMiningRunInput) -> Result<MiningRunRecord> {
        let target = format!("mining run #{}", input.run_id);
        self.require_database(&target)?;
        self.write_tx(|conn| {
            conn.query_row(
                "UPDATE mining_runs SET status=?1, rounds_completed=?2, total_generated=?3,
                 total_accepted=?4, prompt_tokens=?5, completion_tokens=?6, updated_at=?7 WHERE id=?8 RETURNING *",
                params![input.status.to_string(), input.rounds_completed, input.total_generated,
                    input.total_accepted, input.prompt_tokens, input.completion_tokens, now(), input.run_id],
                MiningRunRecord::read,
            ).optional()?.ok_or(FactorStoreError::NotFound(target))
        })
    }
    pub fn record_mining_attempt(
        &self,
        input: CreateMiningAttemptInput<'_>,
    ) -> Result<MiningAttemptRecord> {
        self.require_database(&format!("mining run #{}", input.run_id))?;
        self.write_tx(|conn| Self::record_mining_attempt_in(conn, input))
    }

    pub fn record_mining_attempt_in(
        conn: &Connection,
        input: CreateMiningAttemptInput<'_>,
    ) -> Result<MiningAttemptRecord> {
        Ok(conn.query_row(
            "INSERT INTO mining_attempts (run_id,round_no,candidate_index,factor_id,expr_hash,hypothesis,
             raw_expr_toml,repair_count,outcome,diagnostic_json,created_at,canonical_hash)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) RETURNING *",
            params![input.run_id, input.round_no, input.candidate_index, input.factor_id, input.expr_hash,
                input.hypothesis, input.raw_expr_toml, input.repair_count,
                input.outcome.to_string(), input.diagnostic_json, now(), input.canonical_hash],
            MiningAttemptRecord::read,
        )?)
    }
    pub fn list_mining_attempts(&self, run_id: i64) -> Result<Vec<MiningAttemptRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let sql = "SELECT *
             FROM mining_attempts
             WHERE run_id=?1
             ORDER BY round_no,candidate_index,id";
        let mut stmt = conn.prepare(sql)?;
        Ok(stmt
            .query_map([run_id], MiningAttemptRecord::read)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn list_mining_attempts_from_round(
        &self,
        run_id: i64,
        min_round_no: usize,
    ) -> Result<Vec<MiningAttemptRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let sql = "SELECT *
             FROM mining_attempts
             WHERE run_id=?1 AND round_no >= ?2
             ORDER BY round_no,candidate_index,id";
        let mut stmt = conn.prepare(sql)?;
        Ok(stmt
            .query_map(
                params![run_id, min_round_no as i64],
                MiningAttemptRecord::read,
            )?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn first_mining_opening_prompt(&self, run_id: i64) -> Result<Option<String>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let from_msg: Option<String> = conn
            .query_row(
                "SELECT content FROM mining_messages
                 WHERE run_id=?1 AND round_no=0 AND role='user'
                 ORDER BY seq ASC, id ASC LIMIT 1",
                [run_id],
                |r| r.get(0),
            )
            .optional()?;
        if from_msg.is_some() {
            return Ok(from_msg);
        }
        let from_attempt: Option<String> = conn
            .query_row(
                "SELECT json_extract(diagnostic_json, '$.conversation.opening_prompt')
                 FROM mining_attempts
                 WHERE run_id=?1 AND json_extract(diagnostic_json, '$.conversation.opening_prompt') IS NOT NULL
                 ORDER BY round_no ASC, candidate_index ASC, id ASC LIMIT 1",
                [run_id],
                |r| r.get(0),
            )
            .optional()?;
        Ok(from_attempt)
    }

    pub fn record_mining_message(
        &self,
        input: CreateMiningMessageInput<'_>,
    ) -> Result<MiningMessageRecord> {
        self.require_database(&format!("mining run #{}", input.run_id))?;
        self.write_tx(|conn| {
            Ok(conn.query_row(
                "INSERT INTO mining_messages (run_id,round_no,seq,role,content,reasoning_content,
             parse_error,prompt_tokens,cached_tokens,completion_tokens,llm_ms,created_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) RETURNING *",
                params![
                    input.run_id,
                    input.round_no,
                    input.seq,
                    input.role.to_string(),
                    input.content,
                    input.reasoning_content,
                    input.parse_error,
                    input.prompt_tokens,
                    input.cached_tokens,
                    input.completion_tokens,
                    input.llm_ms,
                    now()
                ],
                MiningMessageRecord::read,
            )?)
        })
    }

    pub fn list_mining_messages(&self, run_id: i64) -> Result<Vec<MiningMessageRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let sql = "SELECT *
             FROM mining_messages
             WHERE run_id=?1
             ORDER BY seq ASC, id ASC";
        let mut stmt = conn.prepare(sql)?;
        Ok(stmt
            .query_map([run_id], MiningMessageRecord::read)?
            .collect::<rusqlite::Result<_>>()?)
    }

    /// Loads only the messages needed to resume a mining run with a bounded feedback window:
    /// round 0 opening prompts, the last `window_rounds` completed rounds, and any incomplete
    /// round (`round_no > rounds_completed`), plus the current maximum sequence number.
    pub fn list_recent_mining_messages_for_resume(
        &self,
        run_id: i64,
        rounds_completed: usize,
        window_rounds: usize,
    ) -> Result<(Vec<MiningMessageRecord>, usize)> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok((Vec::new(), 0));
        };
        let max_seq: i64 = conn.query_row(
            "SELECT coalesce(max(seq), 0) FROM mining_messages WHERE run_id=?1",
            [run_id],
            |r| r.get(0),
        )?;
        let min_completed_round = rounds_completed.saturating_sub(window_rounds) + 1;
        let sql = "SELECT *
             FROM mining_messages
             WHERE run_id=?1
               AND (round_no = 0 OR round_no >= ?2 OR round_no > ?3)
             ORDER BY seq ASC, id ASC";
        let mut stmt = conn.prepare(sql)?;
        let messages = stmt
            .query_map(
                params![run_id, min_completed_round as i64, rounds_completed as i64],
                MiningMessageRecord::read,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok((messages, max_seq.max(0) as usize))
    }

    pub fn list_recent_mining_attempts(
        &self,
        limit_rounds: usize,
    ) -> Result<Vec<MiningAttemptRecord>> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(Vec::new());
        };
        self.list_recent_mining_attempts_in_study(study_id, limit_rounds)
    }
    pub fn list_recent_mining_attempts_in_study(
        &self,
        study_id: i64,
        limit_rounds: usize,
    ) -> Result<Vec<MiningAttemptRecord>> {
        if limit_rounds == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(
            "WITH recent_rounds AS (
                 SELECT run_id, round_no, MAX(ma.id) AS last_id FROM mining_attempts ma JOIN mining_runs mr ON mr.id=ma.run_id WHERE mr.study_id=?2
                 GROUP BY run_id, round_no ORDER BY last_id DESC LIMIT ?1
             )
             SELECT ma.* FROM recent_rounds rr JOIN mining_attempts ma USING (run_id, round_no)
             ORDER BY rr.last_id ASC, ma.candidate_index ASC, ma.id ASC"
        )?;
        let limit = i64::try_from(limit_rounds).unwrap_or(i64::MAX);
        Ok(stmt
            .query_map([limit, study_id], MiningAttemptRecord::read)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn list_crowded_accepted_factors(&self, limit: usize) -> Result<Vec<CrowdedFactorEntry>> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(Vec::new());
        };
        self.list_crowded_accepted_factors_in_study(study_id, limit)
    }
    pub fn list_crowded_accepted_factors_in_study(
        &self,
        study_id: i64,
        limit: usize,
    ) -> Result<Vec<CrowdedFactorEntry>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(
            "SELECT f.id, f.expr_toml, COUNT(ma.id) AS blocked_count
             FROM mining_attempts ma
             JOIN factors f ON f.id = CAST(json_extract(ma.diagnostic_json, '$.detail.conflict_id') AS INTEGER)
             JOIN mining_runs mr ON mr.id=ma.run_id AND mr.study_id=?2
 JOIN study_factors sf ON sf.factor_id=f.id AND sf.study_id=?2
 WHERE ma.outcome='too_correlated' AND sf.status='accepted' AND f.kind='expr'
             GROUP BY f.id
             ORDER BY blocked_count DESC, f.id DESC
             LIMIT ?1"
        )?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let entries = stmt.query_map([limit, study_id], |row| {
            Ok(CrowdedFactorEntry {
                factor_id: row.get(0)?,
                expr_toml: row.get(1)?,
                blocked_count: row.get(2)?,
            })
        })?;
        Ok(entries.collect::<rusqlite::Result<_>>()?)
    }

    pub fn list_frequent_rejected_factors(&self, limit: usize) -> Result<Vec<RejectedAvoidEntry>> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(Vec::new());
        };
        self.list_frequent_rejected_factors_in_study(study_id, limit)
    }
    pub fn list_frequent_rejected_factors_in_study(
        &self,
        study_id: i64,
        limit: usize,
    ) -> Result<Vec<RejectedAvoidEntry>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(
            "WITH duplicates AS (
                SELECT COALESCE(canonical_hash, expr_hash) AS hash, COUNT(*) AS n
                FROM mining_attempts ma JOIN mining_runs mr ON mr.id=ma.run_id WHERE mr.study_id=?1 AND ma.outcome='hash_dup' GROUP BY hash
             ), suppressed AS (
                SELECT MAX(ma.id) AS id FROM mining_attempts ma JOIN mining_runs mr ON mr.id=ma.run_id
                WHERE mr.study_id=?1 AND ma.factor_id IS NULL AND outcome IN ('quality_failed', 'too_correlated')
                GROUP BY COALESCE(canonical_hash, expr_hash, raw_expr_toml)
             )
             SELECT f.id AS id, f.expr_toml,
                    COALESCE(d.n, 0) + COUNT(CASE WHEN ma.outcome='hash_dup'
                        AND (ma.canonical_hash IS NULL OR ma.canonical_hash IS NOT f.canonical_hash)
                        THEN 1 END) AS dup_count,
                    COALESCE(MAX(CASE WHEN ma.outcome IN ('quality_failed', 'too_correlated')
                                      THEN ma.outcome END), 'rejected') AS reason
             FROM factors f JOIN study_factors sf ON sf.factor_id=f.id
             LEFT JOIN mining_attempts ma ON ma.factor_id=f.id AND ma.run_id IN (SELECT id FROM mining_runs WHERE study_id=?1)
             LEFT JOIN duplicates d ON d.hash = f.canonical_hash
             WHERE sf.study_id=?1 AND sf.origin='mined' AND sf.status='rejected'
             GROUP BY f.id
             UNION ALL
             SELECT ma.id, ma.raw_expr_toml, COALESCE(d.n, 0), ma.outcome
             FROM suppressed s JOIN mining_attempts ma ON ma.id=s.id
             LEFT JOIN duplicates d ON d.hash=COALESCE(ma.canonical_hash, ma.expr_hash)
             WHERE NOT EXISTS (SELECT 1 FROM factors f JOIN study_factors sf ON sf.factor_id=f.id AND sf.study_id=?1
                 WHERE f.canonical_hash=COALESCE(ma.canonical_hash, ma.expr_hash)
                    OR (f.canonical_hash IS NULL AND f.expr_hash=COALESCE(ma.canonical_hash, ma.expr_hash)))
             ORDER BY dup_count DESC, id DESC LIMIT ?2"
        )?;
        let fetch_limit = i64::try_from(limit.saturating_mul(8).max(200)).unwrap_or(i64::MAX);
        let entries = stmt.query_map([study_id, fetch_limit], |row| {
            Ok(RejectedAvoidEntry {
                factor_id: row.get(0)?,
                expr_toml: row.get(1)?,
                dup_count: row.get(2)?,
                reason: row.get(3)?,
            })
        })?;
        let mut buckets: [VecDeque<_>; 6] = std::array::from_fn(|_| VecDeque::new());
        for entry in entries {
            let entry = entry?;
            buckets[dataset_family(&entry.expr_toml)].push_back(entry);
        }
        let mut result = Vec::new();
        let mut round = Vec::with_capacity(buckets.len());
        while result.len() < limit {
            round.extend(buckets.iter().enumerate().filter_map(|(i, bucket)| {
                bucket
                    .front()
                    .map(|entry| (Reverse((entry.dup_count, entry.factor_id)), i))
            }));
            if round.is_empty() {
                break;
            }
            round.sort_unstable();
            for (_, i) in round.drain(..).take(limit - result.len()) {
                result.push(buckets[i].pop_front().unwrap());
            }
        }
        Ok(result)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalHistoryEntry {
    pub factor_id: Option<i64>,
    pub status: FactorStatus,
    pub expr_hash: Option<String>,
    pub expr_toml: String,
}

impl FactorStore {
    pub fn lookup_canonical_history(
        &self,
        canonical_hashes: &[&str],
    ) -> Result<std::collections::HashMap<String, Vec<CanonicalHistoryEntry>>> {
        if self.open_ro_if_exists()?.is_none() {
            return Ok(std::collections::HashMap::new());
        }
        self.lookup_canonical_history_in_study(self.resolve_study(None)?.id, canonical_hashes)
    }

    pub fn lookup_canonical_history_in_study(
        &self,
        study_id: i64,
        canonical_hashes: &[&str],
    ) -> Result<std::collections::HashMap<String, Vec<CanonicalHistoryEntry>>> {
        let mut found = std::collections::HashMap::<String, Vec<CanonicalHistoryEntry>>::new();
        if canonical_hashes.is_empty() {
            return Ok(found);
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(found);
        };
        let mut hashes = canonical_hashes.to_vec();
        hashes.sort_unstable();
        hashes.dedup();
        for chunk in hashes.chunks(900) {
            let params = || {
                rusqlite::params_from_iter(
                    std::iter::once(&study_id as &dyn rusqlite::ToSql)
                        .chain(chunk.iter().map(|hash| hash as &dyn rusqlite::ToSql)),
                )
            };
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut stmt = conn.prepare(&format!(
                "SELECT f.canonical_hash, f.id, sf.status, f.expr_hash, f.expr_toml
                 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
                 WHERE sf.study_id=? AND f.kind='expr' AND f.canonical_hash IN ({placeholders})
                 ORDER BY (sf.status='accepted') DESC, (f.source='manual') DESC, f.id ASC"
            ))?;
            let mut rows = stmt.query(params())?;
            while let Some(row) = rows.next()? {
                found
                    .entry(row.get(0)?)
                    .or_default()
                    .push(CanonicalHistoryEntry {
                        factor_id: Some(row.get(1)?),
                        status: parse_stored(row.get(2)?)?,
                        expr_hash: Some(row.get(3)?),
                        expr_toml: row.get(4)?,
                    });
            }
            let mut stmt = conn.prepare(&format!(
                "SELECT ma.canonical_hash, ma.expr_hash, ma.raw_expr_toml FROM mining_attempts ma
                 JOIN mining_runs mr ON mr.id=ma.run_id
                 WHERE mr.study_id=? AND ma.factor_id IS NULL AND ma.outcome IN ('quality_failed','too_correlated')
                 AND ma.canonical_hash IN ({placeholders}) ORDER BY ma.id ASC"
            ))?;
            let mut rows = stmt.query(params())?;
            while let Some(row) = rows.next()? {
                let entries = found.entry(row.get(0)?).or_default();
                let expr_hash = row.get(1)?;
                if !entries.iter().any(|entry| entry.expr_hash == expr_hash) {
                    entries.push(CanonicalHistoryEntry {
                        factor_id: None,
                        status: FactorStatus::Rejected,
                        expr_hash,
                        expr_toml: row.get(2)?,
                    });
                }
            }
        }
        Ok(found)
    }
}
