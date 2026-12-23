use crate::store::Result;
use chrono::{SecondsFormat, Utc};
use rusqlite::{OptionalExtension, Transaction, params};
use std::collections::{BTreeSet, HashSet};

fn has_table(tx: &Transaction<'_>, name: &str) -> Result<bool> {
    Ok(tx
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1")?
        .exists([name])?)
}

fn has_column(tx: &Transaction<'_>, table: &str, col: &str) -> Result<bool> {
    Ok(tx
        .prepare(&format!(
            "SELECT 1 FROM pragma_table_info('{table}') WHERE name=?1"
        ))?
        .exists([col])?)
}

fn has_sqlite_sequence(tx: &Transaction<'_>) -> Result<bool> {
    has_table(tx, "sqlite_sequence")
}

fn bump_sequence(tx: &Transaction<'_>, table: &str, seq: i64) -> Result<()> {
    if !has_sqlite_sequence(tx)? || seq <= 0 {
        return Ok(());
    }
    let updated = tx.execute(
        "UPDATE sqlite_sequence SET seq = MAX(seq, ?2) WHERE name = ?1",
        params![table, seq],
    )?;
    if updated == 0 {
        tx.execute(
            "INSERT INTO sqlite_sequence(name, seq) VALUES(?1, ?2)",
            params![table, seq],
        )?;
    }
    Ok(())
}

fn sync_sequence(tx: &Transaction<'_>, table: &str, pk_col: &str) -> Result<()> {
    if !has_sqlite_sequence(tx)? {
        return Ok(());
    }
    let max_id: i64 = tx.query_row(
        &format!("SELECT COALESCE(MAX({pk_col}), 0) FROM {table}"),
        [],
        |r| r.get(0),
    )?;
    bump_sequence(tx, table, max_id)
}

fn is_gru_run_combine(tx: &Transaction<'_>, run_id: i64, config_toml: &str) -> Result<bool> {
    if let Ok(table) = toml::from_str::<toml::Table>(config_toml)
        && table.get("factor_set_id").is_some_and(|v| match v {
            toml::Value::Integer(id) => *id > 0,
            toml::Value::String(s) => !s.trim().is_empty(),
            _ => false,
        })
    {
        return Ok(true);
    }
    let has_combine_attempt: bool = tx.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM gru_mining_attempts a
            JOIN factor_gru_specs g ON g.factor_id = a.factor_id
            WHERE a.run_id = ?1 AND g.factor_set_id IS NOT NULL
        )",
        [run_id],
        |r| r.get(0),
    )?;
    Ok(has_combine_attempt)
}

fn ensure_fallback_range(tx: &Transaction<'_>, stamp: &str) -> Result<i64> {
    if let Some(id) = tx.query_row("SELECT MIN(id) FROM mining_ranges", [], |r| {
        r.get::<_, Option<i64>>(0)
    })? {
        return Ok(id);
    }
    let start_date: String = tx.query_row(
        "SELECT COALESCE((SELECT MIN(start_date) FROM factor_evals), '1990-01-01')",
        [],
        |r| r.get(0),
    )?;
    let end_date: String = tx.query_row(
        "SELECT COALESCE((SELECT MAX(end_date) FROM factor_evals), ?1)",
        [&start_date],
        |r| r.get(0),
    )?;
    let end_date = if end_date < start_date {
        start_date.clone()
    } else {
        end_date
    };
    tx.execute(
        "INSERT INTO mining_ranges(
            id, market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, status, created_at, updated_at
        ) VALUES(
            1, 'cn_a', '1d', 0.0, 'legacy_baseline_range',
            '系统升级自动派生的存量挖掘基线靶场',
            'all-stock', '000300.SH', 60, 'sector', 'open',
            ?1, ?2, 'archived', ?3, ?3
        )",
        params![start_date, end_date, stamp],
    )?;
    Ok(1)
}

fn unique_range_name(used: &mut HashSet<String>, study_name: &str, study_id: i64) -> String {
    let base = format!("{study_name}_range");
    if used.insert(base.clone()) {
        return base;
    }
    let with_id = format!("{study_name}_range_{study_id}");
    if used.insert(with_id.clone()) {
        return with_id;
    }
    let mut n = 2usize;
    loop {
        let candidate = format!("{study_name}_range_{study_id}_{n}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        n += 1;
    }
}

pub(crate) fn apply(tx: &Transaction<'_>) -> Result<()> {
    let stamp = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
    let gru_pk = if has_column(tx, "gru_mining_runs", "task_id")? {
        "task_id"
    } else {
        "id"
    };

    // 1. 识别所有纯行情 GRU 运行记录（无 factor_set_id）
    let mut pure_gru_runs = BTreeSet::<i64>::new();
    let mut pure_gru_studies = BTreeSet::<i64>::new();
    let mut gru_rows = Vec::<(i64, Option<i64>, Option<i32>, String)>::new();
    {
        let mut stmt = tx.prepare(&format!(
            "SELECT {gru_pk}, study_id, segment_seq, config_toml FROM gru_mining_runs"
        ))?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        for row in rows {
            gru_rows.push(row?);
        }
    }
    for (run_id, study_id, _seg, config_toml) in &gru_rows {
        if !is_gru_run_combine(tx, *run_id, config_toml)? {
            pure_gru_runs.insert(*run_id);
            if let Some(sid) = study_id {
                pure_gru_studies.insert(*sid);
            }
        }
    }

    // 2. 收集需要派生 mining_range 的存量课题 ID
    let mut target_study_ids = pure_gru_studies.clone();
    {
        let mut stmt =
            tx.prepare("SELECT DISTINCT study_id FROM mining_runs WHERE study_id IS NOT NULL")?;
        for id in stmt.query_map([], |r| r.get::<_, i64>(0))? {
            target_study_ids.insert(id?);
        }
    }
    let has_null_mining_run: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM mining_runs WHERE study_id IS NULL)",
        [],
        |r| r.get(0),
    )?;
    let has_null_pure_gru = gru_rows
        .iter()
        .any(|(rid, sid, _, _)| pure_gru_runs.contains(rid) && sid.is_none());
    let mut has_null_job = false;
    if has_table(tx, "jobs")? && has_column(tx, "jobs", "study_id")? {
        let mut stmt =
            tx.prepare("SELECT DISTINCT study_id FROM jobs WHERE study_id IS NOT NULL")?;
        for id in stmt.query_map([], |r| r.get::<_, i64>(0))? {
            target_study_ids.insert(id?);
        }
        has_null_job = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE study_id IS NULL)",
            [],
            |r| r.get(0),
        )?;
    }

    // 若存在无归属的孤儿记录且有课题 1，则优先纳入课题 1 派生靶场
    if (has_null_mining_run || has_null_pure_gru || has_null_job)
        && tx.query_row("SELECT EXISTS(SELECT 1 FROM studies WHERE id=1)", [], |r| {
            r.get::<_, bool>(0)
        })?
    {
        target_study_ids.insert(1);
    }

    // 3. 按 id = study.id 一一派生初始 MiningRange
    struct LegacyStudyRow {
        market: String,
        bar_interval: String,
        fee_bps: f64,
        name: String,
        universe: String,
        benchmark: String,
        min_list_days: i64,
        neutralize: String,
        exec_price: String,
        current_seq: i32,
        status: String,
        created_at: String,
    }
    let mut used_names = HashSet::<String>::new();
    let mut study_mining_seg = Vec::<(i64, i32)>::new();
    for sid in &target_study_ids {
        let study_row: Option<LegacyStudyRow> = tx
            .query_row(
                "SELECT market, bar_interval, fee_bps, name, universe, benchmark,
                        min_list_days, neutralize, exec_price, current_segment_seq,
                        status, created_at
                 FROM studies WHERE id=?1",
                [sid],
                |r| {
                    Ok(LegacyStudyRow {
                        market: r.get(0)?,
                        bar_interval: r.get(1)?,
                        fee_bps: r.get(2)?,
                        name: r.get(3)?,
                        universe: r.get(4)?,
                        benchmark: r.get(5)?,
                        min_list_days: r.get(6)?,
                        neutralize: r.get(7)?,
                        exec_price: r.get(8)?,
                        current_seq: r.get(9)?,
                        status: r.get(10)?,
                        created_at: r.get(11)?,
                    })
                },
            )
            .optional()?;
        let Some(LegacyStudyRow {
            market,
            bar_interval,
            fee_bps,
            name,
            universe,
            benchmark,
            min_list_days,
            neutralize,
            exec_price,
            current_seq,
            status: study_status,
            created_at,
        }) = study_row
        else {
            continue;
        };
        let seg_seq: i32 = tx
            .query_row(
                "SELECT COALESCE(
                    (SELECT segment_seq FROM study_phases WHERE study_id=?1 AND phase_kind='factor_mining'),
                    (SELECT MIN(seq) FROM study_segments WHERE study_id=?1),
                    1
                )",
                [sid],
                |r| r.get(0),
            )?;
        study_mining_seg.push((*sid, seg_seq));
        let (start_date, seg_end): (String, Option<String>) = tx
            .query_row(
                "SELECT start_date, end_date FROM study_segments WHERE study_id=?1 AND seq=?2",
                params![sid, seg_seq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .unwrap_or_else(|| ("1990-01-01".to_owned(), None));
        let end_date = match seg_end {
            Some(d) => d,
            None => tx
                .query_row(
                    "SELECT MAX(e.end_date)
                     FROM study_factors sf
                     JOIN factor_evals e ON e.factor_id = sf.factor_id
                     WHERE sf.study_id = ?1",
                    [sid],
                    |r| r.get::<_, Option<String>>(0),
                )?
                .unwrap_or_else(|| start_date.clone()),
        };
        let end_date = if end_date < start_date {
            start_date.clone()
        } else {
            end_date
        };
        let range_status = if study_status == "active" && current_seq == seg_seq {
            "active"
        } else {
            "archived"
        };
        let range_name = unique_range_name(&mut used_names, &name, *sid);
        let description = format!("由存量课题「{name}」迁移派生的全局挖掘靶场");
        tx.execute(
            "INSERT INTO mining_ranges(
                id, market, bar_interval, fee_bps, name, description,
                universe, benchmark, min_list_days, neutralize, exec_price,
                start_date, end_date, status, created_at, updated_at
            ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
            params![
                sid,
                market,
                bar_interval,
                fee_bps,
                range_name,
                description,
                universe,
                benchmark,
                min_list_days,
                neutralize,
                exec_price,
                start_date,
                end_date,
                range_status,
                created_at,
                stamp,
            ],
        )?;
    }

    let fallback_range_id = if has_null_mining_run || has_null_pure_gru || has_null_job {
        Some(ensure_fallback_range(tx, &stamp)?)
    } else {
        tx.query_row("SELECT MIN(id) FROM mining_ranges", [], |r| {
            r.get::<_, Option<i64>>(0)
        })?
    };
    sync_sequence(tx, "mining_ranges", "id")?;

    // 4. 重建 mining_runs（study_id -> mining_range_id NOT NULL）
    let saved_mr_seq: i64 = if has_sqlite_sequence(tx)? {
        tx.query_row(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='mining_runs'), 0)",
            [],
            |r| r.get(0),
        )?
    } else {
        0
    };
    let mr_fallback = fallback_range_id.unwrap_or(1);
    tx.execute_batch(
        "CREATE TABLE mining_runs_new (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            mining_range_id   INTEGER NOT NULL REFERENCES mining_ranges(id),
            model             TEXT NOT NULL,
            endpoint          TEXT NOT NULL,
            config_hash       TEXT NOT NULL,
            config_toml       TEXT NOT NULL,
            status            TEXT NOT NULL CHECK (status IN ('running', 'completed', 'stopped', 'failed')),
            rounds_completed  INTEGER NOT NULL DEFAULT 0,
            total_generated   INTEGER NOT NULL DEFAULT 0,
            total_accepted    INTEGER NOT NULL DEFAULT 0,
            prompt_tokens     INTEGER NOT NULL DEFAULT 0,
            completion_tokens INTEGER NOT NULL DEFAULT 0,
            started_at        TEXT NOT NULL,
            updated_at        TEXT NOT NULL
        );",
    )?;
    tx.execute(
        "INSERT INTO mining_runs_new(
            id, mining_range_id, model, endpoint, config_hash, config_toml,
            status, rounds_completed, total_generated, total_accepted,
            prompt_tokens, completion_tokens, started_at, updated_at
        )
        SELECT id,
               COALESCE((SELECT mr.id FROM mining_ranges mr WHERE mr.id = study_id), ?1),
               model, endpoint, config_hash, config_toml,
               status, rounds_completed, total_generated, total_accepted,
               prompt_tokens, completion_tokens, started_at, updated_at
        FROM mining_runs",
        [mr_fallback],
    )?;
    tx.execute_batch(
        "DROP VIEW IF EXISTS accepted_attempt_fitness;
         DROP TABLE mining_runs;
         ALTER TABLE mining_runs_new RENAME TO mining_runs;
         CREATE INDEX idx_mining_runs_range ON mining_runs(mining_range_id, id DESC);",
    )?;
    bump_sequence(tx, "mining_runs", saved_mr_seq)?;
    sync_sequence(tx, "mining_runs", "id")?;

    // 5. 重建 gru_mining_runs（#82 收敛后无生命周期列、无旧触发器，新增双轨互斥 CHECK）
    let has_status_col = has_column(tx, "gru_mining_runs", "status")?;
    let saved_gru_seq: i64 = if gru_pk == "id" && has_sqlite_sequence(tx)? {
        tx.query_row(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='gru_mining_runs'), 0)",
            [],
            |r| r.get(0),
        )?
    } else {
        0
    };
    let pk_ddl = if gru_pk == "task_id" {
        "task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id)"
    } else {
        "id INTEGER PRIMARY KEY AUTOINCREMENT"
    };
    let (extra_cols_ddl, extra_cols_ins, extra_cols_sel) = if has_status_col {
        (
            ",status TEXT NOT NULL CHECK (status IN ('queued','running','completed','stopped','cancelled','failed')),trials_completed INTEGER NOT NULL DEFAULT 0,error_message TEXT,started_at TEXT NOT NULL,updated_at TEXT NOT NULL,finished_at TEXT",
            ", status, trials_completed, error_message, started_at, updated_at, finished_at",
            ", status, trials_completed, error_message, started_at, updated_at, finished_at",
        )
    } else {
        ("", "", "")
    };
    tx.execute_batch(&format!(
        "CREATE TABLE gru_mining_runs_new (
            {pk_ddl},
            mining_range_id  INTEGER REFERENCES mining_ranges(id) ON DELETE CASCADE,
            study_id         INTEGER REFERENCES studies(id) ON DELETE CASCADE,
            segment_seq      INTEGER,
            config_hash      TEXT NOT NULL,
            config_toml      TEXT NOT NULL,
            trials_total     INTEGER NOT NULL DEFAULT 0,
            total_accepted   INTEGER NOT NULL DEFAULT 0
            {extra_cols_ddl},
            CHECK (
                (mining_range_id IS NOT NULL AND study_id IS NULL AND segment_seq IS NULL)
                OR (mining_range_id IS NULL AND study_id IS NOT NULL AND segment_seq IS NOT NULL)
            )
        );"
    ))?;
    let mut insert_gru = tx.prepare(&format!(
        "INSERT INTO gru_mining_runs_new(
            {gru_pk}, mining_range_id, study_id, segment_seq, config_hash, config_toml,
            trials_total, total_accepted{extra_cols_ins}
        )
        SELECT {gru_pk}, ?2, ?3, ?4, config_hash, config_toml,
               trials_total, total_accepted{extra_cols_sel}
        FROM gru_mining_runs WHERE {gru_pk} = ?1"
    ))?;
    for (run_id, study_id, segment_seq, _) in &gru_rows {
        if pure_gru_runs.contains(run_id) {
            let rid = study_id.or(fallback_range_id).unwrap_or(1);
            insert_gru.execute(params![
                run_id,
                Some(rid),
                Option::<i64>::None,
                Option::<i32>::None
            ])?;
        } else {
            let sid = study_id.ok_or_else(|| {
                crate::FactorServiceError::Storage(format!(
                    "combine GRU run #{run_id} is missing study_id"
                ))
            })?;
            let seq = segment_seq.unwrap_or(1);
            insert_gru.execute(params![run_id, Option::<i64>::None, Some(sid), Some(seq)])?;
        }
    }
    drop(insert_gru);
    tx.execute_batch(&format!(
        "DROP TRIGGER IF EXISTS init_gru_mining_runs_task;
         DROP TRIGGER IF EXISTS sync_gru_mining_runs_task;
         DROP TRIGGER IF EXISTS sync_task_gru_mining_runs;
         DROP TABLE gru_mining_runs;
         ALTER TABLE gru_mining_runs_new RENAME TO gru_mining_runs;
         CREATE INDEX idx_gru_mining_runs_range ON gru_mining_runs(mining_range_id, {gru_pk} DESC);
         CREATE INDEX idx_gru_mining_runs_study ON gru_mining_runs(study_id, {gru_pk} DESC);"
    ))?;
    if gru_pk == "id" {
        bump_sequence(tx, "gru_mining_runs", saved_gru_seq)?;
        sync_sequence(tx, "gru_mining_runs", "id")?;
    } else if has_table(tx, "tasks")? {
        tx.execute_batch(
            "UPDATE tasks SET study_id = NULL
             WHERE kind = 'gru'
               AND task_id IN (SELECT task_id FROM gru_mining_runs WHERE mining_range_id IS NOT NULL);",
        )?;
        if has_table(tx, "task_checkpoints")? {
            tx.execute_batch(
                "UPDATE task_checkpoints
                 SET cursor_json = json_set(
                     cursor_json,
                     '$.mining_range_id',
                     (SELECT mining_range_id FROM gru_mining_runs g WHERE g.task_id = task_checkpoints.task_id)
                 )
                 WHERE task_id IN (SELECT task_id FROM gru_mining_runs)
                   AND json_extract(cursor_json, '$.mining_range_id') IS NULL;",
            )?;
        }
    }

    // 6. 无损复制靶场排斥圈与避坑记忆（原 study_factors / study_segment_evals 保持 100% 不变）
    for (sid, seg_seq) in &study_mining_seg {
        tx.execute(
            "INSERT OR IGNORE INTO mining_range_factors(
                range_id, factor_id, eval_id, status, status_note, origin, added_at, updated_at
            )
            SELECT ?1, sf.factor_id,
                   COALESCE(
                       (SELECT se.eval_id FROM study_segment_evals se
                        WHERE se.study_id = ?1 AND se.factor_id = sf.factor_id AND se.segment_seq = ?2),
                       (SELECT e.id FROM factor_evals e
                        WHERE e.factor_id = sf.factor_id
                        ORDER BY (e.universe = (SELECT universe FROM mining_ranges WHERE id = ?1)) DESC,
                                 e.evaluated_at DESC, e.id DESC
                        LIMIT 1)
                   ) AS eval_id,
                   sf.status, sf.status_note,
                   CASE WHEN f.kind = 'gru' THEN 'gru'
                        WHEN f.source = 'manual' THEN 'manual'
                        ELSE 'llm' END,
                   sf.added_at, sf.updated_at
            FROM study_factors sf
            JOIN factors f ON f.id = sf.factor_id
            WHERE sf.study_id = ?1
              AND sf.status IN ('accepted', 'rejected')
              AND f.kind IN ('expr', 'gru')
              AND COALESCE(
                  (SELECT se.eval_id FROM study_segment_evals se
                   WHERE se.study_id = ?1 AND se.factor_id = sf.factor_id AND se.segment_seq = ?2),
                  (SELECT e.id FROM factor_evals e
                   WHERE e.factor_id = sf.factor_id
                   ORDER BY (e.universe = (SELECT universe FROM mining_ranges WHERE id = ?1)) DESC,
                            e.evaluated_at DESC, e.id DESC
                   LIMIT 1)
              ) IS NOT NULL",
            params![sid, seg_seq],
        )?;
    }

    // 7. 回填 factors.discovery_end_date（manual 保持 NULL；llm/gru 取 MIN(range.end_date)，孤儿取 MIN(eval.end_date)）
    tx.execute_batch(&format!(
        "DROP TABLE IF EXISTS temp._v23_range_discovery;
         CREATE TEMP TABLE _v23_range_discovery (
             factor_id    INTEGER PRIMARY KEY,
             min_end_date TEXT NOT NULL
         );
         INSERT INTO _v23_range_discovery(factor_id, min_end_date)
         SELECT factor_id, MIN(d)
         FROM (
             SELECT rf.factor_id AS factor_id, mr.end_date AS d
             FROM mining_range_factors rf
             JOIN mining_ranges mr ON mr.id = rf.range_id
             UNION ALL
             SELECT ma.factor_id AS factor_id, mr.end_date AS d
             FROM mining_attempts ma
             JOIN mining_runs r ON r.id = ma.run_id
             JOIN mining_ranges mr ON mr.id = r.mining_range_id
             WHERE ma.factor_id IS NOT NULL
             UNION ALL
             SELECT ga.factor_id AS factor_id, mr.end_date AS d
             FROM gru_mining_attempts ga
             JOIN gru_mining_runs gr ON gr.{gru_pk} = ga.run_id
             JOIN mining_ranges mr ON mr.id = gr.mining_range_id
             WHERE ga.factor_id IS NOT NULL AND gr.mining_range_id IS NOT NULL
         )
         GROUP BY factor_id;
         UPDATE factors
         SET discovery_end_date = COALESCE(
             (SELECT d.min_end_date FROM _v23_range_discovery d WHERE d.factor_id = factors.id),
             (SELECT MIN(e.end_date) FROM factor_evals e WHERE e.factor_id = factors.id)
         )
         WHERE source IN ('llm', 'gru');
         DROP TABLE temp._v23_range_discovery;"
    ))?;

    // 8. 重建 study_template_phases 与 study_phases（'factor_mining' -> 'factor_screening'）
    tx.execute_batch(
        "CREATE TABLE study_template_phases_new (
            template_id INTEGER NOT NULL REFERENCES study_templates(id) ON DELETE CASCADE,
            phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                            'factor_screening', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                        )),
            segment_seq INTEGER NOT NULL,
            PRIMARY KEY (template_id, phase_kind),
            FOREIGN KEY (template_id, segment_seq) REFERENCES study_template_segments(template_id, seq) ON DELETE CASCADE
        );
        INSERT INTO study_template_phases_new(template_id, phase_kind, segment_seq)
        SELECT template_id,
               CASE WHEN phase_kind = 'factor_mining' THEN 'factor_screening' ELSE phase_kind END,
               segment_seq
        FROM study_template_phases;
        DROP TABLE study_template_phases;
        ALTER TABLE study_template_phases_new RENAME TO study_template_phases;

        CREATE TABLE study_phases_new (
            study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
            phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                            'factor_screening', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                        )),
            segment_seq INTEGER NOT NULL,
            PRIMARY KEY (study_id, phase_kind),
            FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
        );
        INSERT INTO study_phases_new(study_id, phase_kind, segment_seq)
        SELECT study_id,
               CASE WHEN phase_kind = 'factor_mining' THEN 'factor_screening' ELSE phase_kind END,
               segment_seq
        FROM study_phases;
        DROP TABLE study_phases;
        ALTER TABLE study_phases_new RENAME TO study_phases;

        UPDATE study_template_segments
        SET name = '因子筛选段'
        WHERE name = '因子训练段';

        UPDATE study_templates
        SET name = replace(name, '挖掘与合成回测隔离', '筛选与合成回测隔离'),
            description = replace(replace(description, '挖掘、合成与策略回测', '筛选、合成与策略回测'), '因子挖掘独立使用首段', '因子筛选独立使用首段');"
    )?;

    // 9. 升级 study_factor_eval_tasks -> factor_eval_tasks（支持双轨互斥）
    if has_table(tx, "tasks")? {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS factor_eval_tasks (
                task_id             INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
                mining_range_id     INTEGER REFERENCES mining_ranges(id) ON DELETE CASCADE,
                study_id            INTEGER REFERENCES studies(id) ON DELETE CASCADE,
                segment_seq         INTEGER,
                factor_id           INTEGER REFERENCES factors(id) ON DELETE SET NULL,
                target_kind         TEXT    NOT NULL CHECK (target_kind IN ('expr', 'lgbm', 'gru')),
                request_json        TEXT    NOT NULL,
                result_summary_json TEXT,
                created_at          TEXT    NOT NULL,
                updated_at          TEXT    NOT NULL,
                CHECK (
                    (mining_range_id IS NOT NULL AND study_id IS NULL AND segment_seq IS NULL)
                    OR (mining_range_id IS NULL AND study_id IS NOT NULL AND segment_seq IS NOT NULL)
                )
            );
            CREATE INDEX IF NOT EXISTS idx_factor_eval_tasks_range
                ON factor_eval_tasks(mining_range_id, task_id DESC);
            CREATE INDEX IF NOT EXISTS idx_factor_eval_tasks_study
                ON factor_eval_tasks(study_id, segment_seq, task_id DESC);",
        )?;
        if has_table(tx, "study_factor_eval_tasks")? {
            let summary_expr = if has_column(tx, "study_factor_eval_tasks", "result_summary_json")?
            {
                "result_summary_json"
            } else {
                "NULL"
            };
            tx.execute_batch(&format!(
                "INSERT OR IGNORE INTO factor_eval_tasks(
                    task_id, mining_range_id, study_id, segment_seq, factor_id,
                    target_kind, request_json, result_summary_json, created_at, updated_at
                )
                SELECT task_id, NULL, study_id, segment_seq,
                       CASE WHEN factor_id IS NOT NULL AND EXISTS (SELECT 1 FROM factors WHERE id = factor_id)
                            THEN factor_id ELSE NULL END,
                       target_kind, request_json, {summary_expr}, created_at, updated_at
                FROM study_factor_eval_tasks;
                DROP TABLE study_factor_eval_tasks;"
            ))?;
        }
    }

    Ok(())
}
