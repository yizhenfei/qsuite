use qsuite_factor_store::{
    CURRENT_DB_VERSION, CreateFactorInput, FactorEvalSummary, FactorSource, FactorStore,
    ListFactorsQuery,
};
use rusqlite::Connection;
use std::path::PathBuf;

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn benchmark_columns(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT count(*) FROM pragma_table_info('factor_evals') WHERE name='benchmark'",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn legacy_v1_evaluations_are_readable_before_and_after_idempotent_migration() {
    let fixture = Fixture(std::env::temp_dir().join(format!(
        "qsuite-factor-store-benchmark-{}",
        std::process::id()
    )));
    std::fs::create_dir(&fixture.0).unwrap();
    let store = FactorStore::new(fixture.0.join("factors.db"));
    let conn = Connection::open(store.path()).unwrap();
    conn.execute_batch(include_str!("../src/schema.sql"))
        .unwrap();
    conn.execute_batch(
        "ALTER TABLE factor_evals DROP COLUMN benchmark;
         PRAGMA user_version=1;
         INSERT INTO factors (id,name,expr_toml,expr_hash,status,source,created_at,updated_at)
         VALUES (1,'legacy','[steps]','expr','evaluated','manual','2025-01-02','2025-01-02');
         INSERT INTO factor_evals (
           factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,
           universe,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,
           param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,
           ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,
           limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,
           suspended_blocked_count,detail_json,evaluated_at
         ) VALUES (
           1,'legacy_hash','2025-01-02','2025-01-02','2025-01-02',1,
           '000905.SH',60,'market','open',0.08,0,10000,1,
           '{}',0,0,0,0,0,0,0,0,0,0,0,0,0,0,'{}','2025-01-02'
         );",
    )
    .unwrap();

    let check_eval = |expected| {
        let detail = store.get_factor_detail("legacy").unwrap();
        let rows = store.list_factors(&ListFactorsQuery::default()).unwrap();
        for eval in [&detail.evals[0], rows[0].eval.as_ref().unwrap()] {
            assert_eq!(eval.benchmark, expected);
            assert_eq!(eval.universe, "000905.SH");
            assert_eq!(eval.eval_config_hash, "legacy_hash");
        }
        let mut legacy = serde_json::to_value(&detail.evals[0]).unwrap();
        legacy.as_object_mut().unwrap().remove("benchmark");
        let legacy: FactorEvalSummary = serde_json::from_value(legacy).unwrap();
        assert_eq!(legacy.benchmark, "000300.SH");
    };
    check_eval("000300.SH");
    assert_eq!(benchmark_columns(&conn), 0);
    let user_version = || {
        conn.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))
            .unwrap()
    };
    assert_eq!(user_version(), 1);

    let open_rw = |name, expr_toml| {
        store
            .create_factor(CreateFactorInput {
                name: Some(name),
                expr_toml,
                description: None,
                parents: &[],
                source: FactorSource::Manual,
            })
            .unwrap();
    };
    open_rw("first", "[steps]\noutput = 'close'");
    assert_eq!(benchmark_columns(&conn), 1);
    assert_eq!(user_version(), CURRENT_DB_VERSION);
    check_eval("000300.SH");
    conn.execute("UPDATE factor_evals SET benchmark='000852.SH'", [])
        .unwrap();
    open_rw("second", "[steps]\noutput = 'open'");
    assert_eq!(benchmark_columns(&conn), 1);
    check_eval("000852.SH");
    assert_eq!(user_version(), CURRENT_DB_VERSION);

    conn.execute_batch("ALTER TABLE factor_evals DROP COLUMN benchmark")
        .unwrap();
    check_eval("000300.SH");
    assert_eq!(benchmark_columns(&conn), 0);
    open_rw("third", "[steps]\noutput = 'high'");
    assert_eq!(benchmark_columns(&conn), 1);
    assert_eq!(user_version(), CURRENT_DB_VERSION);
    check_eval("000300.SH");
}
