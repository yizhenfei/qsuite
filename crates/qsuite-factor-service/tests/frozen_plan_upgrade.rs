use qsuite_factor_service::{FactorService, migrate_factor_schema};

#[test]
fn upgrading_preserves_progress_and_old_archives_without_inventing_a_plan() {
    let mut db = FactorService::open_at_version(":memory:", 39).unwrap();
    db.execute_batch(
        "INSERT INTO studies(id,name,universe,benchmark,neutralize,exec_price,created_at,updated_at)
            VALUES(1,'legacy','000906.SH','000906.SH','market','open','old','old');
         INSERT INTO study_segments(study_id,seq,name,start_date) VALUES(1,1,'first','2024-09-11'),(1,2,'future','2025-01-01');
         INSERT INTO tasks(task_id,kind,title,study_id,priority,status,progress_done,progress_total,
                           enqueued_at,created_at,updated_at)
            VALUES(2,'combine','old',1,0,'running',4,8,'old','old','old');
         INSERT INTO task_stats(task_id,total_core_secs,updated_at) VALUES(2,17,'old');
         INSERT INTO study_combine_runs(task_id,study_id,segment_seq,input_factor_ids_json,combine_config_json)
            VALUES(2,1,1,'[41,42]','{}');
         INSERT INTO factors(id,source,kind,expr_hash,created_at,updated_at)
            VALUES(3,'combine','linear','legacy-hash','old','old');
         INSERT INTO factor_combine_specs(factor_id,train_universe,train_benchmark,train_min_list_days,
             train_start_date,train_end_date,combine_config_json,input_factors_json,folds_json,feature_importance_json,
             oos_predicted_cells,model_blob_sha256)
            VALUES(3,'000906.SH','000906.SH',0,'2024-09-11','2024-12-31','{}','[]','[{\"slice_seq\":0}]','[]',
                   3744,lower(hex(zeroblob(32))));
         INSERT INTO factor_combine_segment_models(factor_id,study_id,segment_seq,input_factors_json,model_blob_sha256,
                                                  folds_json,created_at)
            SELECT factor_id,1,2,input_factors_json,model_blob_sha256,folds_json,'old' FROM factor_combine_specs;"
    ).unwrap();
    migrate_factor_schema(&mut db).unwrap();
    migrate_factor_schema(&mut db).unwrap();
    for sql in [
        "SELECT 1 FROM study_combine_runs JOIN tasks USING(task_id) JOIN task_stats USING(task_id)
          WHERE task_id=2 AND status='running' AND progress_done=4 AND progress_total=8 AND total_core_secs=17
            AND input_factor_ids_json='[41,42]' AND training_plan_json IS NULL AND reuse_factor_id IS NULL",
        "SELECT 1 FROM factor_combine_specs s JOIN factors f ON f.id=s.factor_id
          JOIN factor_combine_segment_models m USING(factor_id)
          WHERE f.expr_hash='legacy-hash' AND s.training_plan_json IS NULL AND m.continuation_slices_json IS NULL
            AND s.folds_json='[{\"slice_seq\":0}]' AND s.oos_predicted_cells=3744
            AND m.model_blob_sha256=s.model_blob_sha256 AND s.model_blob_sha256=lower(hex(zeroblob(32)))",
    ]{
        assert!(db.prepare(sql).unwrap().exists([]).unwrap(),"{sql}");
    }
    assert!(
        !db.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}
