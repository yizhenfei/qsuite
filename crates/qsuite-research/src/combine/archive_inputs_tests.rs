use super::*;
use qsuite_factor_types::combine::CombineFactorMeta;

fn input(id: i64, expr: &str) -> FactorRecord {
    FactorRecord {
        id,
        kind: FactorKind::Expr,
        name: None,
        description: None,
        expr_toml: Some(format!("[steps]\noutput='{expr}'")),
        expr_hash: format!("digest_{id}"),
        canonical_hash: None,
        oriented_canonical_hash: None,
        field_groups: vec![],
        status: FactorStatus::Evaluated,
        status_note: None,
        source: FactorSource::Manual,
        source_model: None,
        discovery_end_date: None,
        created_at: String::new(),
        updated_at: String::new(),
        parent_ids: vec![],
    }
}

#[test]
fn combine_report_maps_by_id_and_rejects_missing_duplicate_or_stale_training_inputs() {
    let mut inputs = [input(31, "low"), input(38, "close")];
    let meta = |f: &FactorRecord| CombineFactorMeta {
        id: Some(f.id),
        name: "same display name".into(),
        expr_hash: f.expr_hash.clone(),
        warmup_days: 0,
    };
    let report = [meta(&inputs[1]), meta(&inputs[0])];
    let snapshots = archive_inputs(&report, &inputs, false).unwrap();
    for (snap, f) in snapshots.iter().zip(inputs.iter().rev()) {
        assert_eq!(snap.id, Some(f.id));
        assert_eq!(snap.expr_toml, f.expr_toml.as_deref().unwrap());
        assert_eq!(snap.expr_hash, f.expr_hash);
    }
    assert!(archive_inputs(&report, &inputs[..1], false).is_err());
    assert!(archive_inputs(&report, &[inputs[0].clone(), inputs[0].clone()], false).is_err());
    assert!(archive_inputs(&[report[0].clone(), report[0].clone()], &inputs, false).is_err());
    for wrong in [None, Some(99), Some(31)] {
        let mut stale = report.clone();
        stale[0].id = wrong;
        assert!(archive_inputs(&stale, &inputs, false).is_err());
    }
    inputs[1].expr_toml = None;
    let err = archive_inputs(&report, &inputs, false).unwrap_err();
    assert!(err.to_string().contains("#38 missing expr_toml"));
}
