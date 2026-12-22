pub fn add_expressions(store: &qsuite_factor_service::FactorService, count: usize) {
    use qsuite_factor_service::{
        CreateFactorCmd, CreateFactorOutcome, DuplicatePolicy, FactorCreateOrigin,
        FactorDefinition, StudyFactorOrigin,
    };
    let study_id = store.resolve_study(None).unwrap().id;
    for n in 1..=count {
        let expr = match n {
            1 => "close".to_owned(),
            2 => "-close".to_owned(),
            3 => "to_raw_number(volume)".to_owned(),
            _ => format!("to_raw_number(volume) + {n} * ts_ret(close, {})", 1 + n % 5),
        };
        let checked = qsuite_factor::compile_expr(
            qsuite_core::MarketDomain::CnA,
            &format!("[steps]\noutput='{expr}'"),
        )
        .unwrap();
        let outcome = store
            .create_factor(CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap();
        let id = match outcome {
            CreateFactorOutcome::Created { factor }
            | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
        };
        store
            .attach_factor_to_study(study_id, id, StudyFactorOrigin::Manual)
            .unwrap();
    }
}
