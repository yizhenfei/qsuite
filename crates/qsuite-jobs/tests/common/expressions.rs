pub fn add_expressions(store: &qsuite_factor_store::FactorStore, count: usize) {
    use qsuite_factor_store::{CreateFactorInput, FactorSource};
    for n in 1..=count {
        let expr = match n {
            1 => "close".to_owned(),
            2 => "-close".to_owned(),
            3 => "to_raw_number(volume)".to_owned(),
            _ => format!("to_raw_number(volume) + {n} * ts_ret(close, {})", 1 + n % 5),
        };
        store
            .create_factor(CreateFactorInput {
                name: None,
                description: None,
                expr_toml: &format!("[steps]\noutput='{expr}'"),
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
                is_composite: false,
            })
            .unwrap();
    }
}
