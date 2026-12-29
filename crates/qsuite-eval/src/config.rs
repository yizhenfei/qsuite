use crate::EvalError;
use qsuite_data_engine::{DataRequest, SimContextRequest};
pub use qsuite_data_engine::{ExecPriceMode, NeutralizeMode, UniverseSpec};
pub use qsuite_factor_types::eval::{EvalConfig, EvalTypeError};
pub trait EvalConfigExt {
    /// Request formula and neutralization inputs without report-only exposures.
    fn signal_data_request(
        &self,
        warmup_days: usize,
        fields: qsuite_factor::FieldSet,
    ) -> Result<DataRequest, EvalError>;

    fn data_request(
        &self,
        warmup_days: usize,
        fields: qsuite_factor::FieldSet,
    ) -> Result<DataRequest, EvalError>;
}
impl EvalConfigExt for EvalConfig {
    fn data_request(
        &self,
        warmup_days: usize,
        fields: qsuite_factor::FieldSet,
    ) -> Result<DataRequest, EvalError> {
        use qsuite_factor::BuiltinField::{AdjClose, Amount, CircCap};
        let mut fields = fields;
        for field in [AdjClose, Amount, CircCap] {
            fields.insert(field);
        }
        self.signal_data_request(warmup_days, fields)
    }

    fn signal_data_request(
        &self,
        warmup_days: usize,
        mut fields: qsuite_factor::FieldSet,
    ) -> Result<DataRequest, EvalError> {
        let neutralize = self.validate_mode()?;
        if neutralize.uses_size() {
            fields.insert(qsuite_factor::BuiltinField::CircCap);
        }
        Ok(DataRequest {
            eval_start: self.start,
            eval_end: self.end,
            warmup_days,
            fields,
            universe: self.universe.clone(),
            benchmark: self.benchmark,
            min_list_days: self.min_list_days,
            sim_context: Some(SimContextRequest {
                scope_universe: self.scope_universe,
                neutralize,
                exec_price: self.exec_price,
                decay: self.decay,
                history_days: None,
            }),
        })
    }
}
