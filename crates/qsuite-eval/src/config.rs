use crate::EvalError;
use qsuite_data_engine::{DataRequest, SimContextRequest};
pub use qsuite_data_engine::{ExecPriceMode, NeutralizeMode, UniverseSpec};
pub use qsuite_factor_types::eval::{EvalConfig, EvalTypeError, optional_display};
pub trait EvalConfigExt {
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
        Ok(DataRequest {
            eval_start: self.start,
            eval_end: self.end,
            warmup_days,
            fields,
            universe: self.universe.clone(),
            benchmark: self.benchmark,
            min_list_days: self.min_list_days,
            sim_context: Some(SimContextRequest {
                neutralize: self.validate_mode()?,
                exec_price: self.exec_price,
                decay: self.decay,
                history_days: None,
            }),
        })
    }
}
