//! Declarative factor specification, static type checking, and panel evaluation.

mod ast;
mod engine;
mod error;
mod ops;
mod panel;
mod parser;
mod spec;
#[cfg(test)]
mod tests;
mod ts_ops;
mod typecheck;

pub use ast::{BuiltinField, Expr, ExprKind, FloatBits, Op, ParamValue};
pub use engine::{
    ExprEvalTiming, FactorOutput, OpTiming, evaluate_factor, evaluate_on_panel,
    evaluate_on_panel_from, evaluate_on_panel_from_with_loaded, evaluate_on_panel_with_loaded,
    evaluate_on_panel_with_loaded_and_timing, evaluate_on_panel_with_timing,
    required_tushare_fields,
};
pub use error::FactorError;
pub use panel::tushare::{LoadedColumns, load_tushare_columns};
pub use panel::{
    BoolVal, DEFAULT_BENCHMARK_INDEX, MISSING_GROUP, MarketPanel, PanelFilter, PanelLoadTiming,
    UniverseMask,
};
pub use parser::{SYNTAX_OPERATORS, SyntaxOperatorSpec, parse_expr};
pub use spec::{AstComplexity, FactorSpec, StepDef, measure_complexity};
pub use typecheck::{CheckedFactor, ExprType, Shape, ValueType, check_factor, dsl_typing_rules};
