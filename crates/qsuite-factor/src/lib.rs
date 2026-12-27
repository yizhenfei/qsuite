//! Declarative factor specification, static type checking, and panel evaluation.

mod ast;
mod engine;
pub use engine::{RankObservation, RankSample, evaluate_rows_observed};
mod field_set;
pub use field_set::FieldSet;
mod error;
mod ops;
mod panel;
mod parser;
mod rank;
pub use rank::RankSorter;
mod shared;
pub use shared::{FactorInputs, SharedExpressions};
mod spec;
pub mod stats;
#[cfg(test)]
mod tests;
mod ts_ops;
mod typecheck;

pub use ast::{BuiltinField, Dataset, Expr, ExprKind, FloatBits, MarketMask, Op, ParamValue};
pub use engine::{
    ExprEvalTiming, FactorOutput, FactorStream, OpTiming, evaluate_on_panel,
    evaluate_on_panel_for_rows, evaluate_on_panel_from, evaluate_on_panel_from_with_loaded,
    evaluate_on_panel_with_loaded, evaluate_on_panel_with_loaded_and_timing,
    evaluate_on_panel_with_timing, required_tushare_fields,
};
pub use error::FactorError;

pub use panel::{
    BoolVal, ColumnBuffer, DEFAULT_BENCHMARK_INDEX, LoadedColumns, MISSING_GROUP, MarketPanel,
    PanelView, RowTableView, UniverseMask, fill_base_investable_row, is_base_investable,
};
pub use parser::{SYNTAX_OPERATORS, SyntaxOperatorSpec, parse_expr};
pub use spec::{AstComplexity, FactorSpec, StepDef, measure_complexity};
pub use typecheck::{
    AssetScope, CheckedFactor, ExprEquivalence, ExprType, FieldGroup, Shape, ValueType,
    check_factor, check_factor_for_market, classify_equivalence, compile_expr,
    compile_expr_with_overrides, dsl_typing_rules, max_window_for_market,
};
