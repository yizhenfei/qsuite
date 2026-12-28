//! Strongly Typed Genetic Programming (STGP) engine for QSuite global factor mining.

mod checkpoint;
mod engine;
mod error;
mod generator;
mod grammar;
mod operators;
mod probe;
mod selection;
mod simplify;
mod tree;

#[cfg(test)]
mod tests;

pub use checkpoint::GpCheckpointState;
pub use engine::{EvalScoreInput, GenerationStepOutput, GpEngine};
pub use error::GpError;
pub use generator::{BuildingBlock, BuildingBlockBank, ParsedSeeds, SeedInput, parse_seeds};
pub use grammar::{GpGrammar, Production, field_group_of};
pub use operators::{
    Individual, MAX_ANCESTORS, crossover, hoist_mutate, merge_ancestors, point_mutate,
    subtree_mutate,
};
pub use probe::{
    GpProbeSample, GpWindowProbeAudit, find_single_window_in_expr, rewrite_window_in_expr,
    select_best_gp_probe_window, should_trigger_gp_window_probe,
};
pub use selection::{
    HallOfFame, ScoredIndividual, check_evo_val_gate, check_evo_val_gate_with_sign,
    compute_evo_fitness, compute_evo_fitness_with_sign, double_tournament_select,
};
pub use simplify::simplify;
pub use tree::{GpExpr, NodePosition, is_rolling_op, rolling_param_start};
