//! Strongly Typed Genetic Programming (STGP) engine for QSuite global factor mining.

mod checkpoint;
mod engine;
mod error;
mod generator;
mod grammar;
mod operators;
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
pub use selection::{
    HallOfFame, ScoredIndividual, check_evo_val_gate, compute_evo_fitness, double_tournament_select,
};
pub use simplify::simplify;
pub use tree::{GpExpr, NodePosition, is_rolling_op, rolling_param_start};
