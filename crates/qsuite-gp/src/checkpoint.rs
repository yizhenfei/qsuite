use crate::generator::BuildingBlockBank;
use crate::operators::Individual;
use crate::selection::HallOfFame;
use serde::{Deserialize, Serialize};

/// Exact serializable state persisted to `task_checkpoints.cursor_json` at generation boundaries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpCheckpointState {
    pub generation: usize,
    pub rng_seed: u64,
    pub rng_word_pos_lo: u64,
    pub rng_word_pos_hi: u64,
    pub pending_population: Vec<Individual>,
    pub pending_dedup_skipped: usize,
    pub hall_of_fame: HallOfFame,
    pub building_blocks: BuildingBlockBank,
    pub seen_canonical_hashes: Vec<String>,
    pub seen_rank_equiv_hashes: Vec<String>,
    pub total_evaluated: usize,
    pub total_dedup_skipped: usize,
    pub finished: bool,
}
