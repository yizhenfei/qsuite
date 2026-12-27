use crate::generator::BuildingBlockBank;
use crate::operators::Individual;
use crate::selection::HallOfFame;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub(crate) const MAX_SEEN_HASHES: usize = 50_000;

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

impl GpCheckpointState {
    /// Check the two bounded sets before the first generation is evaluated.
    /// Later generations also retain hashes from earlier populations.
    pub fn initial_hashes_match_population(&self) -> bool {
        let canonical = &self.seen_canonical_hashes;
        let rank = &self.seen_rank_equiv_hashes;
        for seen in [canonical, rank] {
            if seen.len() > MAX_SEEN_HASHES || !seen.is_sorted_by(|a, b| a < b) {
                return false;
            }
        }

        // Only canonical hashes are preloaded. A full set may predate the population.
        let mut expected_rank = BTreeSet::new();
        for individual in &self.pending_population {
            if canonical.len() < MAX_SEEN_HASHES
                && canonical.binary_search(&individual.canonical_hash).is_err()
            {
                return false;
            }
            // Full seeds can repeat. Apply the cap in admission order, before sorting.
            if expected_rank.len() < MAX_SEEN_HASHES {
                expected_rank.insert(&individual.rank_equiv_hash);
            }
        }
        expected_rank.into_iter().eq(rank)
    }
}
