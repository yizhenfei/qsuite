#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
mod inner {
    use crate::operators::Individual;
    use qsuite_factor_types::gp::{GpFastMetrics, GpFitnessConfig, GpSplitConfig};
    use rand::Rng;
    use rand::seq::IndexedRandom;
    use serde::{Deserialize, Serialize};
    use std::cmp::Ordering;

    /// Computes evolution-stage fitness matching `docs/design/gp-mining.md` section 3.2.
    /// Returns `None` when the candidate fails hard viability filters.
    pub fn compute_evo_fitness(
        metrics: &GpFastMetrics,
        ast_nodes: usize,
        max_range_corr: f64,
        cfg: &GpFitnessConfig,
    ) -> Option<f64> {
        compute_evo_fitness_with_sign(metrics, ast_nodes, max_range_corr, cfg, true)
    }

    /// Computes evolution-stage fitness with explicit sign handling:
    /// when `auto_flip_sign` is `false`, strictly requires positive `rank_ic_ann_ir > 0`
    /// (and positive `rank_ic_mean > 0` when present) instead of `|rank_ic_ann_ir|`.
    pub fn compute_evo_fitness_with_sign(
        metrics: &GpFastMetrics,
        ast_nodes: usize,
        max_range_corr: f64,
        cfg: &GpFitnessConfig,
        auto_flip_sign: bool,
    ) -> Option<f64> {
        score_fitness(metrics, ast_nodes, max_range_corr, cfg, auto_flip_sign).map(|s| s.fitness)
    }

    pub(crate) struct FitnessScore {
        pub fitness: f64,
        pub correlation_penalized: bool,
    }

    pub(crate) fn score_fitness(
        metrics: &GpFastMetrics,
        ast_nodes: usize,
        max_range_corr: f64,
        cfg: &GpFitnessConfig,
        auto_flip_sign: bool,
    ) -> Option<FitnessScore> {
        if !metrics.viable {
            return None;
        }
        if !metrics.coverage_ratio.is_finite() || metrics.coverage_ratio < cfg.min_coverage_ratio {
            return None;
        }
        if !metrics.max_tie_ratio.is_finite() || metrics.max_tie_ratio > cfg.max_tie_ratio {
            return None;
        }
        if metrics.ic_periods < cfg.min_ic_periods {
            return None;
        }
        let rank_autocorr_1d = metrics.rank_autocorr_1d.filter(|v| v.is_finite())?;
        if rank_autocorr_1d < cfg.min_rank_autocorr {
            return None;
        }
        let rank_ic_std = metrics.rank_ic_std.filter(|v| v.is_finite())?;
        let rank_ic_ann_ir = metrics.rank_ic_ann_ir.filter(|v| v.is_finite())?;
        if rank_ic_std <= 1e-12 {
            return None;
        }

        let effective_icir = if auto_flip_sign {
            rank_ic_ann_ir.abs()
        } else {
            if rank_ic_ann_ir <= 0.0
                || metrics
                    .rank_ic_mean
                    .is_some_and(|m| !m.is_finite() || m <= 0.0)
            {
                return None;
            }
            rank_ic_ann_ir
        };
        let pos_ratio = if metrics.pos_subperiod_ratio.is_finite() {
            metrics.pos_subperiod_ratio
        } else {
            0.0
        };
        let p_stab = (pos_ratio / 0.65).clamp(0.5, 1.0);
        let p_turn = 1.0 - cfg.turnover_penalty * (cfg.turnover_target - rank_autocorr_1d).max(0.0);
        let corr = if max_range_corr.is_finite() {
            max_range_corr.abs().clamp(0.0, 1.0)
        } else {
            0.0
        };
        let excess_corr = ((corr - cfg.corr_threshold) / (1.0 - cfg.corr_threshold)).max(0.0);
        let p_corr = 1.0 - cfg.corr_penalty * excess_corr;
        let size_excess = ast_nodes.saturating_sub(cfg.size_free_nodes) as f64;
        let fitness = effective_icir * p_stab * p_turn.max(0.0) * p_corr.max(0.0)
            - cfg.size_penalty * size_excess;
        fitness.is_finite().then_some(FitnessScore {
            fitness,
            correlation_penalized: p_corr < 1.0,
        })
    }

    /// One-shot internal holdout circuit-breaker (`docs/design/gp-mining.md` section 3.1).
    pub fn check_evo_val_gate(
        train: &GpFastMetrics,
        val: &GpFastMetrics,
        split: &GpSplitConfig,
    ) -> Result<(), String> {
        check_evo_val_gate_with_sign(train, val, split, true)
    }

    /// One-shot internal holdout circuit-breaker with explicit `auto_flip_sign` enforcement.
    /// When `auto_flip_sign` is `false`, requires strictly positive `train` and `val` IC/ICIR
    /// and compares signed `val_ir` against `max(min_val_icir_ratio * train_ir, min_val_icir)`.
    pub fn check_evo_val_gate_with_sign(
        train: &GpFastMetrics,
        val: &GpFastMetrics,
        split: &GpSplitConfig,
        auto_flip_sign: bool,
    ) -> Result<(), String> {
        let (Some(train_mean), Some(val_mean), Some(train_ir), Some(val_ir)) = (
            train.rank_ic_mean.filter(|v| v.is_finite()),
            val.rank_ic_mean.filter(|v| v.is_finite()),
            train.rank_ic_ann_ir.filter(|v| v.is_finite()),
            val.rank_ic_ann_ir.filter(|v| v.is_finite()),
        ) else {
            return Err("non-finite train/val IC metrics".into());
        };
        if !auto_flip_sign {
            if train_mean <= 0.0 || train_ir <= 0.0 {
                return Err(format!(
                    "non-positive train IC/ICIR with auto_flip_sign=false: train_mean={train_mean:.4}, train_ir={train_ir:.3}"
                ));
            }
            if val_mean <= 0.0 || val_ir <= 0.0 {
                return Err(format!(
                    "non-positive val IC/ICIR with auto_flip_sign=false: val_mean={val_mean:.4}, val_ir={val_ir:.3}"
                ));
            }
            let required = (split.min_val_icir_ratio * train_ir).max(split.min_val_icir);
            if val_ir < required {
                return Err(format!(
                    "val ICIR {val_ir:.3} below threshold {required:.3} (train={train_ir:.3})"
                ));
            }
            return Ok(());
        }
        let same_sign =
            (train_mean > 0.0 && val_mean > 0.0) || (train_mean < 0.0 && val_mean < 0.0);
        if !same_sign {
            return Err(format!(
                "IC sign flipped: train={train_mean:.4}, val={val_mean:.4}"
            ));
        }
        let abs_train_ir = train_ir.abs();
        let abs_val_ir = val_ir.abs();
        let required = (split.min_val_icir_ratio * abs_train_ir).max(split.min_val_icir);
        if abs_val_ir < required {
            return Err(format!(
                "val ICIR {abs_val_ir:.3} below threshold {required:.3} (train={abs_train_ir:.3})"
            ));
        }
        Ok(())
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ScoredIndividual {
        pub individual: Individual,
        pub fitness: Option<f64>,
        pub train_icir: Option<f64>,
        pub rank_autocorr_1d: Option<f64>,
        pub max_range_corr: f64,
    }

    impl ScoredIndividual {
        pub fn fitness_or_neg_inf(&self) -> f64 {
            self.fitness.unwrap_or(f64::NEG_INFINITY)
        }
    }

    /// Double tournament selection: first picks top fitness among `tournament_size`,
    /// then prefers smaller AST with probability `parsimony_prob`.
    pub fn double_tournament_select<'a, R: Rng>(
        pop: &'a [ScoredIndividual],
        tournament_size: usize,
        parsimony_prob: f64,
        rng: &mut R,
    ) -> Option<&'a Individual> {
        if pop.is_empty() {
            return None;
        }
        let k = tournament_size.min(pop.len()).max(1);
        let winner_by_fitness = |rng: &mut R| -> &'a ScoredIndividual {
            let mut best = pop.choose(rng).expect("non-empty population");
            for _ in 1..k {
                let cand = pop.choose(rng).expect("non-empty population");
                if cmp_scored(cand, best) == Ordering::Greater {
                    best = cand;
                }
            }
            best
        };
        let a = winner_by_fitness(rng);
        if pop.len() == 1 || parsimony_prob <= 0.0 || rng.random::<f64>() >= parsimony_prob {
            return Some(&a.individual);
        }
        let b = winner_by_fitness(rng);
        if a.fitness.is_some() && b.fitness.is_none() {
            Some(&a.individual)
        } else if b.fitness.is_some() && a.fitness.is_none() {
            Some(&b.individual)
        } else if a.individual.ast_nodes <= b.individual.ast_nodes {
            Some(&a.individual)
        } else {
            Some(&b.individual)
        }
    }

    pub fn cmp_scored(a: &ScoredIndividual, b: &ScoredIndividual) -> Ordering {
        match (a.fitness, b.fitness) {
            (Some(fa), Some(fb)) => fa
                .partial_cmp(&fb)
                .unwrap_or(Ordering::Equal)
                .then_with(|| b.individual.ast_nodes.cmp(&a.individual.ast_nodes))
                .then_with(|| {
                    b.individual
                        .canonical_hash
                        .cmp(&a.individual.canonical_hash)
                }),
            (Some(_), None) => Ordering::Greater,
            (None, Some(_)) => Ordering::Less,
            (None, None) => b.individual.ast_nodes.cmp(&a.individual.ast_nodes),
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct HallOfFame {
        pub capacity: usize,
        pub entries: Vec<ScoredIndividual>,
    }

    impl HallOfFame {
        pub fn new(max_accepted: usize) -> Self {
            Self {
                capacity: (max_accepted.saturating_mul(4)).clamp(1, 60),
                entries: Vec::new(),
            }
        }

        pub fn offer(&mut self, item: ScoredIndividual) -> bool {
            let Some(new_fit) = item.fitness else {
                return false;
            };
            if let Some(pos) = self
                .entries
                .iter()
                .position(|e| e.individual.skeleton_hash == item.individual.skeleton_hash)
            {
                let old_fit = self.entries[pos].fitness_or_neg_inf();
                if new_fit > old_fit {
                    self.entries[pos] = item;
                    self.sort_and_truncate();
                    return true;
                }
                return false;
            }
            if self.entries.len() < self.capacity {
                self.entries.push(item);
                self.sort_and_truncate();
                return true;
            }
            let worst = self.entries.last().expect("non-empty hof");
            if new_fit > worst.fitness_or_neg_inf() {
                self.entries.push(item);
                self.sort_and_truncate();
                return true;
            }
            false
        }

        fn sort_and_truncate(&mut self) {
            self.entries.sort_by(|a, b| cmp_scored(b, a));
            self.entries.truncate(self.capacity);
        }

        pub fn len(&self) -> usize {
            self.entries.len()
        }

        pub fn is_empty(&self) -> bool {
            self.entries.is_empty()
        }
    }
}

pub use inner::*;
