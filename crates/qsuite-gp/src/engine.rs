#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
mod inner {
    use crate::GpError;
    use crate::checkpoint::{GpCheckpointState, MAX_SEEN_HASHES};
    use crate::generator::{
        BuildingBlockBank, SeedInput, generate_ramped_root, parse_seeds, seed_quota,
    };
    use crate::grammar::GpGrammar;
    use crate::operators::{Individual, crossover, hoist_mutate, point_mutate, subtree_mutate};
    use crate::selection::{
        HallOfFame, ScoredIndividual, cmp_scored, double_tournament_select, score_fitness,
    };
    use qsuite_core::MarketDomain;
    use qsuite_factor_types::gp::{GpFastMetrics, GpGenerationSummary, GpMineConfig};
    use rand::seq::IndexedRandom;
    use rand::{Rng, SeedableRng};
    use rand_chacha::ChaCha8Rng;
    use std::cmp::Ordering;
    use std::collections::{BTreeMap, BTreeSet};

    #[derive(Debug, Clone)]
    pub struct EvalScoreInput {
        pub index: usize,
        pub metrics: Option<GpFastMetrics>,
        pub max_range_corr: f64,
    }

    #[derive(Debug, Clone)]
    pub struct GenerationStepOutput {
        pub summary: GpGenerationSummary,
        pub penalized: usize,
        pub next_population: Option<Vec<Individual>>,
        pub finished: bool,
    }

    #[derive(Debug)]
    pub struct GpEngine {
        config: GpMineConfig,
        grammar: GpGrammar,
        rng: ChaCha8Rng,
        generation: usize,
        pending_population: Vec<Individual>,
        pending_dedup_skipped: usize,
        hall_of_fame: HallOfFame,
        building_blocks: BuildingBlockBank,
        seen_canonical_hashes: BTreeSet<String>,
        seen_rank_equiv_hashes: BTreeSet<String>,
        total_evaluated: usize,
        total_dedup_skipped: usize,
        finished: bool,
        pub warnings: Vec<String>,
    }

    impl GpEngine {
        pub fn new(
            market: MarketDomain,
            config: GpMineConfig,
            seeds: &[SeedInput],
            preloaded_canonical_hashes: impl IntoIterator<Item = String>,
        ) -> Result<(Self, Vec<Individual>), GpError> {
            config.validate().map_err(GpError::InvalidConfig)?;
            let grammar = GpGrammar::new(market, &config.space)?;
            let parsed_seeds = parse_seeds(&grammar, seeds, config.seed.mode)?;
            let mut rng = ChaCha8Rng::seed_from_u64(config.evolution.rng_seed);
            let mut seen_canonical_hashes: BTreeSet<String> = preloaded_canonical_hashes
                .into_iter()
                .take(MAX_SEEN_HASHES)
                .collect();
            let mut seen_rank_equiv_hashes = BTreeSet::new();
            let hall_of_fame = HallOfFame::new(config.evolution.max_accepted);

            let (pending_population, pending_dedup_skipped) = Self::build_initial_population(
                &config,
                &grammar,
                &parsed_seeds.full_trees,
                &parsed_seeds.bank,
                &mut seen_canonical_hashes,
                &mut seen_rank_equiv_hashes,
                &mut rng,
            );
            let total_dedup_skipped = pending_dedup_skipped;
            let initial_batch = pending_population.clone();

            Ok((
                Self {
                    config,
                    grammar,
                    rng,
                    generation: 0,
                    pending_population,
                    pending_dedup_skipped,
                    hall_of_fame,
                    building_blocks: parsed_seeds.bank,
                    seen_canonical_hashes,
                    seen_rank_equiv_hashes,
                    total_evaluated: 0,
                    total_dedup_skipped,
                    finished: false,
                    warnings: parsed_seeds.warnings,
                },
                initial_batch,
            ))
        }

        pub fn from_checkpoint(
            market: MarketDomain,
            config: GpMineConfig,
            state: GpCheckpointState,
        ) -> Result<Self, GpError> {
            config.validate().map_err(GpError::InvalidConfig)?;
            let grammar = GpGrammar::new(market, &config.space)?;
            let mut rng = ChaCha8Rng::seed_from_u64(state.rng_seed);
            let word_pos =
                (u128::from(state.rng_word_pos_hi) << 64) | u128::from(state.rng_word_pos_lo);
            rng.set_word_pos(word_pos);
            Ok(Self {
                config,
                grammar,
                rng,
                generation: state.generation,
                pending_population: state.pending_population,
                pending_dedup_skipped: state.pending_dedup_skipped,
                hall_of_fame: state.hall_of_fame,
                building_blocks: state.building_blocks,
                seen_canonical_hashes: state.seen_canonical_hashes.into_iter().collect(),
                seen_rank_equiv_hashes: state.seen_rank_equiv_hashes.into_iter().collect(),
                total_evaluated: state.total_evaluated,
                total_dedup_skipped: state.total_dedup_skipped,
                finished: state.finished,
                warnings: Vec::new(),
            })
        }

        pub fn snapshot_checkpoint(&self) -> GpCheckpointState {
            let word_pos = self.rng.get_word_pos();
            GpCheckpointState {
                generation: self.generation,
                rng_seed: self.config.evolution.rng_seed,
                rng_word_pos_lo: word_pos as u64,
                rng_word_pos_hi: (word_pos >> 64) as u64,
                pending_population: self.pending_population.clone(),
                pending_dedup_skipped: self.pending_dedup_skipped,
                hall_of_fame: self.hall_of_fame.clone(),
                building_blocks: self.building_blocks.clone(),
                seen_canonical_hashes: self.seen_canonical_hashes.iter().cloned().collect(),
                seen_rank_equiv_hashes: self.seen_rank_equiv_hashes.iter().cloned().collect(),
                total_evaluated: self.total_evaluated,
                total_dedup_skipped: self.total_dedup_skipped,
                finished: self.finished,
            }
        }

        pub fn current_generation(&self) -> usize {
            self.generation
        }

        pub fn is_finished(&self) -> bool {
            self.finished
        }

        pub fn pending_population(&self) -> &[Individual] {
            &self.pending_population
        }

        pub fn hall_of_fame(&self) -> &HallOfFame {
            &self.hall_of_fame
        }

        pub fn total_evaluated(&self) -> usize {
            self.total_evaluated
        }

        pub fn total_dedup_skipped(&self) -> usize {
            self.total_dedup_skipped
        }

        pub fn apply_generation_scores(
            &mut self,
            scores: &[EvalScoreInput],
            elapsed_ms: u64,
        ) -> Result<GenerationStepOutput, GpError> {
            if self.finished {
                return Err(GpError::GenerationExhausted);
            }
            let pop_len = self.pending_population.len();
            let mut by_idx: BTreeMap<usize, &EvalScoreInput> = BTreeMap::new();
            for s in scores {
                by_idx.insert(s.index, s);
            }

            let mut scored = Vec::with_capacity(pop_len);
            let mut viable_icirs = Vec::new();
            let mut penalized = 0;
            let mut best_fitness: Option<f64> = None;
            let mut best_train_icir: Option<f64> = None;
            let mut nodes_sum = 0usize;
            let mut depth_sum = 0usize;
            let mut skeletons = BTreeSet::new();

            let auto_flip = self.config.quality_gate.auto_flip_sign;
            for (idx, ind) in self.pending_population.iter().enumerate() {
                nodes_sum += ind.ast_nodes;
                depth_sum += ind.ast_depth;
                skeletons.insert(ind.skeleton_hash.clone());

                let (fitness, train_icir, autocorr, max_corr) = match by_idx.get(&idx) {
                    Some(entry) => match &entry.metrics {
                        Some(m) => {
                            let fit = score_fitness(
                                m,
                                ind.ast_nodes,
                                entry.max_range_corr,
                                &self.config.fitness,
                                auto_flip,
                            )
                            .map(|score| {
                                penalized += usize::from(score.correlation_penalized);
                                score.fitness
                            });
                            let ic_ir = m.rank_ic_ann_ir.filter(|v| v.is_finite());
                            if fit.is_some()
                                && let Some(ir) = ic_ir
                            {
                                viable_icirs.push(if auto_flip { ir.abs() } else { ir });
                            }
                            (
                                fit,
                                ic_ir,
                                m.rank_autocorr_1d.filter(|v| v.is_finite()),
                                entry.max_range_corr,
                            )
                        }
                        None => (None, None, None, entry.max_range_corr),
                    },
                    None => (None, None, None, 0.0),
                };

                if let Some(f) = fitness
                    && best_fitness.is_none_or(|cur| f > cur)
                {
                    best_fitness = Some(f);
                }
                if let Some(ir) = train_icir
                    && fitness.is_some()
                    && best_train_icir.is_none_or(|cur| {
                        if auto_flip {
                            ir.abs() > cur.abs()
                        } else {
                            ir > cur
                        }
                    })
                {
                    best_train_icir = Some(ir);
                }

                let entry = ScoredIndividual {
                    individual: ind.clone(),
                    fitness,
                    train_icir,
                    rank_autocorr_1d: autocorr,
                    max_range_corr: max_corr,
                };
                self.hall_of_fame.offer(entry.clone());
                scored.push(entry);
            }

            self.total_evaluated += pop_len;
            viable_icirs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
            let median_train_icir = if viable_icirs.is_empty() {
                None
            } else {
                let mid = viable_icirs.len() / 2;
                if viable_icirs.len() % 2 == 1 {
                    Some(viable_icirs[mid])
                } else {
                    Some((viable_icirs[mid - 1] + viable_icirs[mid]) / 2.0)
                }
            };
            let denom = pop_len.max(1) as f64;
            let summary = GpGenerationSummary {
                generation: self.generation,
                evaluated_count: pop_len,
                dedup_skipped_count: self.pending_dedup_skipped,
                viable_count: viable_icirs.len(),
                best_fitness,
                best_train_icir,
                median_train_icir,
                mean_ast_nodes: nodes_sum as f64 / denom,
                mean_ast_depth: depth_sum as f64 / denom,
                unique_skeletons: skeletons.len(),
                hall_of_fame_count: self.hall_of_fame.len(),
                elapsed_ms,
            };

            let completed_gen = self.generation;
            self.generation += 1;
            if completed_gen + 1 >= self.config.evolution.generations {
                self.finished = true;
                self.pending_population.clear();
                self.pending_dedup_skipped = 0;
                return Ok(GenerationStepOutput {
                    summary,
                    penalized,
                    next_population: None,
                    finished: true,
                });
            }

            let (next_pop, dedup_skipped) = self.evolve_next_population(&scored);
            self.pending_dedup_skipped = dedup_skipped;
            self.total_dedup_skipped += dedup_skipped;
            self.pending_population = next_pop.clone();

            Ok(GenerationStepOutput {
                summary,
                penalized,
                next_population: Some(next_pop),
                finished: false,
            })
        }

        fn build_initial_population(
            config: &GpMineConfig,
            grammar: &GpGrammar,
            full_seeds: &[(crate::tree::GpExpr, i64)],
            bank: &BuildingBlockBank,
            seen_canonical: &mut BTreeSet<String>,
            seen_rank_equiv: &mut BTreeSet<String>,
            rng: &mut ChaCha8Rng,
        ) -> (Vec<Individual>, usize) {
            let target = config.evolution.population_size;
            let quota = seed_quota(&config.seed, target, !full_seeds.is_empty());
            let mut pop = Vec::with_capacity(target);
            let mut skel_counts: BTreeMap<String, usize> = BTreeMap::new();
            let mut dedup_skipped = 0usize;

            // 1. Seed individuals (and controlled single-step variants for seed_only)
            for (i, (expr, fid)) in full_seeds.iter().enumerate() {
                if pop.len() >= quota {
                    break;
                }
                if let Some(ind) = Individual::build(grammar, expr.clone(), vec![*fid], 0, false)
                    && Self::try_admit(
                        ind,
                        &mut pop,
                        &mut skel_counts,
                        seen_canonical,
                        seen_rank_equiv,
                        config.evolution.max_per_skeleton,
                        false,
                    )
                {
                    let _ = i;
                } else {
                    dedup_skipped += 1;
                }
            }

            // If seed_only still needs slots, expand via mutations/crossovers on seed pool.
            let seed_individuals: Vec<Individual> = pop.clone();
            let mut attempts = 0usize;
            let max_attempts = target.saturating_mul(25);
            let bb_opt = (!bank.is_empty()).then_some(bank);

            if config.seed.mode == qsuite_factor_types::gp::GpSeedMode::SeedOnly
                && !seed_individuals.is_empty()
            {
                while pop.len() < target && attempts < max_attempts {
                    attempts += 1;
                    let candidate = if seed_individuals.len() >= 2 && rng.random_bool(0.5) {
                        let a = seed_individuals.choose(rng).unwrap();
                        let b = seed_individuals.choose(rng).unwrap();
                        crossover(grammar, a, b, 0, rng)
                    } else {
                        let p = seed_individuals.choose(rng).unwrap();
                        if rng.random_bool(0.5) {
                            point_mutate(grammar, p, 0, rng)
                        } else {
                            subtree_mutate(grammar, p, bb_opt, 0.5, 0, rng)
                        }
                    };
                    if let Some(ind) = candidate
                        && !Self::try_admit(
                            ind,
                            &mut pop,
                            &mut skel_counts,
                            seen_canonical,
                            seen_rank_equiv,
                            config.evolution.max_per_skeleton,
                            true,
                        )
                    {
                        dedup_skipped += 1;
                    }
                }
            }

            // 2. Fill remaining slots via Ramped Half-and-Half (optionally mixing building blocks).
            while pop.len() < target && attempts < max_attempts {
                attempts += 1;
                let idx = pop.len() + attempts;
                let bb_prob = if bb_opt.is_some() {
                    config.seed.building_block_prob
                } else {
                    0.0
                };
                if let Some((expr, anc)) = generate_ramped_root(grammar, idx, bb_opt, bb_prob, rng)
                    && let Some(ind) = Individual::build(grammar, expr, anc, 0, true)
                    && !Self::try_admit(
                        ind,
                        &mut pop,
                        &mut skel_counts,
                        seen_canonical,
                        seen_rank_equiv,
                        config.evolution.max_per_skeleton,
                        true,
                    )
                {
                    dedup_skipped += 1;
                }
            }

            (pop, dedup_skipped)
        }

        fn evolve_next_population(
            &mut self,
            scored: &[ScoredIndividual],
        ) -> (Vec<Individual>, usize) {
            let target = self.config.evolution.population_size;
            let mut next_pop = Vec::with_capacity(target);
            let mut skel_counts: BTreeMap<String, usize> = BTreeMap::new();
            let mut dedup_skipped = 0usize;

            // Elitism carry-over (bypass global seen_hashes since elites are intentionally preserved).
            let mut ranked: Vec<&ScoredIndividual> = scored.iter().collect();
            ranked.sort_by(|a, b| cmp_scored(b, a));
            let elite_limit = self.config.evolution.elitism_count.min(target);
            for item in ranked.into_iter().take(elite_limit) {
                if item.fitness.is_none() {
                    break;
                }
                if next_pop
                    .iter()
                    .any(|e: &Individual| e.canonical_hash == item.individual.canonical_hash)
                {
                    continue;
                }
                let cnt = skel_counts
                    .entry(item.individual.skeleton_hash.clone())
                    .or_insert(0);
                if *cnt < self.config.evolution.max_per_skeleton {
                    *cnt += 1;
                    next_pop.push(item.individual.clone());
                }
            }

            let evo = &self.config.evolution;
            let prob_sum =
                evo.crossover_prob + evo.subtree_mut_prob + evo.point_mut_prob + evo.hoist_mut_prob;
            let c_cut = evo.crossover_prob / prob_sum;
            let s_cut = c_cut + evo.subtree_mut_prob / prob_sum;
            let p_cut = s_cut + evo.point_mut_prob / prob_sum;

            let bb_opt = (!self.building_blocks.is_empty()).then_some(&self.building_blocks);
            let bb_prob = if bb_opt.is_some() {
                self.config.seed.building_block_prob
            } else {
                0.0
            };

            let eligible_parents: Vec<ScoredIndividual>;
            let parent_pool: &[ScoredIndividual] =
                if self.config.quality_gate.auto_flip_sign && self.config.style_gate.is_empty() {
                    scored
                } else {
                    eligible_parents = scored
                        .iter()
                        .filter(|s| s.fitness.is_some())
                        .cloned()
                        .collect();
                    &eligible_parents
                };

            let generation = self.generation;
            let mut attempts = 0usize;
            let max_attempts = target.saturating_mul(25);
            while next_pop.len() < target && attempts < max_attempts {
                attempts += 1;
                let r: f64 = self.rng.random();
                let candidate = if r < c_cut {
                    let Some(pa) = double_tournament_select(
                        parent_pool,
                        evo.tournament_size,
                        evo.parsimony_prob,
                        &mut self.rng,
                    ) else {
                        break;
                    };
                    let Some(pb) = double_tournament_select(
                        parent_pool,
                        evo.tournament_size,
                        evo.parsimony_prob,
                        &mut self.rng,
                    ) else {
                        break;
                    };
                    crossover(&self.grammar, pa, pb, generation, &mut self.rng)
                        .or_else(|| point_mutate(&self.grammar, pa, generation, &mut self.rng))
                } else if r < s_cut {
                    let Some(p) = double_tournament_select(
                        parent_pool,
                        evo.tournament_size,
                        evo.parsimony_prob,
                        &mut self.rng,
                    ) else {
                        break;
                    };
                    subtree_mutate(&self.grammar, p, bb_opt, bb_prob, generation, &mut self.rng)
                } else if r < p_cut {
                    let Some(p) = double_tournament_select(
                        parent_pool,
                        evo.tournament_size,
                        evo.parsimony_prob,
                        &mut self.rng,
                    ) else {
                        break;
                    };
                    point_mutate(&self.grammar, p, generation, &mut self.rng)
                } else {
                    let Some(p) = double_tournament_select(
                        parent_pool,
                        evo.tournament_size,
                        evo.parsimony_prob,
                        &mut self.rng,
                    ) else {
                        break;
                    };
                    hoist_mutate(&self.grammar, p, generation, &mut self.rng)
                };

                if let Some(ind) = candidate
                    && !Self::try_admit(
                        ind,
                        &mut next_pop,
                        &mut skel_counts,
                        &mut self.seen_canonical_hashes,
                        &mut self.seen_rank_equiv_hashes,
                        evo.max_per_skeleton,
                        true,
                    )
                {
                    dedup_skipped += 1;
                }
            }

            // Fresh random immigration fallback if duplicate pressure starved the generation.
            let mut imm_attempts = 0usize;
            while next_pop.len() < target && imm_attempts < target.saturating_mul(10) {
                imm_attempts += 1;
                if let Some((expr, anc)) = generate_ramped_root(
                    &self.grammar,
                    generation + imm_attempts,
                    bb_opt,
                    bb_prob,
                    &mut self.rng,
                ) && let Some(ind) =
                    Individual::build(&self.grammar, expr, anc, generation, true)
                    && !Self::try_admit(
                        ind,
                        &mut next_pop,
                        &mut skel_counts,
                        &mut self.seen_canonical_hashes,
                        &mut self.seen_rank_equiv_hashes,
                        evo.max_per_skeleton,
                        true,
                    )
                {
                    dedup_skipped += 1;
                }
            }

            (next_pop, dedup_skipped)
        }

        fn try_admit(
            ind: Individual,
            pop: &mut Vec<Individual>,
            skel_counts: &mut BTreeMap<String, usize>,
            seen_canonical: &mut BTreeSet<String>,
            seen_rank_equiv: &mut BTreeSet<String>,
            max_per_skeleton: usize,
            check_seen: bool,
        ) -> bool {
            if check_seen
                && (seen_canonical.contains(&ind.canonical_hash)
                    || seen_rank_equiv.contains(&ind.rank_equiv_hash))
            {
                return false;
            }
            let cnt = skel_counts.entry(ind.skeleton_hash.clone()).or_insert(0);
            if *cnt >= max_per_skeleton {
                return false;
            }
            *cnt += 1;
            if seen_canonical.len() < MAX_SEEN_HASHES {
                seen_canonical.insert(ind.canonical_hash.clone());
            }
            if seen_rank_equiv.len() < MAX_SEEN_HASHES {
                seen_rank_equiv.insert(ind.rank_equiv_hash.clone());
            }
            pop.push(ind);
            true
        }
    }
}

pub use inner::*;
