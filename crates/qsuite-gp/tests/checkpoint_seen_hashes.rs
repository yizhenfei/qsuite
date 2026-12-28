use qsuite_core::MarketDomain;
use qsuite_factor_types::gp::{GpMineConfig, GpSeedMode};
use qsuite_gp::{GpCheckpointState, GpEngine, SeedInput};

fn initial(
    mode: GpSeedMode,
    expressions: &[&str],
    history: impl IntoIterator<Item = String>,
) -> GpCheckpointState {
    let seeds: Vec<_> = expressions
        .iter()
        .enumerate()
        .map(|(index, expression)| SeedInput {
            factor_id: i64::try_from(index + 1).unwrap(),
            expr_toml: format!("[steps]\noutput = \"{expression}\""),
        })
        .collect();
    let mut config = GpMineConfig::default();
    config.seed.mode = mode;
    config.evolution.population_size = 12;
    config.evolution.elitism_count = 3;
    let (engine, _) = GpEngine::new(MarketDomain::CnA, config.clone(), &seeds, history).unwrap();
    let saved = serde_json::to_vec(&engine.snapshot_checkpoint()).unwrap();
    let state: GpCheckpointState = serde_json::from_slice(&saved).unwrap();
    assert!(state.initial_hashes_match_population());
    let resumed = GpEngine::from_checkpoint(MarketDomain::CnA, config, state).unwrap();
    let checkpoint = resumed.snapshot_checkpoint();
    assert_eq!(serde_json::to_vec(&checkpoint).unwrap(), saved);
    checkpoint
}

#[test]
fn full_seeds_can_repeat_before_mutation_and_random_fill() {
    for mode in [GpSeedMode::SeedOnly, GpSeedMode::Hybrid] {
        let state = initial(mode, &["ts_std(close, 5)", "abs(ts_std(close, 5))"], []);
        let pop = &state.pending_population;
        assert_eq!(pop.len(), 12);
        assert_eq!(pop[0].canonical_hash, pop[1].canonical_hash);
        assert_ne!(pop[0].ancestors, pop[1].ancestors);
        assert_eq!(state.seen_canonical_hashes.len(), 11);
        assert_eq!(state.seen_rank_equiv_hashes.len(), 11);
    }
    let state = initial(
        GpSeedMode::SeedOnly,
        &["ts_mean(close, 5)", "cs_rank(ts_mean(close, 5))"],
        [],
    );
    assert_eq!(state.seen_canonical_hashes.len(), 12);
    assert_eq!(state.seen_rank_equiv_hashes.len(), 11);
}

#[test]
fn random_population_keeps_canonical_history_but_has_no_rank_history() {
    let state = initial(GpSeedMode::Random, &[], ["preloaded".into()]);
    assert_eq!(state.seen_canonical_hashes.len(), 13);
    assert_eq!(state.seen_rank_equiv_hashes.len(), 12);
    let mut extra = state.clone();
    extra.seen_rank_equiv_hashes.push("unexpected".into());
    assert!(!extra.initial_hashes_match_population());
    for canonical in [true, false] {
        for duplicate in [true, false] {
            let mut corrupt = state.clone();
            let seen = if canonical {
                &mut corrupt.seen_canonical_hashes
            } else {
                &mut corrupt.seen_rank_equiv_hashes
            };
            if duplicate {
                seen.insert(0, seen[0].clone());
            } else {
                seen.swap(0, 1);
            }
            assert!(!corrupt.initial_hashes_match_population());
        }
    }
}

#[test]
fn saturated_canonical_history_does_not_disable_rank_validation() {
    let mut state = initial(
        GpSeedMode::Hybrid,
        &[],
        (0..50_001).map(|n| format!("prior-{n}")),
    );
    assert_eq!(state.seen_canonical_hashes.len(), 50_000);
    assert_eq!(state.seen_rank_equiv_hashes.len(), 12);
    state.seen_canonical_hashes.push("too-many".into());
    assert!(!state.initial_hashes_match_population());
    state.seen_canonical_hashes.pop();
    let last = state.seen_canonical_hashes.pop().unwrap();
    assert!(!state.initial_hashes_match_population());
    state.seen_canonical_hashes.push(last);
    state.seen_rank_equiv_hashes.clear();
    assert!(!state.initial_hashes_match_population());
}

#[test]
fn rank_cap_counts_distinct_admissions_before_sorting() {
    let mut state = initial(GpSeedMode::SeedOnly, &["close"], []);
    // Exercise the actual bound with a small tree and synthetic hash keys.
    let seed = &state.pending_population[0];
    // A repeat before saturation must not use a slot. The last arrival
    // sorts first but must not displace any previously retained key.
    state.pending_population = std::iter::once(50_000)
        .chain((0..=50_000).rev())
        .map(|n| {
            let mut individual = seed.clone();
            individual.rank_equiv_hash = format!("{n:05}");
            individual
                .canonical_hash
                .clone_from(&individual.rank_equiv_hash);
            individual
        })
        .collect();
    state.seen_rank_equiv_hashes = (1..=50_000).map(|n| format!("{n:05}")).collect();
    state
        .seen_canonical_hashes
        .clone_from(&state.seen_rank_equiv_hashes);
    assert!(state.initial_hashes_match_population());
    state.seen_rank_equiv_hashes.insert(0, "00000".into());
    assert!(!state.initial_hashes_match_population());
    state.seen_rank_equiv_hashes.pop();
    assert!(!state.initial_hashes_match_population());
}
