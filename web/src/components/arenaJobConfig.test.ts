import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { parse } from 'smol-toml';
import './FactorDrawer.test.ts';

import type { FactorEvalWithDetail, MiningArenaRecord } from '../api/types.ts';
import {
  applyArenaDefaultsToForm,
  extractExplicitArenaGatesFromToml,
  formatEvalHorizonTag,
  selectDefaultFactorEval,
  stripArenaGovernedGpDefaults,
  stripUntouchedArenaGatesFromToml,
} from './arenaJobConfig.ts';

const arena5d: MiningArenaRecord = {
  id: 5,
  market: 'cn_a',
  bar_interval: '1d',
  fee_bps: 15,
  name: 'arena_5d_lowfreq',
  description: '',
  universe: 'all-stock',
  benchmark: '000300.SH',
  min_list_days: 60,
  neutralize: 'sector',
  exec_price: 'open',
  start_date: '2019-01-02',
  end_date: '2022-12-30',
  ic_horizon: 5,
  max_two_sided_turnover: 0.25,
  min_margin_bps: 15,
  min_rank_autocorr_1d: 0.8,
  min_rank_ic: 0.009,
  min_rank_ic_ann_ir: 0.8,
  status: 'active',
  created_at: '2026-01-01T00:00:00Z',
  updated_at: '2026-01-01T00:00:00Z',
};

test('applyArenaDefaultsToForm reflects 5d arena ic_horizon and effective admission defaults', () => {
  const base = {
    startDate: '2020-01-01',
    endDate: '2024-12-31',
    universe: '000300.SH',
    neutralize: 'industry',
    execPrice: 'vwap',
    minListDays: '120',
    icHorizon: '1',
    minRankIc: '0.015',
    maxTurnover: '1.20',
  };
  const resolved = applyArenaDefaultsToForm(base, arena5d);
  assert.equal(resolved.icHorizon, '5');
  assert.equal(resolved.minRankIc, '0.009');
  assert.equal(resolved.maxTurnover, '0.25');
  assert.equal(resolved.startDate, '2019-01-02');
  assert.equal(resolved.endDate, '2022-12-30');
  assert.equal(resolved.universe, 'all-stock');
  assert.equal(resolved.neutralize, 'sector');
  assert.equal(resolved.execPrice, 'open');
  assert.equal(resolved.minListDays, '60');
});

test('stripUntouchedArenaGatesFromToml omits default ic_horizon and untouched 1d defaults, and preserves TOML->Form explicit overrides', () => {
  const raw = parse(`
[eval]
ic_horizon = 1
[quality_gate]
min_ic_periods = 200
min_rank_ic_mean = 0.015
min_rank_ic_ann_ir = 1.0
max_two_sided_turnover = 1.2
min_ir = 0.8
`) as Record<string, Record<string, unknown>>;

  stripUntouchedArenaGatesFromToml(raw, arena5d, {});
  assert.equal('ic_horizon' in raw.eval, false);
  assert.equal('min_ic_periods' in raw.quality_gate, false);
  assert.equal('min_rank_ic_mean' in raw.quality_gate, false);
  assert.equal('min_rank_ic_ann_ir' in raw.quality_gate, false);
  assert.equal('max_two_sided_turnover' in raw.quality_gate, false);
  assert.equal(raw.quality_gate.min_ir, 0.8);

  // TOML -> Form round-trip: user explicitly writes min_ic_periods=200 and min_rank_ic_ann_ir=1.0
  // (numerically equal to 1d defaults!) on a 5d arena, switches back to Form, and submits.
  const userToml = `
[eval]
universe = "all-stock"
[quality_gate]
min_ic_periods = 200
min_rank_ic_ann_ir = 1.0
`;
  const explicitFromToml = extractExplicitArenaGatesFromToml(userToml);
  assert.equal(explicitFromToml.minIcPeriods, true);
  assert.equal(explicitFromToml.minRankIcAnnIr, true);
  assert.equal(explicitFromToml.minRankIcMean, false);
  assert.equal(explicitFromToml.icHorizon, false);

  const roundTripped = parse(`
[eval]
ic_horizon = 5
[quality_gate]
min_ic_periods = 200
min_rank_ic_mean = 0.009
min_rank_ic_ann_ir = 1.0
`) as Record<string, Record<string, unknown>>;
  stripUntouchedArenaGatesFromToml(roundTripped, arena5d, explicitFromToml);
  assert.equal('ic_horizon' in roundTripped.eval, false);
  assert.equal(roundTripped.quality_gate.min_ic_periods, 200);
  assert.equal(roundTripped.quality_gate.min_rank_ic_ann_ir, 1);
  assert.equal('min_rank_ic_mean' in roundTripped.quality_gate, false);

  // Explicit UI override on minRankIc (even equal to 1d default 0.015) is preserved.
  const withOverride = parse(`
[eval]
ic_horizon = 5
[quality_gate]
min_ic_periods = 200
min_rank_ic_mean = 0.015
min_rank_ic_ann_ir = 1.0
`) as Record<string, Record<string, unknown>>;
  stripUntouchedArenaGatesFromToml(withOverride, arena5d, { minRankIcMean: true });
  assert.equal('ic_horizon' in withOverride.eval, false);
  assert.equal(withOverride.quality_gate.min_rank_ic_mean, 0.015);
  assert.equal('min_ic_periods' in withOverride.quality_gate, false);
  assert.equal('min_rank_ic_ann_ir' in withOverride.quality_gate, false);

  // Crypto default form ALWAYS omits eval.ic_horizon so POST /api/jobs succeeds (never 400).
  const cryptoArena: MiningArenaRecord = {
    ...arena5d,
    id: 9,
    market: 'crypto',
    bar_interval: '1h',
    ic_horizon: 1,
    min_rank_ic: null,
    min_rank_ic_ann_ir: null,
    max_two_sided_turnover: null,
  };
  const cryptoDoc = parse(`
[eval]
ic_horizon = 1
[quality_gate]
min_ir = 0.8
`) as Record<string, Record<string, unknown>>;
  stripUntouchedArenaGatesFromToml(cryptoDoc, cryptoArena, {});
  assert.equal('ic_horizon' in cryptoDoc.eval, false);
  assert.equal(cryptoDoc.quality_gate.min_ir, 0.8);
});

test('JobConfigForm locks icHorizon input when bound to an arena and NewJobModal wires targetRange', () => {
  const formSrc = readFileSync(new URL('./JobConfigForm.tsx', import.meta.url), 'utf8');
  assert.ok(
    formSrc.includes('disabled={locked || !!range} value={form.icHorizon}'),
    'JobConfigForm must lock icHorizon input when range is bound',
  );
  assert.ok(
    formSrc.includes('stripUntouchedArenaGatesFromToml'),
    'JobConfigForm must strip untouched arena gates before serializing TOML',
  );
  const modalSrc = readFileSync(new URL('./NewJobModal.tsx', import.meta.url), 'utf8');
  assert.ok(
    modalSrc.includes('applyArenaDefaultsToForm'),
    'NewJobModal must apply arena defaults to form',
  );
  assert.ok(
    modalSrc.includes('extractExplicitArenaGatesFromToml'),
    'NewJobModal must preserve explicit quality_gate keys across TOML->Form switch',
  );
});

test('FactorDrawer default evaluation aligns with active 5d arena and distinguishes 1d/5d labels', () => {
  const mkEval = (id: number, ic_horizon: number): FactorEvalWithDetail => ({
    id,
    factor_id: 42,
    eval_config_hash: `h${id}`,
    data_latest_date: '2022-12-30',
    start_date: '2019-01-02',
    end_date: '2022-12-30',
    trading_days: 750,
    universe: 'all-stock',
    benchmark: '000300.SH',
    min_list_days: 60,
    neutralize: 'sector',
    exec_price: 'open',
    fee_bps: 15,
    truncation: 0.08,
    decay: 0,
    booksize: 10_000_000,
    ic_horizon,
    param_overrides_json: '{}',
    ic_periods: ic_horizon === 5 ? 150 : 750,
    ic_mean: 0.02,
    ic_ir: 0.2,
    ic_ann_ir: 1.5,
    ic_t_stat: 2.5,
    rank_ic_mean: 0.02,
    rank_ic_ir: 0.22,
    rank_ic_ann_ir: 1.6,
    rank_ic_t_stat: 2.7,
    excess_pnl: 1000,
    total_excess_return: 0.2,
    ann_excess_return: 0.08,
    ann_raw_return: 0.12,
    max_drawdown: 0.05,
    max_dd_days: 10,
    calmar: 1.5,
    win_days_ratio: 0.55,
    fitness: 0.6,
    ir: 1.4,
    avg_long_count: 200,
    avg_pool_count: 1000,
    one_sided_turnover: 0.1,
    two_sided_turnover: 0.2,
    margin_bps: 18,
    top_bottom_spread_ann: 0.08,
    monotonicity: 0.9,
    limit_up_blocked_count: 0,
    limit_up_blocked_ratio: 0,
    limit_down_blocked_count: 0,
    suspended_blocked_count: 0,
    evaluated_at: ic_horizon === 1 ? '2026-01-02T00:00:00Z' : '2026-01-01T00:00:00Z',
    detail: { yearly_breakdown: [] },
  });

  // Newer 1d eval sits at index 0; older 5d eval sits at index 1.
  const evals = [mkEval(101, 1), mkEval(100, 5)];
  assert.equal(selectDefaultFactorEval(evals, { preferredEvalId: 100, preferredIcHorizon: 5 })?.id, 100);
  assert.equal(selectDefaultFactorEval(evals, { preferredIcHorizon: 5 })?.id, 100);
  assert.equal(selectDefaultFactorEval(evals, {})?.id, 101);
  assert.notEqual(formatEvalHorizonTag(1), formatEvalHorizonTag(5));
  assert.equal(formatEvalHorizonTag(5), '5d IC');

  const drawerSrc = readFileSync(new URL('./FactorDrawer.tsx', import.meta.url), 'utf8');
  assert.ok(drawerSrc.includes('selectDefaultFactorEval'), 'FactorDrawer must use selectDefaultFactorEval');
  assert.ok(drawerSrc.includes('formatEvalHorizonTag'), 'FactorDrawer must tag historical eval buttons with horizon');

  const gpModalSrc = readFileSync(new URL('./NewGpRunModal.tsx', import.meta.url), 'utf8');
  assert.ok(gpModalSrc.includes('stripArenaGovernedGpDefaults'), 'NewGpRunModal must strip arena-governed GP defaults');
  const factorsViewSrc = readFileSync(new URL('./FactorsView.tsx', import.meta.url), 'utf8');
  assert.ok(factorsViewSrc.includes('icHorizon: activeRange.ic_horizon'), 'FactorsView must pass active arena icHorizon to FactorDrawer');
});

test('stripArenaGovernedGpDefaults removes hardcoded 1d periods and IC baselines for 5d arenas', () => {
  const cleaned = stripArenaGovernedGpDefaults({
    name: 'gp5d',
    seed: { mode: 'hybrid', source: 'arena_accepted', seed_factor_ids: [], seed_ratio: 0.3, building_block_prob: 0.4 },
    space: { field_groups: ['price_volume'], window_grid: [5, 20], constants: [1], max_ast_depth: 5, max_ast_nodes: 20, min_ast_nodes: 3 },
    evolution: {
      population_size: 50, generations: 5, rng_seed: 1, elitism_count: 2, tournament_size: 3,
      parsimony_prob: 0.7, crossover_prob: 0.65, subtree_mut_prob: 0.15, point_mut_prob: 0.12, hoist_mut_prob: 0.08,
      max_per_skeleton: 2, max_accepted: 5,
    },
    split: { evo_train_ratio: 0.7, min_val_icir_ratio: 0.4, min_val_icir: 0.5 },
    fitness: {
      min_coverage_ratio: 0.7, max_tie_ratio: 0.3, min_ic_periods: 120, min_rank_autocorr: 0.35,
      turnover_target: 0.75, turnover_penalty: 0.5, corr_threshold: 0.5, corr_penalty: 0.85,
      size_free_nodes: 10, size_penalty: 0.03,
    },
    window_probe: { enabled: true, grid: [5, 20], require_neighbor_support: true },
    quality_gate: {
      auto_flip_sign: true, min_coverage_ratio: 0.7, min_ic_periods: 200, max_limit_up_blocked_ratio: 0.05,
      min_rank_ic_mean: 0.015, min_rank_ic_ann_ir: 1.0, min_rank_ic_t_stat: 2.0, min_monotonicity_corr: 0.7,
      min_ir: 0.8, min_fitness: 0.25, min_margin_bps: 2.0, max_two_sided_turnover: 1.2,
      min_positive_year_ratio: 0.6, max_single_year_pnl_share: 0.6,
    },
    dedup_gate: {
      max_abs_rank_corr: 0.6, coarse_margin: 0.1, sample_days: 60, low_coverage_fallback: 0.5,
      allow_replace: false, replace_min_fitness_gain: 0.2, replace_max_turnover_ratio: 1.1,
    },
  });
  assert.equal('min_ic_periods' in cleaned.fitness, false);
  assert.equal('min_ic_periods' in cleaned.quality_gate, false);
  assert.equal('min_rank_ic_mean' in cleaned.quality_gate, false);
  assert.equal('min_rank_ic_ann_ir' in cleaned.quality_gate, false);
  assert.equal(cleaned.quality_gate.min_ir, 0.8);
});
