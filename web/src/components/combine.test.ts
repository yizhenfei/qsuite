import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

import type { CombineConfig, StudyFactorSetRecord } from '../api/types.ts';
import {
  canRefillCombineRun,
  formatCombineRowSchedule,
  formatFactorSetLineage,
  isFixedWeightsCombine,
  isZeroParamCombine,
} from './combineMeta.ts';

function baseConfig(overrides: Partial<CombineConfig> = {}): CombineConfig {
  return {
    window_mode: 'rolling',
    train_window: 240,
    valid_window: 40,
    retrain_every: 20,
    embargo_days: 6,
    label_horizon: 5,
    label_mode: 'cs_rank',
    preprocess: 'cs_zscore',
    label_neutralize: 'none',
    sample_weight_mode: 'uniform',
    lgbm: {
      objective: 'regression',
      num_boost_round: 200,
      early_stopping_rounds: 30,
      learning_rate: 0.05,
      num_leaves: 31,
      max_depth: 5,
      min_data_in_leaf: 50,
      feature_fraction: 0.8,
      bagging_fraction: 0.8,
      bagging_freq: 1,
      lambda_l1: 0,
      lambda_l2: 1,
      seed: 42,
    },
    ...overrides,
  };
}

test('fixed_weights runs hide training window params (240/40/20) and disable modal refill', () => {
  const fw = baseConfig({
    preprocess: 'cs_rank',
    linear: {
      method: 'fixed_weights',
      loss: 'squared',
      alpha: 1,
      valid_metric: 'rank_ic',
      l1_ratio: 0,
      standardize_features: true,
      fit_intercept: true,
      min_valid_feature_ratio: 0,
      max_iter: 1000,
      tol: 1e-7,
      weights: { '10': 0.7, '20': 0.3 },
      missing_policy: 'renormalize',
    },
  });
  assert.equal(isFixedWeightsCombine(fw), true);
  assert.equal(isZeroParamCombine(fw), true);
  assert.equal(canRefillCombineRun({ combine_config: fw }), false);

  const schedule = formatCombineRowSchedule(fw);
  assert.equal(schedule.primary, '固定权重 · 截面排名');
  assert.equal(schedule.secondary, '缺失重归一化 · 零参数全段');
  assert.ok(!`${schedule.primary} ${schedule.secondary}`.includes('240'));
  assert.ok(!`${schedule.primary} ${schedule.secondary}`.includes('20 日'));

  const jobsSrc = readFileSync(new URL('./CombineJobsView.tsx', import.meta.url), 'utf8');
  assert.ok(jobsSrc.includes('!canRefillCombineRun(r)'));
  assert.ok(jobsSrc.includes('!isZeroParamCombine(c)'));
  assert.ok(jobsSrc.includes('formatCombineRowSchedule(c)'));
});

test('regularized linear and lgbm runs keep refill enabled and training window visible', () => {
  const lgbm = baseConfig();
  assert.equal(isFixedWeightsCombine(lgbm), false);
  assert.equal(isZeroParamCombine(lgbm), false);
  assert.equal(canRefillCombineRun({ combine_config: lgbm }), true);

  const schedule = formatCombineRowSchedule(lgbm);
  assert.ok(schedule.primary.includes('5 日'));
  assert.ok(schedule.secondary.includes('240 日'));
  assert.ok(schedule.secondary.includes('20 日'));
});

test('factor set lineage distinguishes current arena snapshots from pinned rolling inputs', () => {
  const fixed = { source_kind: 'manual', snapshot_version: 2, source_arena_ids: [6, 7] } as StudyFactorSetRecord;
  const rolling = { source_kind: 'derived', parent_set_id: 42, spec: {
    rolling: { auto_import_global: false }, parent_snapshot_version: 1, accepted_only: true,
  } } as StudyFactorSetRecord;
  assert.equal(formatFactorSetLineage(fixed), '靶场 #6、#7 · 快照 v2');
  assert.equal(formatFactorSetLineage(rolling), '因子集 #42 · 快照 v1（仅已采纳） · 滚动筛选');
  assert.equal(formatFactorSetLineage({ ...fixed, snapshot_version: undefined }), '手动挑选');
});
