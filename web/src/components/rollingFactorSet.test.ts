import assert from 'node:assert/strict';
import test from 'node:test';

import type { FactorSetItemSummary, FactorSetSliceRecord } from '../api/types.ts';
import {
  computeSliceDiffs,
  filterRollingSlices,
  formatWatermarkAndSourceTags,
  isRollingFactorSet,
  segmentDisplayName,
  sortUnionItems,
  summarizeRollingSlices,
} from './rollingFactorSet.ts';

function mkSlice(overrides: Partial<FactorSetSliceRecord> & { slice_seq: number }): FactorSetSliceRecord {
  return {
    set_id: 1,
    segment_seq: 1,
    window_start: '2020-01-01',
    window_end: '2021-12-31',
    effective_date: `2022-01-0${overrides.slice_seq + 1}`,
    eval_config_hash: `h${overrides.slice_seq}`,
    factor_ids: [],
    replaced_count: 0,
    jaccard_prev: null,
    created_at: '2026-01-01T00:00:00Z',
    ...overrides,
  };
}

function mkItem(overrides: Partial<FactorSetItemSummary> & { factor_id: number }): FactorSetItemSummary {
  return {
    name: `f_${overrides.factor_id}`,
    description: null,
    ir: null,
    fitness: null,
    rank_ic_mean: null,
    rank_ic_ir: null,
    ann_excess_return: null,
    two_sided_turnover: null,
    rank_autocorr_1d: null,
    positive_year_ratio: null,
    folded_count: 0,
    has_fingerprint: false,
    active_slices: 0,
    total_slices: 3,
    ...overrides,
  };
}

test('isRollingFactorSet and segmentDisplayName handle rolling and fallback labels', () => {
  assert.equal(isRollingFactorSet({ spec: {} }), false);
  assert.equal(
    isRollingFactorSet({ spec: { rolling: { step_bars: 20, window_bars: 60, eval_horizon: 5 } } }),
    true,
  );
  const segs = [
    { seq: 1, name: '研发期' },
    { seq: 2, name: '样本外验证期' },
  ];
  assert.equal(segmentDisplayName(segs, 1), '研发期');
  assert.equal(segmentDisplayName(segs, 2), '样本外验证期');
  assert.equal(segmentDisplayName(segs, 3), '第 3 段');
});

test('computeSliceDiffs and summarizeRollingSlices compute exact rotation metrics', () => {
  const s0 = mkSlice({ slice_seq: 0, segment_seq: 1, effective_date: '2021-01-04', factor_ids: [1, 2, 3] });
  const s1 = mkSlice({
    slice_seq: 1,
    segment_seq: 1,
    effective_date: '2022-01-04',
    factor_ids: [2, 3, 4],
    replaced_count: 1,
    jaccard_prev: 0.5,
  });
  const s2 = mkSlice({
    slice_seq: 2,
    segment_seq: 2,
    effective_date: '2023-01-03',
    factor_ids: [3, 4, 5],
    replaced_count: 1,
    jaccard_prev: 0.5,
  });

  // Intentionally pass unsorted to confirm chronological sorting.
  const enriched = computeSliceDiffs([s2, s0, s1]);
  assert.deepEqual(enriched.map(s => s.slice_seq), [0, 1, 2]);
  assert.equal(enriched[0].prevSliceSeq, null);
  assert.deepEqual(enriched[0].addedIds, []);
  assert.deepEqual(enriched[0].droppedIds, []);
  assert.equal(enriched[0].retainedCount, 3);

  assert.equal(enriched[1].prevSliceSeq, 0);
  assert.deepEqual(enriched[1].addedIds, [4]);
  assert.deepEqual(enriched[1].droppedIds, [1]);
  assert.equal(enriched[1].retainedCount, 2);

  assert.equal(enriched[2].prevSliceSeq, 1);
  assert.deepEqual(enriched[2].addedIds, [5]);
  assert.deepEqual(enriched[2].droppedIds, [2]);
  assert.equal(enriched[2].retainedCount, 2);

  const summary = summarizeRollingSlices([s0, s1, s2], 5);
  assert.equal(summary.sliceCount, 3);
  assert.equal(summary.unionCount, 5);
  assert.equal(summary.firstEffective, '2021-01-04');
  assert.equal(summary.lastEffective, '2023-01-03');
  assert.equal(summary.meanSize, 3);
  assert.equal(summary.meanReplaced, 1);
  assert.equal(summary.meanJaccard, 0.5);

  const empty = summarizeRollingSlices([], 0);
  assert.equal(empty.sliceCount, 0);
  assert.equal(empty.firstEffective, null);
  assert.equal(empty.meanSize, null);
});

test('filterRollingSlices supports segment, factor reverse-lookup, text search, and ordering', () => {
  const enriched = computeSliceDiffs([
    mkSlice({ slice_seq: 0, segment_seq: 1, effective_date: '2021-01-04', factor_ids: [10, 20] }),
    mkSlice({ slice_seq: 1, segment_seq: 2, effective_date: '2022-01-04', factor_ids: [20, 30] }),
  ]);
  const factorMap = new Map([
    [10, { name: 'momentum_alpha' }],
    [20, { name: 'shared_beta' }],
    [30, { name: 'reversal_gamma' }],
  ]);
  const segmentNames = new Map([
    [1, '研发期'],
    [2, '样本外验证期'],
  ]);

  assert.deepEqual(
    filterRollingSlices(enriched, { desc: true }).map(s => s.slice_seq),
    [1, 0],
  );
  assert.deepEqual(
    filterRollingSlices(enriched, { desc: false }).map(s => s.slice_seq),
    [0, 1],
  );
  assert.deepEqual(
    filterRollingSlices(enriched, { segmentSeq: 2 }).map(s => s.slice_seq),
    [1],
  );
  assert.deepEqual(
    filterRollingSlices(enriched, { factorId: 10 }).map(s => s.slice_seq),
    [0],
  );
  assert.deepEqual(
    filterRollingSlices(enriched, { search: 'reversal', factorMap, segmentNames }).map(s => s.slice_seq),
    [1],
  );
  assert.deepEqual(
    filterRollingSlices(enriched, { search: '#10', factorMap, segmentNames }).map(s => s.slice_seq),
    [0],
  );
  assert.deepEqual(
    filterRollingSlices(enriched, { search: '样本外', factorMap, segmentNames }).map(s => s.slice_seq),
    [1],
  );
});

test('sortUnionItems sorts by active_slices, ir, and fitness with nullable metrics last', () => {
  const items = [
    mkItem({ factor_id: 1, active_slices: 1, ir: 2.5, fitness: 1.9 }),
    mkItem({ factor_id: 2, active_slices: 3, ir: 1.2, fitness: 2.4 }),
    mkItem({ factor_id: 3, active_slices: 2, ir: null, fitness: null }),
  ];

  assert.deepEqual(sortUnionItems(items, 'active_desc').map(i => i.factor_id), [2, 3, 1]);
  assert.deepEqual(sortUnionItems(items, 'ir_desc').map(i => i.factor_id), [1, 2, 3]);
  assert.deepEqual(sortUnionItems(items, 'fitness_desc').map(i => i.factor_id), [2, 1, 3]);
});

test('formatWatermarkAndSourceTags formats watermark mode, max cutoff, and source filters', () => {
  assert.deepEqual(formatWatermarkAndSourceTags({}), []);
  assert.deepEqual(
    formatWatermarkAndSourceTags({
      rolling: { step_bars: 20, window_bars: 60, eval_horizon: 5, watermark_mode: 'segment_end' },
      max_discovery_end_date: '2024-12-31',
      sources: ['llm', 'gp'],
      exclude_sources: ['manual'],
    }),
    ['水印：按样本段截止日', '水印 ≤ 2024-12-31', '仅来源：LLM 挖掘 / GP 演化', '排除来源：人工'],
  );
  assert.deepEqual(
    formatWatermarkAndSourceTags({
      rolling: { step_bars: 20, window_bars: 60, eval_horizon: 5, watermark_mode: 'slice_end' },
      include_field_groups: ['intraday', 'flow_margin'],
      exclude_field_groups: ['event'],
      field_group_quotas: {
        intraday: { min: 10, max_ratio: 0.6 },
        ohlcv: { min_ratio: 0.125, max: 20 },
        fundamental: { min_ratio: 0.004, max_ratio: 0.29 },
        event: { min_ratio: 0.00004, max_ratio: 0.99999 },
        ownership: { min_ratio: 0.3, max_ratio: 1 },
        etf: { min_ratio: 4e-7 },
      },
    }),
    [
      '水印：按切片截止日',
      '仅族系：日内高频 / 资金流/两融',
      '排除族系：事件公告',
      '族系配额：日内高频(≥10,≤60%) · 日频量价(≤20,≥12.5%) · 财务基本面(≥0.4%,≤29%) · 事件公告(≥0.004%,≤99.999%) · 股权属性(≥30%,≤100%) · ETF 份额(≥0.00004%)',
    ],
  );
});
