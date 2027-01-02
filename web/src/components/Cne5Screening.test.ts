import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer } from 'vite';
import { clearCne5, cne5Error, listScreen, setScreen, usesCne5 } from './cne5Filters.ts';

const pure = 'pure_rank_ic_ann_ir_5d' as const;
const bounds = {
  max_r2_total: 0, max_r2_style: 1, min_pure_rank_ic_ann_ir_5d: -1.25,
  min_abs_pure_rank_ic_ann_ir_5d: 0,
};
const preference = { cne5_ret_kind: 'c2c' as const };

test('CNE5 thresholds preserve zero and signed ICIR and reject invalid values', () => {
  assert.equal(cne5Error(bounds), undefined);
  assert.equal(usesCne5({ max_r2_total: 0 }), true);
  for (const value of [-0.01, 1.01]) {
    assert.match(cne5Error({ max_r2_total: value })!, /总解释度上限/);
    assert.match(cne5Error({ max_r2_style: value })!, /纯风格解释度上限/);
  }
  assert.match(cne5Error({ min_abs_pure_rank_ic_ann_ir_5d: -1 })!, /不能为负数/);
  for (const n of [NaN, Infinity, -Infinity]) {
    assert.match(cne5Error({ min_pure_rank_ic_ann_ir_5d: n })!, /请填写有效/);
  }
});

test('list and set requests attach the return kind only for an active diagnostic', () => {
  const list = listScreen({ ...bounds, ...preference }, 'fitness');
  assert.deepEqual(JSON.parse(list.filter!), bounds);
  assert.equal(list.cne5_ret_kind, 'c2c');
  assert.deepEqual(listScreen(preference, 'fitness'), { filter: undefined, cne5_ret_kind: undefined });
  for (const sort of ['r2_total', 'r2_style', pure, 'ic_retention_5d'] as const) {
    assert.deepEqual(listScreen(preference, sort), { filter: undefined, ...preference });
  }
  const base = { include_ids: [18], exclude_ids: [19], max_factors: 8, accepted_only: true };
  const screen = { ...base, ...preference, sort_by: pure };
  assert.deepEqual(setScreen(screen, true), screen);
  assert.deepEqual(setScreen({ ...base, ...preference }, true), base);
  assert.deepEqual(setScreen({ ...screen, ...bounds }, false), base);
  assert.deepEqual(clearCne5({ ...screen, ...bounds, sort_by: 'fitness' }), { ...base, sort_by: 'fitness' });
  assert.equal(screen.sort_by, pure);
});

const study = {
  id: 3, market: 'cn_a', universe: '000905.SH', current_segment_seq: 1, phases: [],
  segments: [{ seq: 1, name: '样本一', start_date: '2020-01-01', end_date: '2024-12-31' }],
};
const rolling = { window_bars: 252, step_bars: 20, eval_horizon: 5 };
const coverage = { ret_kind: 'c2c', candidate_count: 8, evaluated_count: 8, invalid_count: 1 };
const metrics = { r2_total_mean: 0.28, r2_style_mean: 0, pure_rank_ic_ann_ir_5d: -1.27, ic_retention_5d: null };

test('CNE5 study screens and member diagnostics', async t => {
  const vite = await createServer({
    root: new URL('../..', import.meta.url).pathname, configFile: false,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true }, esbuild: { jsx: 'automatic' },
  });
  t.after(() => vite.close());
  const { default: List } = await vite.ssrLoadModule('/src/components/FactorsView.tsx');
  const { default: Modal } = await vite.ssrLoadModule('/src/components/NewFactorSetModal.tsx');
  const { default: Panel } = await vite.ssrLoadModule('/src/components/RollingFactorSetPanel.tsx');
  const { MemberTable } = await vite.ssrLoadModule('/src/components/FactorSetTables.tsx');
  const { Cne5Status } = await vite.ssrLoadModule('/src/components/Cne5Screening.tsx');
  const { formatFactorSetRules } = await vite.ssrLoadModule('/src/components/combine.ts');
  const list = (context?: typeof study) => renderToStaticMarkup(createElement(List, { study: context }));
  const modal = (initialSpec = {}, context = study) => renderToStaticMarkup(createElement(Modal, {
    study: context, sets: [], evaluatedExprCount: 8, acceptedExprCount: 3, initialSpec,
  }));

  await t.test('only stock studies expose the four controls and diagnostic sorts', () => {
    const html = list(study);
    assert.equal(html.match(/type="number"/g)?.length, 4);
    assert.match(html, /应用筛选/);
    for (const sort of ['r2_total', 'r2_style', pure, 'ic_retention_5d']) {
      assert.ok(html.includes('value="' + sort + '"'));
    }
    assert.doesNotMatch(list(), /风格与纯 Alpha/);
    for (const context of [{ ...study, market: 'crypto' }, { ...study, universe: 'all-etf' }]) {
      assert.doesNotMatch(list(context), /风格与纯 Alpha|纯 ICIR/);
      assert.doesNotMatch(modal({ sort_by: pure, ...bounds }, context), /风格与纯 Alpha|纯 ICIR/);
    }
  });

  await t.test('only static sets offer an update preview action', () => {
    const spec = { sort_by: pure, ...preference, ...bounds };
    const html = modal(spec);
    assert.match(html, /更新预览/);
    assert.match(html, /value="c2c" selected/);
    assert.match(html, /value="pure_rank_ic_ann_ir_5d" selected/);
    assert.match(html, /value="-1.25"/);
    for (const mode of [{ eval_start: '2021-01-01' }, { rolling }]) {
      const asyncHtml = modal({ ...spec, ...mode });
      assert.match(asyncHtml, /提交后台建集/);
      assert.match(asyncHtml, /纯风格解释度上限/);
      assert.doesNotMatch(asyncHtml, /更新预览|正在预览/);
    }
    assert.deepEqual(formatFactorSetRules(spec), ['收盘至收盘', '总解释度 ≤ 0%', '纯风格解释度 ≤ 100%',
      '5 日纯 ICIR ≥ -1.25', '5 日纯 ICIR 绝对值 ≥ 0', '按 5 日纯 ICIR 优先']);
  });

  await t.test('pending progress replaces results and invalid values remain distinct from zero', () => {
    const progress = renderToStaticMarkup(createElement(Cne5Status, {
      coverage, selected: 2, progress: { completed: 3, total: 7 },
    }));
    assert.match(progress, /正在自动补算缺失诊断\s+3 \/ 7/);
    assert.doesNotMatch(progress, /已诊断|符合条件/);
    const items = [{ factor_id: 11, name: '量价', cne5: metrics }];
    const table = renderToStaticMarkup(createElement(MemberTable, { items, showCne5: true }));
    assert.match(table, /28\.00%<\/td>.*>0\.00%<\/td>.*>-1\.27<\/td><td[^>]*>—<\/td>/);
    assert.doesNotMatch(renderToStaticMarkup(createElement(MemberTable, { items })), /纯 ICIR|28\.00%/);
  });

  await t.test('rolling rows use the selected window and never borrow union or earlier diagnostics', () => {
    const slices = [0, 1].map(seq => ({
      set_id: 2, slice_seq: seq, segment_seq: 1, factor_ids: [11], replaced_count: 0,
      window_start: '2022-01-03', window_end: '2023-01-03', effective_date: '2023-01-0' + (4 + seq),
      cne5: { coverage, members: { 11: seq ? metrics : { ...metrics, pure_rank_ic_ann_ir_5d: 3.14 } },
        summary: { r2_total_mean: { mean: 0.28 }, pure_rank_ic_ann_ir_5d: { p50: seq ? -1.27 : 3.14 } } },
    }));
    const detail = { id: 2, factor_count: 1, spec: { rolling, sort_by: pure }, slices,
      items: [{ factor_id: 11, name: '量价', cne5: { ...metrics, pure_rank_ic_ann_ir_5d: 9.45 } }] };
    const html = renderToStaticMarkup(createElement(Panel, { study, detail }));
    assert.match(html, /已诊断 8 \/ 8/);
    assert.match(html, /所需指标无有效值 1 项/);
    assert.match(html, /总解释度均值 28\.00%/);
    assert.match(html, /5 日纯 ICIR 中位数 -1\.27/);
    assert.match(html, />-1\.27<\/td>/);
    assert.doesNotMatch(html, /3\.14|9\.45/);
  });
});
