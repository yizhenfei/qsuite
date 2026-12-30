import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer } from 'vite';

const study = {
  id: 8, status: 'active', universe: '000905.SH', market: 'cn_a', current_segment_seq: 2,
  segments: [1, 2, 3].map(seq => ({ seq, name: '阶段' + seq, start_date: '2020-01-01' })),
};
const path = '/studies/8/factors/6/cne5';
const vector = Array(10).fill(null);
const report = {
  status: 'completed', segment_seq: 2, start_date: '2020-01-02', end_date: '2020-01-06',
  universe: '000905.SH', cne5_spec_version: 'test_v2',
  summary: {
    valid_days: 3, avg_coverage: 0.935, r2_total_mean: 0.25, r2_style_mean: null,
    exp_mean: [-0.225, ...vector.slice(1)], exp_tstat: [1.34, ...vector.slice(1)],
    pure_rank_ic_5d: 0.0168, pure_rank_ic_ann_ir_5d: 0.89, ic_retention_5d: null,
    extra: { exp_std: vector, head_exposures: vector, top_industries: [[801780, -0.117]],
      raw_rank_ic_ann_ir: [0, 1.83, null], ridge_days: 2 },
  },
  daily: [0.03, null, -0.01].map((fm_ret, i) => ({
    fm_ret, date: ['2020-01-02', '2020-01-03', '2020-01-06'][i],
    styles: Array(10).fill(i / 10), r2_total: 0.5, raw_ic_1d: null, pure_ic_1d: 0,
  })),
};

test('factor CNE5 drawer', async t => {
  const vite = await createServer({
    root: new URL('../..', import.meta.url).pathname, configFile: false,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true }, esbuild: { jsx: 'automatic' },
    plugins: [{
      name: 'factor-cne5-snapshots', enforce: 'pre',
      resolveId: id => id === './ui' ? '\0factor-ui' : null,
      load: id => id === '\0factor-ui' ? `
        export * from '/src/components/ui.tsx';
        import { api } from '/src/api/client.ts';
        export const useQuery = (read, opts) => ({
          data: opts?.enabled === false ? undefined : opts?.interval ? api.snapshot : read(),
        });
      ` : null,
    }],
  });
  t.after(() => vite.close());
  const { default: Drawer } = await vite.ssrLoadModule('/src/components/FactorDrawer.tsx');
  const { api } = await vite.ssrLoadModule('/src/api/client.ts');
  const { readDiagnosis, pollDiagnosis, submitDiagnosis } = await vite.ssrLoadModule('/src/api/factorCne5.ts');
  api.miningArenas = () => ({ items: [] });
  api.miningUniverses = api.miningBenchmarks = () => [];
  api.factor = () => ({ factor: { id: 6, kind: 'expr', status: 'evaluated' }, evals: [] });
  api.study = () => ({ study });
  function drawer(props = {}, role = 'research', snapshot: object = { status: 'missing' }) {
    api.authMe = () => ({ authenticated: true, role });
    api.snapshot = snapshot;
    return renderToStaticMarkup(createElement(Drawer, {
      id: 6, studyId: 8, study, initialTab: 'cne5', ...props,
    }));
  }

  await t.test('only stock studies show the tab, including studyId-only entry points', () => {
    for (const props of [{ studyId: undefined }, { market: 'crypto' },
      { study: { ...study, market: 'crypto' } }, { study: { ...study, universe: 'all-etf' } }]) {
      assert.doesNotMatch(drawer({ ...props, initialTab: 'evals' }), /风格与纯 Alpha/);
    }
    assert.match(drawer({ study: undefined }), /风格与纯 Alpha/);
    assert.doesNotMatch(drawer(), /阶段3|平均风格载荷/);
    assert.match(drawer(), /阶段1/);
  });

  await t.test('only active study writers can submit or cancel an allowed task', () => {
    for (const role of ['research', 'admin']) assert.match(drawer({}, role), /运行 CNE5 诊断/);
    assert.doesNotMatch(drawer({}, 'readonly'), /运行 CNE5 诊断/);
    assert.doesNotMatch(drawer({ study: { ...study, status: 'completed' } }), /运行 CNE5 诊断/);
    const task = { task_id: 15, status: 'running', allowed_actions: ['cancel'] };
    assert.match(drawer({}, 'research', { task }), /取消诊断/);
    assert.doesNotMatch(drawer({}, 'readonly', { task }), /取消诊断/);
    assert.doesNotMatch(drawer({}, 'admin', { task: { ...task, allowed_actions: [] } }), /取消诊断/);
    assert.match(drawer({}, 'research', { task: { ...task, status: 'failed', error_message: '缺少暴露表' } }), /缺少暴露表/);
    assert.match(drawer({}, 'admin', { task: { ...task, status: 'cancelled' } }), /重新运行/);
  });

  await t.test('readers see real values, gaps in FM returns and optional curves', () => {
    const html = drawer({}, 'readonly', report);
    for (const text of ['93.50%', '-0.225', '1.34', '银行', '-0.117', '0.0168', '1.83', '2.00%', 'test_v2']) {
      assert.ok(html.includes(text), text);
    }
    assert.match(html, /stroke="var\(--green\)" d="M[^"]+M/);
    assert.doesNotMatch(html, /NaN|Infinity|运行 CNE5/);
    assert.match(drawer({}, 'readonly', { ...report, daily: undefined }), /暂无逐日数据/);
  });

  await t.test('POST and task polling use the same scope and fetch daily after completion', async ctx => {
    const calls: string[] = [];
    const signal = new AbortController().signal;
    const responses = [{ status: 'missing' }, { task_id: 15, status: 'queued', factor_id: 6 },
      { status: 'running' }, { status: 'completed' }, report, { status: 'completed', summary: report.summary, factor_id: 6 }, report];
    ctx.mock.method(globalThis, 'fetch', async (url: string, init: RequestInit) => {
      calls.push(url);
      if (init.method === 'POST') assert.deepEqual(JSON.parse(String(init.body)), { ret_kind: 'c2c', segment: 2 });
      else assert.equal(init.signal, signal);
      return Response.json(responses.shift());
    });
    const read = (id?: number) => readDiagnosis(path, 'c2c', 2, id, signal);
    assert.deepEqual(await read(), { status: 'missing' });
    const job = await submitDiagnosis(path, 'c2c', 2);
    assert.ok(pollDiagnosis(await read(job.task_id)) > 0);
    assert.deepEqual(await read(job.task_id), report);
    for (const status of ['failed', 'cancelled']) assert.equal(pollDiagnosis({ task: { status } }), undefined);
    const cached = await submitDiagnosis(path, 'c2c', 2);
    assert.deepEqual(await read(cached.task_id), report);
    assert.equal(pollDiagnosis(report), undefined);
    const post = '/api' + path, get = post + '?ret_kind=c2c&daily=true&segment=2';
    assert.deepEqual(calls, [get, post, '/api/tasks/15', '/api/tasks/15', get, post, get]);
  });
});
