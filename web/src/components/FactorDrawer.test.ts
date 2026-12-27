import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer } from 'vite';

const first = {
  index: 0, start_time_ms: Date.UTC(2024, 11, 1), end_time_ms: Date.UTC(2024, 11, 8, 17),
  bars: 185, net_return: -0.015274, net_sharpe: -13.837, max_drawdown: 0.015709,
};
const flat = {
  index: 2, start_time_ms: Date.UTC(2024, 11, 16, 11), end_time_ms: Date.UTC(2024, 11, 24, 4),
  bars: 185, net_return: 0, net_sharpe: null, max_drawdown: 0,
};
const metrics = { total_net_return: 0.12, daily_turnover: 0.37, max_drawdown: 0.04 };
const summary = {
  id: 8, ir: 1.25, ic_horizon: 5, bar_interval: '1h', fee_bps: 0,
  start_date: '2024-12-01', end_date: '2024-12-31', universe: 'all-stock', benchmark: '000300.SH',
  detail: { yearly_breakdown: [{ year: 2024, trading_days: 22, ir: 1.5 }] },
};

function rows(html: string) {
  return [...html.matchAll(/<tr\b[^>]*>.*?<\/tr>/gs)].map(([tr]) =>
    [...tr.matchAll(/<t[dh]\b[^>]*>(.*?)<\/t[dh]>/gs)].map(([, cell]) => cell.replace(/<[^>]*>/g, ' ').trim()));
}

test('factor history and lists render stored evaluation reports', async (context) => {
  const vite = await createServer({
    root: new URL('../..', import.meta.url).pathname,
    configFile: false,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true },
    esbuild: { jsx: 'automatic' },
    // SSR 不执行 useEffect，让各组件通过原有查询函数同步读取样本。
    plugins: [{
      name: 'synchronous-factor-queries',
      enforce: 'pre',
      resolveId: (id) => id === './ui' ? '\0test-ui' : null,
      load: (id) => id === '\0test-ui' ? `
        export * from '/src/components/ui.tsx';
        export const useQuery = (read, options) => ({ data: options?.enabled === false ? undefined : read() });
      ` : null,
    }],
  });
  context.after(() => vite.close());
  const { default: Drawer } = await vite.ssrLoadModule('/src/components/FactorDrawer.tsx');
  const { default: List, SegmentComparisonCells } = await vite.ssrLoadModule('/src/components/FactorsView.tsx');
  const { default: Arena } = await vite.ssrLoadModule('/src/components/MiningArenaDetailView.tsx');
  const { api } = await vite.ssrLoadModule('/src/api/client.ts');
  const factor = { id: 7, name: 'momentum', kind: 'expr', status: 'evaluated', source: 'manual' };
  api.miningArenas = () => ({ items: [] });
  api.miningUniverses = api.miningBenchmarks = () => [];
  function drawer(evals: object[]) {
    api.factor = () => ({ factor, evals });
    return renderToStaticMarkup(createElement(Drawer, { id: factor.id, initialTab: 'evals' }));
  }
  function list(evaluation: object, market: string, inStudy: boolean, initialRangeId?: number) {
    api.factors = (query: { mining_arena_id?: number }) => {
      assert.equal(query.mining_arena_id, initialRangeId);
      return { items: [{ factor, eval: evaluation }], total: 1 };
    };
    const study = inStudy ? { market, id: 1, segments: [{ seq: 1 }], current_segment_seq: 1, phases: [] } : undefined;
    return rows(renderToStaticMarkup(createElement(List, { market, study, initialRangeId })))[1];
  }
  function crypto(subperiods: object[], net_sharpe?: number | null) {
    return { ...summary, ts_metrics_json: JSON.stringify({ metrics: { ...metrics, net_sharpe }, subperiods, daily_curve: [] }) };
  }

  await context.test('server index, UTC bounds and net return follow report order and keep full-period metrics separate', () => {
    const second = { ...first, index: 1, start_time_ms: first.end_time_ms, end_time_ms: flat.start_time_ms,
      bars: 186, net_return: 0.1, net_sharpe: 0 };
    const html = drawer([crypto([flat, first, second], null)]);
    assert.deepEqual(rows(html), [
      ['时段', 'Bar 数', '净收益', '净夏普', '最大回撤'],
      ['第 3 段 2024-12-16 11:00 UTC – 2024-12-24 04:00 UTC', '185', '0.00%', '—', '0.00%'],
      ['第 1 段 2024-12-01 00:00 UTC – 2024-12-08 17:00 UTC', '185', '-1.53%', '-13.84', '1.57%'],
      ['第 2 段 2024-12-08 17:00 UTC – 2024-12-16 11:00 UTC', '186', '10.00%', '0.00', '1.57%'],
    ]);
    assert.match(html, /总净收益 .*12\.00%/);
    assert.match(html, /日均换手 .*37\.00%/);
    assert.match(html, /2024-12-01 – 2024-12-31　费率 0 bps/);
    assert.doesNotMatch(drawer([crypto([])]), /分时段稳健性/);
  });

  await context.test('legacy labels, returns and optional turnover remain readable without borrowing the total', () => {
    const old = { label: '旧时段', start_time_ms: 0, end_time_ms: 3600000, bars: 1,
      total_net_return: 0.07, net_sharpe: null, max_drawdown: 0, daily_turnover: 0 };
    const table = rows(drawer([crypto([old, { ...first, daily_turnover: 0.02 }, flat])]));
    assert.equal(table[0].at(-1), '日均换手');
    assert.deepEqual(table[1], ['旧时段 1970-01-01 00:00 UTC – 1970-01-01 01:00 UTC', '1', '7.00%', '—', '0.00%', '0.00%']);
    assert.equal(table[2].at(-1), '2.00%');
    assert.equal(table[3].at(-1), '—');
    assert.equal(rows(drawer([crypto([old])]))[0].at(-1), '日均换手');
    assert.equal(rows(drawer([crypto([{ ...old, daily_turnover: null }])]))[0].at(-1), '最大回撤');
  });

  await context.test('only an absent Sharpe or report falls back to IR in history and both crypto lists', () => {
    for (const [item, value] of [
      [crypto([], null), '—'], [crypto([], 0), '0.00'], [crypto([], -2), '-2.00'], [crypto([]), '1.25'],
      [summary, '1.25'], [{ ...summary, ts_metrics_json: '{' }, '1.25'],
    ] as const) {
      const history = drawer([crypto([], 9), { ...item, id: 9 }]);
      assert.ok(history.includes(`净夏普 ${value}　回撤`), value);
      for (const inStudy of [false, true]) assert.equal(list(item, 'crypto', inStudy)[5], value);
    }
    const missing = drawer([{ ...summary, market: 'crypto', ts_metrics_json: null }, { ...crypto([], null), id: 9 }]);
    assert.match(missing, /净夏普 1\.25　回撤.*净夏普 —　回撤/);
    assert.doesNotMatch(missing, /5d IC/);
  });

  await context.test('comparison matches each segment by sequence and uses its own Sharpe and return', () => {
    const first = { ...crypto([], null), ir: 4.56, ann_excess_return: 0.02 };
    const next = { ...crypto([], 0), ir: -7.89, ann_excess_return: -0.03 };
    function compare(market: string, a: object, b?: object) {
      const segments = [{ seq: 1 }, { seq: 2 }];
      const history = [{ segment_seq: 1, eval: a }];
      if (b) history.unshift({ segment_seq: 2, eval: b });
      const cells = createElement(SegmentComparisonCells, { market, segments, history });
      return renderToStaticMarkup(createElement('tr', null, cells));
    }
    const html = compare('crypto', first, next);
    assert.deepEqual(rows(html)[0], ['—', '2.00%', '0.00', '-3.00%']);
    assert.match(html, /class="numeric mono muted">—<\/td>/);
    assert.deepEqual(rows(compare('crypto', next, first))[0], ['0.00', '-3.00%', '—', '2.00%']);
    assert.deepEqual(rows(compare('crypto', first))[0], ['—', '2.00%', '—', '—']);
    assert.deepEqual(rows(compare('crypto', crypto([]), { ir: -2 }))[0], ['1.25', '—', '-2.00', '—']);
    assert.deepEqual(rows(compare('cn_a', first, next))[0], ['4.56', '2.00%', '-7.89', '-3.00%']);
  });

  await context.test('arena, filtered global list and history agree even when the summary IR differs', () => {
    const data = [
      { ...crypto([], null), ir: 4.56 }, { ...crypto([], 0), ir: -7.89 },
      { ...crypto([], -2), ir: 3 }, crypto([]), { ...summary, ts_metrics_json: null, ir: -1 },
    ];
    function arena(market: string) {
      api.miningArena = () => ({ arena: { market, id: 1, status: 'active' } });
      api.miningArenaFactors = () => ({
        items: data.map((ev, i) => ({ ...factor, factor_id: i + 1, origin: 'gp', eval: ev })),
        accepted_count: data.length, rejected_count: 0, total: data.length,
      });
      const route = { arenaId: 1, subview: 'factors' };
      return rows(renderToStaticMarkup(createElement(Arena, { route }))).map((row) => row[5]);
    }
    const expected = ['—', '0.00', '-2.00', '1.25', '-1.00'];
    assert.deepEqual(arena('crypto'), ['扣费净夏普', ...expected]);
    assert.deepEqual(arena('cn_a'), ['IR', '4.56', '-7.89', '3.00', '1.25', '-1.00']);
    const history = drawer(data.map((ev, id) => ({ ...ev, id, market: 'crypto' })));
    assert.deepEqual([...history.matchAll(/净夏普 (\S+)　回撤/g)].map((match) => match[1]), expected);
    assert.deepEqual(data.map((ev) => list(ev, 'crypto', false, 1)[5]), expected);
  });

  await context.test('A-share history retains its horizon, yearly rows and IR columns', () => {
    const html = drawer([summary]);
    assert.match(html, /5d IC　IR 1\.25/);
    assert.doesNotMatch(html, /分时段稳健性|净夏普/);
    assert.deepEqual(rows(html)[1].slice(0, 4), ['2024', '22', '—', '1.50']);
    assert.equal(list(summary, 'cn_a', false)[5], '1.25');
    assert.equal(list(summary, 'cn_a', true)[6], '1.25');
    assert.match(drawer([]), /暂无评估记录/);
  });
});
