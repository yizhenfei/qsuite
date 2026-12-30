import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer } from 'vite';

test('CNE5 report requests and attribution display', async t => {
  const vite = await createServer({
    configFile: false, root: new URL('../..', import.meta.url).pathname,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true },
    esbuild: { jsx: 'automatic' },
    plugins: [{
      name: 'synchronous-report-queries',
      enforce: 'pre',
      resolveId: id => id === './ui' ? '\0report-ui' : null,
      load: id => id === '\0report-ui' ? `
        export * from '/src/components/ui.tsx';
        export const useQuery = read => ({ data: read() });
      ` : null,
    }],
  });
  t.after(() => vite.close());
  const { api } = await vite.ssrLoadModule('/src/api/client.ts');
  const { default: Panel } = await vite.ssrLoadModule('/src/components/BacktestCne5.tsx');
  const controller = new AbortController();
  const fetch = t.mock.method(globalThis, 'fetch', async () => Response.json({}));
  for (const benchmark of [undefined, 'none', '000300.SH']) {
    await api.studyBacktestCne5(3, 42, benchmark, controller.signal);
    const [url, init] = fetch.mock.calls.at(-1).arguments;
    const [path, params] = url.split('?');
    assert.equal(path, '/api/studies/3/backtests/report/42');
    assert.deepEqual(Object.fromEntries(new URLSearchParams(params)), {
      cne5: 'true', monthly: 'true', ...(benchmark ? { benchmark } : {}),
    });
    assert.equal(init.signal, controller.signal);
  }
  const full = {
    period: 'full', trading_days: 20, portfolio_return: 0.04, benchmark_return: 0.01, excess_return: 0.03,
    country: 0, style: -0.01, industry: 0, specific: 0.04, basis: 0, non_equity_and_cash: 0, execution: 0,
    benchmark_gap: 0, uncovered: 0, uncovered_weight: 0.05,
    styles: [{ name: 'size', exposure: -0.21, contribution: -0.01 }], industries: [],
  };
  const report = {
    full, yearly: [{ period: '2025' }], monthly: [{ period: '2025-01' }],
    benchmark: '000300.SH', manifest_id: 'sample-manifest',
    uncovered_days: [{ trade_date: '2025-01-06', weight: 0.12 }],
  };
  api.miningBenchmarks = () => [{ id: '000300.SH', name: '沪深300' }];
  api.studyBacktestCne5 = () => ({ cne5: report });
  const render = () => renderToStaticMarkup(createElement(Panel, { studyId: 3, run: 42, summary: {} }));
  const html = render();
  for (const text of ['超额收益贡献', '+3.00 个百分点', '市值', '-0.21', '-1.00', '2025-01-06',
    '12.00%', '5.00%', 'sample-manifest', '分年', '分月', '沪深300']) assert.ok(html.includes(text), text);
  api.studyBacktestCne5 = () => ({ cne5: { ...report, monthly: undefined, benchmark: null,
    full: { ...full, country: 0, style: 0, specific: 0 } } });
  const absolute = render();
  assert.match(absolute, /绝对收益贡献/);
  assert.doesNotMatch(absolute, /分月|NaN|Infinity/);
  api.studyBacktestCne5 = () => ({});
  assert.match(render(), /报告未返回 CNE5 归因/);
});
