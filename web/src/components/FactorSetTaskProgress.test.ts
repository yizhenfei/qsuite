import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer } from 'vite';
import type { TaskViewDto } from '../api/types.ts';

test('completed factor sets hide only the initial fingerprint placeholder', async (context) => {
  const vite = await createServer({
    root: new URL('../..', import.meta.url).pathname,
    configFile: false,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true },
    esbuild: { jsx: 'automatic' },
  });
  context.after(() => vite.close());
  const { TaskSummary } = await vite.ssrLoadModule('/src/components/TaskCenter.tsx');
  const initial = { done: 0, total: null, unit: '因子' };
  function summary(overrides: Partial<TaskViewDto> = {}) {
    const t = { kind: 'factor_set', status: 'completed', stage: '准备指纹', progress: initial, ...overrides };
    return renderToStaticMarkup(createElement(TaskSummary, { t, now: 0 }));
  }

  const completed = summary();
  assert.match(completed, /已完成.*阶段<\/div><strong>—<\/strong>.*进度<\/div><strong>—<\/strong>/);
  assert.doesNotMatch(completed, /准备指纹|待定|缓存|预计剩余/);
  for (const status of ['queued', 'running', 'cancelled', 'failed'] as const) {
    assert.match(summary({ status }), /准备指纹.*0 \/ 待定 因子/);
  }
  for (const done of [3, 4]) {
    const html = summary({ stage: '时点截断评测', progress: { ...initial, done, total: done } });
    assert.ok(html.includes(`${done} / ${done} 因子`));
    assert.match(html, /时点截断评测/);
  }
  assert.match(summary({ progress: { ...initial, total: 0 } }), /准备指纹.*进度<\/div><strong>0/);
  assert.match(summary({ progress: { ...initial, total: 4 } }), /准备指纹.*0 \/ 4 因子/);
  assert.match(summary({ progress: { ...initial, done: 1 } }), /准备指纹.*1 \/ 待定 因子/);
  assert.match(summary({ stage: '正交去重' }), /正交去重.*0 \/ 待定 因子/);
  assert.match(summary({ progress: { ...initial, unit: '切片' } }), /准备指纹.*0 \/ 待定 切片/);
  assert.match(summary({ kind: 'seed' }), /准备指纹.*0 \/ 待定 因子/);
});
