import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer } from 'vite';
import type { TaskViewDto } from '../api/types.ts';
import './FactorSetTaskProgress.test.ts';

// Load the same TSX and shared dictionary as the console without opening a port.
test('task center renders live waits and wall time from submission', async (context) => {
  const vite = await createServer({
    root: new URL('../..', import.meta.url).pathname,
    configFile: false,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true },
    esbuild: { jsx: 'automatic' },
  });
  context.after(() => vite.close());
  const { TaskSummary, TaskCenter } = await vite.ssrLoadModule('/src/components/TaskCenter.tsx');
  const now = Date.parse('2026-12-23T01:10:15Z');
  function summary(overrides: Partial<TaskViewDto> = {}, clock = now) {
    const t = {
      status: 'running',
      stage: '生成候选',
      progress: { done: 8, total: 50, unit: '轮' },
      wait_reason: 'provider_response',
      wait_started_at: '2026-12-23T01:08:10.000000000Z',
      created_at: '2026-12-23T01:00:00Z',
      started_at: '2026-12-23T01:05:00Z',
      finished_at: null,
      total_core_secs: 5271,
      ...overrides,
    };
    return renderToStaticMarkup(createElement(TaskSummary, { t, now: clock }));
  }

  const list = renderToStaticMarkup(createElement(TaskCenter, { open: () => {} }));
  assert.match(list, /等待原因.*总耗时.*累计核秒.*模型 Token.*模型费用/);
  assert.match(list, /总耗时从提交开始计算，包含排队/);
  assert.doesNotMatch(list, /预计剩余/);
  const rolling = {
    kind: 'factor_set',
    progress: { done: 2, total: 8, unit: '切片' },
    wait_reason: null,
    estimated_remaining_secs: 1260,
  } as const;
  assert.match(summary(rolling), /2 \/ 8 切片.*总耗时.*预计剩余.*约21分00秒.*近期完整切片/);
  for (const estimated_remaining_secs of [undefined, 0, -1]) {
    assert.doesNotMatch(summary({ ...rolling, estimated_remaining_secs }), /预计剩余/);
  }
  assert.doesNotMatch(summary({ ...rolling, status: 'completed' }), /预计剩余/);
  assert.doesNotMatch(summary({ ...rolling, wait_reason: 'worker' }), /预计剩余/);
  assert.doesNotMatch(summary({ ...rolling, kind: 'combine' }), /预计剩余/);
  assert.match(summary(), /运行中.*生成候选.*8 \/ 50 轮.*class="amber">等待模型响应 · 2分05秒.*10分15秒.*5,271/);
  assert.doesNotMatch(summary(), /资源可用后/);
  assert.match(summary({}, now + 1000), /等待模型响应 · 2分06秒.*10分16秒/);
  assert.match(summary({ wait_reason: 'provider', wait_started_at: '2026-12-23T01:10:08Z' }),
    /等待模型额度 · 7秒.*资源可用后自动继续/);
  for (const wait_reason of ['worker', 'memory', 'temporary_disk', 'slot'] as const) {
    assert.match(summary({ wait_reason }), /2分05秒.*已完成的进度会保留/);
  }
  assert.match(summary({ wait_reason: null }), /class="green">执行中/);
  assert.match(summary({ wait_reason: 'unknown' }), /未知等待原因/);
  for (const wait_started_at of [null, '', 'invalid']) {
    assert.match(summary({ wait_started_at }), /等待模型响应<\/span>/);
  }
  for (const created_at of ['', 'invalid']) {
    assert.match(summary({ created_at }), /总耗时<\/div><strong>—/);
  }
  assert.match(summary({ wait_started_at: '2026-12-23T02:00:00Z' }), /等待模型响应 · 0秒/);
  for (const status of ['queued', 'paused', 'pausing', 'cancelling'] as const) {
    const text = summary({ status, wait_reason: 'memory' });
    assert.match(text, /等待原因<\/div><strong>—.*10分15秒/);
    assert.doesNotMatch(text, /执行中|资源可用后/);
  }
  for (const status of ['failed', 'cancelled', 'completed'] as const) {
    for (const finished_at of [null, '', 'invalid']) {
      assert.match(summary({ status, finished_at }), /总耗时<\/div><strong>—/);
    }
    const text = summary({ status, finished_at: '2026-12-23T02:02:03Z' }, now + 7200000);
    assert.match(text, /等待原因<\/div><strong>—.*1小时02分03秒/);
    assert.doesNotMatch(text, /等待模型响应|执行中/);
  }
});
