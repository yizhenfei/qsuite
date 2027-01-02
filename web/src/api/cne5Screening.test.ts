import assert from 'node:assert/strict';
import test from 'node:test';
import { withCne5Diagnostics } from './cne5Screening.ts';

const pending = (ids: number[], missing = ids.length) => ({
  cne5_pending: { study_id: 3, segment: 1, ret_kind: 'c2c', factor_ids: ids, missing_count: missing },
});
const batch = { tasks: [{ task_id: 49 }] };
const backfill = '/studies/3/factors/cne5-backfill';

function sequence(...responses: unknown[]) {
  const calls: { path: string; method: string; body?: unknown }[] = [];
  const request = async <T>(path: string, options: RequestInit = {}) => {
    calls.push({ path, method: options.method ?? 'GET', body: options.body && JSON.parse(String(options.body)) });
    const next = responses.shift();
    assert.notEqual(next, undefined, 'unexpected retry');
    if (next instanceof Error) throw next;
    return next as T;
  };
  return { request, calls };
}

test('screen reruns the same list after each pending batch, including a concurrent cache hit', async () => {
  const page = { total: 2, items: [{ id: 9 }, { id: 11 }] };
  const { calls, request } = sequence(pending([9], 2), batch, { status: 'completed' },
    pending([11]), { tasks: [] }, page);
  const counts: number[][] = [];
  const result = await withCne5Diagnostics(request, 3, '/factors?limit=2', undefined, undefined,
    p => counts.push([p.completed, p.total]));
  assert.deepEqual(result, page);
  assert.deepEqual(counts, [[0, 2], [1, 2], [1, 2], [2, 2]]);
  assert.deepEqual(calls.map(c => c.path), ['/factors?limit=2', backfill, '/tasks/49',
    '/factors?limit=2', backfill, '/factors?limit=2']);
  assert.deepEqual(calls[1].body, { segment: 1, ret_kind: 'c2c', factor_ids: [9], apply: true });
  assert.equal(calls[0].method, 'GET');
  assert.equal(calls[1].method, 'POST');
});

test('create retries only an explicit pending response and returns a queued build as-is', async () => {
  const created = { status: 'queued', build_task_id: 14 };
  const { request, calls } = sequence(pending([9]), batch, { status: 'completed' }, created);
  const spec = { name: 'study_set', spec: { max_r2_total: 0.25 } };
  assert.equal(await withCne5Diagnostics(request, 3, '/studies/3/factor-sets', spec), created);
  assert.deepEqual(calls[0], calls[3]);
  assert.equal(calls[0].method, 'POST');
  const failure = sequence(new Error('timeout'));
  await assert.rejects(withCne5Diagnostics(failure.request, 3, '/studies/3/factor-sets', spec), /timeout/);
  assert.equal(failure.calls.length, 1);
});

test('do not retry a failed, paused, malformed or stale diagnostic', async () => {
  for (const status of ['failed', 'cancelled', 'paused']) {
    const { request, calls } = sequence(pending([9]), batch, { status, error_message: 'reason' });
    await assert.rejects(withCne5Diagnostics(request, 3, '/factors'), /#49.*reason/);
    assert.equal(calls.length, 3);
  }
  const stale = sequence(pending([9]), { tasks: [] }, pending([9]));
  await assert.rejects(withCne5Diagnostics(stale.request, 3, '/factors'), /未得到匹配/);
  for (const [study, p] of [[42, pending([9])], [3, pending([])], [3, pending([7, 7])]] as const) {
    const { request, calls } = sequence(p);
    await assert.rejects(withCne5Diagnostics(request, study, '/factors'), /CNE5/);
    assert.equal(calls.length, 1);
  }
});

test('abort a superseded preview before submitting diagnostics', async () => {
  const { request, calls } = sequence(pending([7]));
  const control = new AbortController();
  await assert.rejects(withCne5Diagnostics(request, 3, '/preview', {}, control.signal, () => control.abort()),
    { name: 'AbortError' });
  assert.equal(calls.length, 1);
});
