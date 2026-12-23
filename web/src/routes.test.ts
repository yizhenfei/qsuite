import assert from 'node:assert/strict';
import test from 'node:test';
import './components/TaskCenter.test.ts';

import { defaultRouteForView, parseRoute, routePath } from './routes.ts';

test('parseRoute and routePath round-trip core console views', () => {
  const cases = [
    { view: 'studies' as const, status: 'active' as const },
    { view: 'studies' as const, status: 'completed' as const },
    { view: 'studies' as const, status: 'voided' as const },
    { view: 'studies' as const, status: 'all' as const },
    { view: 'strategies' as const, status: 'all' as const },
    { view: 'strategies' as const, status: 'ready' as const },
    { view: 'strategy' as const, strategyId: 42 },
    { view: 'mining-arena' as const, arenaId: 7, subview: 'overview' as const },
    { view: 'mining-arena' as const, arenaId: 7, subview: 'factors' as const },
    { view: 'mining-arena' as const, arenaId: 7, subview: 'models' as const },
    { view: 'tasks' as const, id: undefined },
    { view: 'tasks' as const, id: 123 },
    { view: 'workers' as const, id: undefined },
    { view: 'workers' as const, id: 'worker-a' },
    { view: 'alerts' as const },
    { view: 'autoscaler' as const },
    { view: 'maintenance' as const, tab: 'pending' as const },
    { view: 'maintenance' as const, tab: 'resolved' as const },
    { view: 'pricing' as const },
    { view: 'settings' as const },
  ];

  for (const route of cases) {
    const path = routePath(route);
    assert.deepEqual(parseRoute(path), route, `round-trip failed for ${path}`);
  }
});

test('parseRoute handles study subviews, legacy aliases, and invalid IDs', () => {
  assert.deepEqual(parseRoute('/studies/15/audit'), {
    view: 'study',
    studyId: 15,
    subview: 'audit',
    jobTab: 'running',
    factorTab: 'all',
  });
  assert.deepEqual(parseRoute('/studies/15/audit-signals'), {
    view: 'study',
    studyId: 15,
    subview: 'audit-signals',
    jobTab: 'running',
    factorTab: 'all',
  });
  assert.equal(
    routePath({
      view: 'study',
      studyId: 15,
      subview: 'audit-signals',
      jobTab: 'running',
      factorTab: 'all',
    }),
    '/studies/15/audit-signals',
  );
  assert.deepEqual(parseRoute('/studies/15/mining-seeds'), {
    view: 'study',
    studyId: 15,
    subview: 'screening-seeds',
    jobTab: 'running',
    factorTab: 'all',
  });
  assert.deepEqual(parseRoute('/studies/0'), { view: 'studies', status: 'active' });
  assert.deepEqual(parseRoute('/studies/-3'), { view: 'studies', status: 'active' });
  assert.deepEqual(parseRoute('/strategies/abc'), { view: 'strategies', status: 'all' });
  assert.deepEqual(parseRoute('/factor-library/arenas/0/factors'), {
    view: 'factor-library',
    tab: 'arenas',
  });
});

test('parseRoute and routePath preserve factor-library mining query params', () => {
  const route = {
    view: 'factor-library' as const,
    tab: 'mining' as const,
    miningKind: 'gru' as const,
    jobTab: 'queued' as const,
    arenaId: 9,
    jobId: 101,
    runId: 202,
  };
  const full = routePath(route);
  const [pathname, search = ''] = full.split('?');
  assert.deepEqual(parseRoute(pathname, search), route);

  const gpRoute = {
    view: 'factor-library' as const,
    tab: 'mining' as const,
    miningKind: 'gp' as const,
    jobTab: 'running' as const,
    arenaId: 9,
    jobId: undefined,
    runId: undefined,
    gpId: 303,
  };
  const gpFull = routePath(gpRoute);
  const [gpPath, gpSearch = ''] = gpFull.split('?');
  assert.deepEqual(parseRoute(gpPath, gpSearch), gpRoute);
});

test('defaultRouteForView resolves nested detail views cleanly', () => {
  assert.deepEqual(defaultRouteForView('study'), { view: 'studies', status: 'active' });
  assert.deepEqual(defaultRouteForView('strategy'), { view: 'strategies', status: 'all' });
  assert.deepEqual(defaultRouteForView('mining-arena'), {
    view: 'factor-library',
    tab: 'research',
  });
  assert.deepEqual(defaultRouteForView('settings'), { view: 'settings' });
});
