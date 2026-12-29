import assert from 'node:assert/strict';
import test from 'node:test';
import {
  archivedScope, gruRunScope, predictionLabel, presetSpec, scopeChoices, screeningError, screeningMode,
  setScreeningMode, setTrainingScope, supportsScope,
} from './scopeUniverse.ts';

const segment = { start_date: '2022-01-04', end_date: '2024-12-31' };

test('only an all-stock study can select an index with constituent coverage', () => {
  assert.ok(supportsScope({ market: 'cn_a', universe: 'all-stock' }));
  assert.ok(!supportsScope({ market: 'cn_a', universe: '000300.SH' }));
  assert.ok(!supportsScope({ market: 'cn_a', universe: 'all-etf' }));
  assert.ok(!supportsScope({ market: 'crypto', universe: 'all-stock' }));
  assert.ok(!supportsScope(undefined));
  const monthly = { id: '000852.SH', name: '中证1000', coverage_start: '2014-10-31', monthly_approximation: true };
  const options = scopeChoices([
    { id: 'all-stock', name: '股票', coverage_start: null, monthly_approximation: false },
    { id: 'all-etf', name: 'ETF', coverage_start: null, monthly_approximation: false },
    { id: '000001.SH', name: '仅有日线', coverage_start: null, monthly_approximation: false },
    monthly,
  ]);
  assert.deepEqual(options.map(item => item.id), ['', monthly.id]);
  assert.deepEqual(options[1], monthly);
});

test('scoped rebuilds keep the window and scope when applying presets and changing screening mode', () => {
  const original = {
    parent_set_id: 7, scope_universe: '000906.SH', accepted_only: true,
    eval_start: '2023-01-01', min_ir: 0.8, max_factors: 20,
  };
  assert.equal(screeningMode(original), 'window');
  const preset = presetSpec(original, { min_fitness: 0.5 });
  assert.equal(preset.scope_universe, original.scope_universe);
  assert.equal(preset.eval_start, original.eval_start);
  assert.equal(preset.min_ir, undefined);
  assert.equal(preset.min_fitness, 0.5);
  const rolling = setScreeningMode(preset, 'rolling');
  assert.equal(rolling.eval_start, undefined);
  assert.equal(rolling.rolling?.auto_import_global, false);
  assert.equal(screeningMode(rolling), 'rolling');
  const cleared = presetSpec(rolling, {});
  assert.deepEqual(cleared.rolling, rolling.rolling);
  assert.equal(cleared.scope_universe, original.scope_universe);
  assert.equal(cleared.parent_set_id, 7);
  assert.equal(cleared.accepted_only, true);
  assert.equal(cleared.max_factors, 20);
  assert.equal(cleared.min_fitness, undefined);
  const window = setScreeningMode(cleared, 'window');
  assert.equal(window.rolling, undefined);
  assert.ok(screeningError(window, 'window', segment));
  assert.ok(screeningError(window, 'static', segment));
  assert.equal(screeningError({ ...window, eval_start: '2024-01-01' }, 'window', segment), undefined);
  assert.equal(screeningError({ ...window, eval_end: '2024-10-01' }, 'window', segment), undefined);
  assert.ok(screeningError({ ...window, eval_start: segment.end_date }, 'window', segment));
  assert.ok(screeningError({ ...window, eval_end: segment.start_date }, 'window', segment));
  assert.equal(screeningMode({ scope_universe: null }), 'static');
});

test('changing input sets replaces stale scopes without losing valid sample-filter options', () => {
  const original = { scope_universe: '000906.SH', predict_scope: 'all' as const, label_horizon: 10 };
  const inherited = setTrainingScope(original, '000852.SH');
  assert.equal(inherited.scope_universe, '000852.SH');
  assert.equal(inherited.predict_scope, 'all');
  assert.equal(original.scope_universe, '000906.SH');
  assert.match(predictionLabel(inherited), /全市场/);
  assert.match(predictionLabel({ scope_universe: '000852.SH' }), /000852.SH/);
  assert.deepEqual(setTrainingScope(inherited, null), { label_horizon: 10 });
  assert.deepEqual(setTrainingScope({ ...original, sample_filter: { exclude_st: true } }, ''), {
    label_horizon: 10, predict_scope: 'all', sample_filter: { exclude_st: true },
  });
});

test('archived selection survives a missing set and may differ from the training universe', () => {
  const config = { scope_universe: '000906.SH' };
  assert.deepEqual(archivedScope(config, 'all-stock'), {
    selection: '全市场 A 股', training: '000906.SH', prediction: '000906.SH 内合格股票',
  });
  assert.equal(archivedScope(config, '000906.SH')?.selection, '000906.SH');
  assert.equal(archivedScope(config)?.selection, '未记录');
  assert.equal(archivedScope({}), undefined);
});

test('GRU run details read both training and search configurations without mislabeling older runs', () => {
  for (const key of ['train', 'mine.walk_forward']) {
    const saved = gruRunScope(`factor_set_id = 9\n[${key}]\nscope_universe = "000906.SH"\npredict_scope = "all"`);
    assert.equal(saved?.scope_universe, '000906.SH');
    assert.equal(saved?.predict_scope, 'all');
  }
  assert.equal(gruRunScope('[mine.walk_forward]\ntrain_window = 250'), undefined);
  assert.equal(gruRunScope('broken = [ '), undefined);
});
