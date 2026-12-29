import assert from 'node:assert/strict';
import test from 'node:test';
import { parseStyleGate, styleConstraints, styleInputs } from './styleGate.ts';

test('style limits use closed intervals, reject invalid combinations and preserve zero', () => {
  const input = styleInputs({ min_corr_vol: -0.2, max_corr_vol: 0, max_abs_corr_vol: 0.4, min_corr_size: 0.2, max_abs_corr_size: 0.2 });
  assert.deepEqual(parseStyleGate(input, 'all-stock'), { ok: true, value: {
    min_corr_vol: -0.2, max_corr_vol: 0, max_abs_corr_vol: 0.4, min_corr_size: 0.2, max_abs_corr_size: 0.2,
  } });
  for (const bad of ['-0.21', '1.01', 'NaN', '-Infinity', '0.2abc']) {
    assert.equal(parseStyleGate({ ...input, max_corr_vol: bad }, 'all-stock').ok, false);
  }
  for (const bad of ['0.19', '-0.1', '1.2']) {
    assert.equal(parseStyleGate({ ...input, max_abs_corr_size: bad }, 'all-stock').ok, false);
  }
});

test('ETF switches clear old size limits but preserve volatility, blank creates omit limits', () => {
  assert.deepEqual(parseStyleGate({}, 'all-stock'), { ok: true, value: {} });
  const input = {max_corr_size: '0.1', min_corr_vol: ' -0.2 ', max_corr_vol: ' '};
  assert.deepEqual(parseStyleGate(input, 'all-etf'), { ok: true, value: {min_corr_vol: -0.2} });
  assert.deepEqual(parseStyleGate(input, 'all-etf', true), {ok: true, value: {
    min_corr_size: null, max_corr_size: null, max_abs_corr_size: null,
    min_corr_vol: -0.2, max_corr_vol: null, max_abs_corr_vol: null,
  }});
});

test('GP rejects an empty intersection with arena limits and sends only task overrides', () => {
  const arena = { max_abs_corr_size: 0.2, min_corr_vol: 0.1 };
  assert.equal(parseStyleGate({ min_corr_size: '0.21' }, 'all-stock', false, arena).ok, false);
  assert.equal(parseStyleGate({ max_abs_corr_vol: '0.09' }, 'all-stock', false, arena).ok, false);
  assert.deepEqual(parseStyleGate({ min_corr_size: '0.2' }, 'all-stock', false, arena), {
    ok: true, value: { min_corr_size: 0.2 },
  });
});

test('proposal summaries show effective thresholds, retaining raw fallback for old proposals', () => {
  assert.deepEqual(styleConstraints({}), []);
  assert.deepEqual(styleConstraints({
    min_corr_size: -0.3, max_corr_size: 0.3, effective_max_corr_size: 0,
    max_abs_corr_size: 0.25, effective_max_abs_corr_size: 0.2,
    effective_min_corr_vol: -0.15, effective_max_corr_vol: 0.2, max_abs_corr_vol: 0.4,
  }), ['corr_size >= -0.3', 'corr_size <= 0', '|corr_size| <= 0.2', 'corr_vol >= -0.15', 'corr_vol <= 0.2', '|corr_vol| <= 0.4']);
});
