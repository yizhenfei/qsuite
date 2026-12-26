import assert from 'node:assert/strict';
import test from 'node:test';

import { ARENA_GATE_INPUT_ATTRS, parseArenaAdmissionGates } from './miningArenaForm.ts';

test('maxTurnover input constraints and validation accept arbitrary (0, 2] decimals such as 0.005', () => {
  assert.equal(ARENA_GATE_INPUT_ATTRS.maxTurnover.step, 'any');
  assert.ok(ARENA_GATE_INPUT_ATTRS.maxTurnover.min <= 0.005);
  assert.equal(ARENA_GATE_INPUT_ATTRS.maxTurnover.max, 2);

  for (const raw of ['0.0001', '0.005', '0.1', '1.25', '2']) {
    const parsed = parseArenaAdmissionGates({
      maxTurnover: raw,
      minMarginBps: '',
      minRankAutocorr: '',
    });
    assert.equal(parsed.ok, true, `expected ${raw} to be valid`);
    if (parsed.ok) {
      assert.equal(parsed.value.max_two_sided_turnover, Number(raw));
      assert.equal(parsed.value.min_margin_bps, null);
      assert.equal(parsed.value.min_rank_autocorr_1d, null);
    }
  }
});

test('parseArenaAdmissionGates rejects out-of-range and non-finite values', () => {
  for (const badTurnover of ['0', '-0.005', '2.0001', 'NaN', 'Infinity']) {
    const parsed = parseArenaAdmissionGates({
      maxTurnover: badTurnover,
      minMarginBps: '',
      minRankAutocorr: '',
    });
    assert.equal(parsed.ok, false, `expected maxTurnover=${badTurnover} to fail`);
  }

  for (const badMargin of ['-0.01', 'NaN', 'Infinity']) {
    const parsed = parseArenaAdmissionGates({
      maxTurnover: '',
      minMarginBps: badMargin,
      minRankAutocorr: '',
    });
    assert.equal(parsed.ok, false, `expected minMarginBps=${badMargin} to fail`);
  }

  for (const badAutocorr of ['-1.01', '1.01', 'NaN', 'Infinity']) {
    const parsed = parseArenaAdmissionGates({
      maxTurnover: '',
      minMarginBps: '',
      minRankAutocorr: badAutocorr,
    });
    assert.equal(parsed.ok, false, `expected minRankAutocorr=${badAutocorr} to fail`);
  }

  const validAll = parseArenaAdmissionGates({
    maxTurnover: '0.005',
    minMarginBps: '0',
    minRankAutocorr: '-1',
  });
  assert.deepEqual(validAll, {
    ok: true,
    value: {
      max_two_sided_turnover: 0.005,
      min_margin_bps: 0,
      min_rank_autocorr_1d: -1,
    },
  });
});
