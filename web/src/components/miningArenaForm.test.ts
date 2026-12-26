import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

import { ARENA_GATE_INPUT_ATTRS, parseArenaAdmissionGates } from './miningArenaForm.ts';

test('admission gate inputs use text + decimal inputMode so browsers never swallow Infinity/NaN/abc to empty string', () => {
  for (const [field, attrs] of Object.entries(ARENA_GATE_INPUT_ATTRS)) {
    assert.equal(attrs.type, 'text', `${field} must use type="text"`);
    assert.equal(attrs.inputMode, 'decimal', `${field} must use inputMode="decimal"`);
    assert.equal(attrs.placeholder, '不限', `${field} should preserve placeholder`);
  }

  // Guard against regressing MiningArenaModal.tsx back to type="number" on admission gate fields.
  const modalSource = readFileSync(new URL('./MiningArenaModal.tsx', import.meta.url), 'utf8');
  for (const key of ['maxTurnover', 'minMarginBps', 'minRankAutocorr']) {
    const spread = `{...ARENA_GATE_INPUT_ATTRS.${key}}`;
    assert.ok(modalSource.includes(spread), `MiningArenaModal.tsx must spread ${spread}`);
    assert.ok(
      !modalSource.includes(`type="number" ${spread}`),
      `MiningArenaModal.tsx must not pair type="number" with ${spread}`,
    );
  }
});

test('maxTurnover validation accepts arbitrary (0, 2] decimals such as 0.005', () => {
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

test('pasting Infinity, NaN, or non-numeric text is rejected without dispatching a request; explicit empty clears to null', () => {
  const submitGuard = (inputs: { maxTurnover: string; minMarginBps: string; minRankAutocorr: string }) => {
    let requestSent = false;
    let payload: unknown = null;
    const parsed = parseArenaAdmissionGates(inputs);
    if (parsed.ok) {
      requestSent = true;
      payload = parsed.value;
    }
    return { parsed, requestSent, payload };
  };

  for (const bad of ['Infinity', '-Infinity', 'NaN', 'abc', '0.88abc']) {
    for (const inputs of [
      { maxTurnover: bad, minMarginBps: '15', minRankAutocorr: '0.5' },
      { maxTurnover: '0.88', minMarginBps: bad, minRankAutocorr: '0.5' },
      { maxTurnover: '0.88', minMarginBps: '15', minRankAutocorr: bad },
    ]) {
      const result = submitGuard(inputs);
      assert.equal(result.parsed.ok, false, `expected ${JSON.stringify(inputs)} to fail`);
      assert.equal(result.requestSent, false, 'invalid input must block HTTP submission');
      assert.equal(result.payload, null);
    }
  }

  for (const badTurnover of ['0', '-0.005', '2.0001']) {
    const result = submitGuard({ maxTurnover: badTurnover, minMarginBps: '', minRankAutocorr: '' });
    assert.equal(result.parsed.ok, false, `expected maxTurnover=${badTurnover} to fail`);
    assert.equal(result.requestSent, false);
  }
  for (const badMargin of ['-0.01']) {
    const result = submitGuard({ maxTurnover: '', minMarginBps: badMargin, minRankAutocorr: '' });
    assert.equal(result.parsed.ok, false, `expected minMarginBps=${badMargin} to fail`);
    assert.equal(result.requestSent, false);
  }
  for (const badAutocorr of ['-1.01', '1.01']) {
    const result = submitGuard({ maxTurnover: '', minMarginBps: '', minRankAutocorr: badAutocorr });
    assert.equal(result.parsed.ok, false, `expected minRankAutocorr=${badAutocorr} to fail`);
    assert.equal(result.requestSent, false);
  }

  // Intentionally clearing fields to "" (or whitespace) submits explicit null.
  const cleared = submitGuard({ maxTurnover: '', minMarginBps: '   ', minRankAutocorr: '' });
  assert.equal(cleared.requestSent, true);
  assert.deepEqual(cleared.payload, {
    max_two_sided_turnover: null,
    min_margin_bps: null,
    min_rank_autocorr_1d: null,
  });

  const validAll = submitGuard({ maxTurnover: '0.005', minMarginBps: '0', minRankAutocorr: '-1' });
  assert.equal(validAll.requestSent, true);
  assert.deepEqual(validAll.payload, {
    max_two_sided_turnover: 0.005,
    min_margin_bps: 0,
    min_rank_autocorr_1d: -1,
  });
});
