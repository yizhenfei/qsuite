import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

import { ARENA_GATE_INPUT_ATTRS, parseArenaAdmissionGates } from './miningArenaForm.ts';

test('admission gate inputs use text + decimal inputMode so browsers never swallow Infinity/NaN/abc to empty string', () => {
  const expectedPlaceholders: Record<string, string> = {
    maxTurnover: '不限',
    minMarginBps: '不限',
    minRankAutocorr: '不限',
    minRankIc: '默认 0.015',
    minRankIcAnnIr: '默认 1.00',
  };
  for (const [field, attrs] of Object.entries(ARENA_GATE_INPUT_ATTRS)) {
    assert.equal(attrs.type, 'text', `${field} must use type="text"`);
    assert.equal(attrs.inputMode, 'decimal', `${field} must use inputMode="decimal"`);
    assert.equal(attrs.placeholder, expectedPlaceholders[field], `${field} should use accurate placeholder`);
  }

  // Guard against regressing MiningArenaModal.tsx back to type="number" on admission gate fields.
  const modalSource = readFileSync(new URL('./MiningArenaModal.tsx', import.meta.url), 'utf8');
  for (const key of ['maxTurnover', 'minMarginBps', 'minRankAutocorr', 'minRankIc', 'minRankIcAnnIr']) {
    const spread = `{...ARENA_GATE_INPUT_ATTRS.${key}}`;
    assert.ok(modalSource.includes(spread), `MiningArenaModal.tsx must spread ${spread}`);
    assert.ok(
      !modalSource.includes(`type="number" ${spread}`),
      `MiningArenaModal.tsx must not pair type="number" with ${spread}`,
    );
  }
});

test('maxTurnover validation accepts arbitrary (0, 2] decimals such as 0.005 and minRankIc accepts 0.009', () => {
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
      assert.equal(parsed.value.min_rank_ic, null);
      assert.equal(parsed.value.min_rank_ic_ann_ir, null);
    }
  }

  const arena5 = parseArenaAdmissionGates({
    maxTurnover: '0.25',
    minMarginBps: '15.0',
    minRankAutocorr: '0.80',
    minRankIc: '0.009',
    minRankIcAnnIr: '1.531',
  });
  assert.equal(arena5.ok, true);
  if (arena5.ok) {
    assert.deepEqual(arena5.value, {
      max_two_sided_turnover: 0.25,
      min_margin_bps: 15,
      min_rank_autocorr_1d: 0.8,
      min_rank_ic: 0.009,
      min_rank_ic_ann_ir: 1.531,
    });
  }
});

test('pasting Infinity, NaN, or non-numeric text is rejected without dispatching a request; explicit empty clears to null', () => {
  const submitGuard = (inputs: {
    maxTurnover: string;
    minMarginBps: string;
    minRankAutocorr: string;
    minRankIc?: string;
    minRankIcAnnIr?: string;
  }) => {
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
      { maxTurnover: bad, minMarginBps: '15', minRankAutocorr: '0.5', minRankIc: '0.009', minRankIcAnnIr: '1.531' },
      { maxTurnover: '0.88', minMarginBps: bad, minRankAutocorr: '0.5', minRankIc: '0.009', minRankIcAnnIr: '1.531' },
      { maxTurnover: '0.88', minMarginBps: '15', minRankAutocorr: bad, minRankIc: '0.009', minRankIcAnnIr: '1.531' },
      { maxTurnover: '0.88', minMarginBps: '15', minRankAutocorr: '0.5', minRankIc: bad, minRankIcAnnIr: '1.531' },
      { maxTurnover: '0.88', minMarginBps: '15', minRankAutocorr: '0.5', minRankIc: '0.009', minRankIcAnnIr: bad },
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
  for (const badIc of ['0', '-0.01', '1.01']) {
    const result = submitGuard({ maxTurnover: '', minMarginBps: '', minRankAutocorr: '', minRankIc: badIc });
    assert.equal(result.parsed.ok, false, `expected minRankIc=${badIc} to fail`);
    assert.equal(result.requestSent, false);
  }
  for (const badIr of ['0', '-0.5']) {
    const result = submitGuard({ maxTurnover: '', minMarginBps: '', minRankAutocorr: '', minRankIcAnnIr: badIr });
    assert.equal(result.parsed.ok, false, `expected minRankIcAnnIr=${badIr} to fail`);
    assert.equal(result.requestSent, false);
  }

  // Intentionally clearing fields to "" (or whitespace) submits explicit null.
  const cleared = submitGuard({ maxTurnover: '', minMarginBps: '   ', minRankAutocorr: '', minRankIc: ' ', minRankIcAnnIr: '' });
  assert.equal(cleared.requestSent, true);
  assert.deepEqual(cleared.payload, {
    max_two_sided_turnover: null,
    min_margin_bps: null,
    min_rank_autocorr_1d: null,
    min_rank_ic: null,
    min_rank_ic_ann_ir: null,
  });

  const validAll = submitGuard({
    maxTurnover: '0.005',
    minMarginBps: '0',
    minRankAutocorr: '-1',
    minRankIc: '0.009',
    minRankIcAnnIr: '1.531',
  });
  assert.equal(validAll.requestSent, true);
  assert.deepEqual(validAll.payload, {
    max_two_sided_turnover: 0.005,
    min_margin_bps: 0,
    min_rank_autocorr_1d: -1,
    min_rank_ic: 0.009,
    min_rank_ic_ann_ir: 1.531,
  });
});
