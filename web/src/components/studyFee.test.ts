import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

import {
  STUDY_FEE_INPUT_ATTRS,
  defaultStudyFeeBps,
  formatStudyFeeBps,
  parseStudyFeeBps,
} from './studyFee.ts';

test('study fee inputs use text + decimal inputMode to reject Infinity/NaN/abc instead of clearing', () => {
  assert.equal(STUDY_FEE_INPUT_ATTRS.type, 'text');
  assert.equal(STUDY_FEE_INPUT_ATTRS.inputMode, 'decimal');

  for (const file of ['./NewStudyModal.tsx', './StudyWorkspaceView.tsx']) {
    const src = readFileSync(new URL(file, import.meta.url), 'utf8');
    assert.ok(src.includes('{...STUDY_FEE_INPUT_ATTRS}'), `${file} must spread STUDY_FEE_INPUT_ATTRS`);
    assert.ok(!src.includes('type="number" {...STUDY_FEE_INPUT_ATTRS}'), `${file} must not override type with number`);
  }
});

test('parseStudyFeeBps accepts valid finite 0..=500 values and normalizes -0', () => {
  for (const [raw, expected] of [
    ['0', 0],
    ['-0', 0],
    [' 15 ', 15],
    ['7.5', 7.5],
    ['500', 500],
  ] as const) {
    const parsed = parseStudyFeeBps(raw);
    assert.equal(parsed.ok, true, `expected ${raw} to succeed`);
    if (parsed.ok) {
      assert.equal(Object.is(parsed.value, expected), true);
    }
  }
});

test('parseStudyFeeBps rejects empty, negative, >500, NaN, Infinity, and non-numeric text', () => {
  for (const bad of ['', '   ', '-0.1', '-1', '500.01', 'NaN', 'Infinity', '-Infinity', '15bps', 'abc']) {
    const parsed = parseStudyFeeBps(bad);
    assert.equal(parsed.ok, false, `expected ${JSON.stringify(bad)} to be rejected`);
  }
});

test('defaults and formatting distinguish cn_a (0 bps) and crypto (5 bps)', () => {
  assert.equal(defaultStudyFeeBps('cn_a'), 0);
  assert.equal(defaultStudyFeeBps(undefined), 0);
  assert.equal(defaultStudyFeeBps('crypto'), 5);
  assert.equal(formatStudyFeeBps(undefined, 'cn_a'), '0 bps');
  assert.equal(formatStudyFeeBps(undefined, 'crypto'), '5 bps');
  assert.equal(formatStudyFeeBps(15, 'cn_a'), '15 bps');
  assert.equal(formatStudyFeeBps(-0, 'cn_a'), '0 bps');
});
