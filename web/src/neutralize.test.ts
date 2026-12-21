import assert from 'node:assert/strict';
import test from 'node:test';

import {
  isStockOnlyNeutralize,
  neutralizeLabel,
  neutralizeLabels,
  neutralizeOptions,
} from './neutralize.ts';

test('every neutralize option has a non-empty localized label', () => {
  assert.deepEqual(
    neutralizeOptions,
    ['sector', 'sector_size', 'industry', 'industry_size', 'market', 'market_size', 'none'],
  );
  for (const mode of neutralizeOptions) {
    const label = neutralizeLabel(mode);
    assert.ok(label.length > 0 && label !== mode, `missing label for ${mode}`);
    assert.equal(label, neutralizeLabels[mode]);
  }
  assert.equal(neutralizeLabel('unknown_mode'), 'unknown_mode');
});

test('isStockOnlyNeutralize blocks all grouped and size modes on ETF universe', () => {
  assert.equal(isStockOnlyNeutralize('none'), false);
  assert.equal(isStockOnlyNeutralize('market'), false);
  for (const mode of ['sector', 'sector_size', 'industry', 'industry_size', 'market_size']) {
    assert.equal(isStockOnlyNeutralize(mode), true, `${mode} must be stock-only`);
  }
});
