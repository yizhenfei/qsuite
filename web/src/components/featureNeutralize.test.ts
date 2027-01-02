import assert from 'node:assert/strict';
import test from 'node:test';
import type { FeatureNeutralizeConfig, TrainingOptions } from '../api/types.ts';
import { archivedScope, featureNeutralizeLabel, gruRunScope, setTrainingScope } from './scopeUniverse.ts';

test('refilling a combine and changing its training universe retain the input transform', () => {
  const feature: FeatureNeutralizeConfig = { mode: 'cne5', controls: 'none', cne5_styles: ['size', 'bp'] };
  const initial: TrainingOptions = { feature_neutralize: feature, predict_scope: 'all' };
  const inherited = setTrainingScope(initial, '000852.SH');
  const submitted = JSON.parse(JSON.stringify({ combine_config: inherited })).combine_config;
  assert.deepEqual(submitted.feature_neutralize, feature);
  assert.equal(archivedScope(submitted)?.training, '000852.SH');
  assert.equal(featureNeutralizeLabel(submitted), '仅截距 + CNE5（size、bp）');
  assert.deepEqual(setTrainingScope(submitted, null), { feature_neutralize: feature });
  assert.equal(featureNeutralizeLabel({}), undefined);
  assert.equal(featureNeutralizeLabel({ feature_neutralize: null }), undefined);
});

test('GRU training and search archives expose neutralization without requiring a sub-universe', () => {
  for (const key of ['train', 'mine.walk_forward']) {
    const settings = gruRunScope(`[${key}.feature_neutralize]\nmode = "sector_size"`);
    assert.ok(settings);
    assert.equal(archivedScope(settings), undefined);
    assert.equal(featureNeutralizeLabel(settings), '行业 + 流通市值');
    const defaults = gruRunScope(`[${key}.feature_neutralize]\nmode = "cne5"`);
    assert.ok(defaults);
    assert.equal(featureNeutralizeLabel(defaults), '行业 + CNE5（全部风格）');
    const scoped = gruRunScope(`[${key}]\nscope_universe = "000300.SH"\n[${key}.feature_neutralize]\nmode = "cne5"\ncne5_styles = ["beta"]`);
    assert.ok(scoped);
    assert.equal(archivedScope(scoped)?.training, '000300.SH');
    assert.equal(featureNeutralizeLabel(scoped), '行业 + CNE5（beta）');
  }
});
