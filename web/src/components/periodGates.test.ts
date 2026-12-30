import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { parse, stringify } from 'smol-toml';
import { createServer } from 'vite';
import { stripArenaGovernedGpDefaults } from './arenaJobConfig.ts';
import {
  parsePeriodGates, periodGateEntries, periodGateInputs, periodGateUpdate, periodGates,
  periodInputsFromToml, writePeriodGatesToToml,
} from './periodGates.ts';

const explicit = {
  min_ic_periods: null,
  min_positive_year_ratio: null,
  max_single_year_pnl_share: null,
  min_positive_month_ratio: 0,
  max_single_month_pnl_share: 1,
};

test('arena creation, editing and reset distinguish inheritance, explicit off and zero', () => {
  assert.deepEqual(parsePeriodGates(periodGateInputs()), { ok: true, value: {} });
  assert.deepEqual(parsePeriodGates(periodGateInputs(explicit)), { ok: true, value: explicit });
  assert.deepEqual(periodGateUpdate(explicit, explicit), {});
  assert.deepEqual(periodGateUpdate(explicit, {}), explicit);
  assert.deepEqual(periodGateUpdate({ ...explicit, min_ic_periods: undefined, min_positive_month_ratio: null }, explicit),
    { min_ic_periods: 'inherit', min_positive_month_ratio: null });
  assert.deepEqual(periodGateEntries({ min_ic_periods: 0, max_single_month_pnl_share: null }).map(([,v]) => v),
    ['0', '继承默认值', '继承默认值', '继承默认值', '关闭']);
});

test('period gates reject empty custom values, invalid numbers and out-of-range ratios', () => {
  for (const [key] of periodGates) {
    const invalid = ['', ' ', 'NaN', 'Infinity', '-1', '0x1', '1a', key === 'min_ic_periods' ? '1.5' : '1.001'];
    for (const value of invalid) assert.equal(parsePeriodGates({ [key]: value }).ok, false, key + '=' + value);
    for (const n of [0, 1]) assert.deepEqual(parsePeriodGates({ [key]: String(n) }), { ok: true, value: { [key]: n } });
  }
  assert.equal(parsePeriodGates({ min_ic_periods: '9007199254740992' }).ok, false);
});

test('task overrides only tighten active thresholds, and can enable disabled arena gates', () => {
  const arena = { min_ic_periods: null, min_positive_month_ratio: 0.5, max_single_month_pnl_share: 0.7 };
  assert.deepEqual(parsePeriodGates({}, arena), { ok: true, value: {} });
  for (const override of [{ min_positive_month_ratio: null }, { min_positive_month_ratio: '0.4' }, { max_single_month_pnl_share: '0.8' }]) {
    assert.equal(parsePeriodGates(override, arena).ok, false);
  }
  const task = { min_ic_periods: 23, min_positive_month_ratio: 0.5, max_single_month_pnl_share: 0.6 };
  assert.deepEqual(parsePeriodGates(periodGateInputs(task), arena), { ok: true, value: task });
});

test('TOML preserves explicit false, zero and integers, clears inherited defaults and rejects invalid types', () => {
  const table = parse('min_ic_periods = 200\nmin_positive_year_ratio = 0.6\nmin_ir = 1.25', { integersAsBigInt: true });
  writePeriodGatesToToml(table, { ...explicit, min_ic_periods: 40 });
  assert.equal(table.min_ic_periods, 40n);
  assert.equal(table.min_positive_year_ratio, false);
  const roundTrip = parse(stringify(table, { numbersAsFloat: true }), { integersAsBigInt: true });
  assert.deepEqual(periodInputsFromToml(roundTrip), periodGateInputs({ ...explicit, min_ic_periods: 40 }));
  writePeriodGatesToToml(table, {});
  assert.deepEqual(Object.keys(table), ['min_ir']);
  for (const raw of ['min_ic_periods = 0.5', 'min_ic_periods = true', 'min_positive_month_ratio = "off"', 'max_single_month_pnl_share = 1.1']) {
    assert.throws(() => periodInputsFromToml(parse(raw, { integersAsBigInt: true })));
  }
});

test('GP submission strips built-in annual defaults but preserves explicit overrides', () => {
  const config = {
    fitness: { min_ic_periods: 120 },
    quality_gate: { min_ic_periods: 200, min_positive_year_ratio: 0.6, max_single_year_pnl_share: 0.6, min_ir: 1 },
  };
  assert.deepEqual(stripArenaGovernedGpDefaults(config).quality_gate, { min_ir: 1 });
  assert.deepEqual(stripArenaGovernedGpDefaults(config, explicit).quality_gate, { min_ir: 1, ...explicit });
});

test('arena form rendering, LLM TOML round-trip, and stored monthly diagnostics', async (context) => {
  const vite = await createServer({
    root: new URL('../..', import.meta.url).pathname,
    configFile: false,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true },
    esbuild: { jsx: 'automatic' },
  });
  context.after(() => vite.close());

  const { default: Modal } = await vite.ssrLoadModule('/src/components/MiningArenaModal.tsx');
  const arena = { id: 1, market: 'cn_a', universe: 'all-stock', ic_horizon: 5, ...explicit };
  const render = (market: string, existing?: object) => renderToStaticMarkup(createElement(Modal, { market, existing }));
  const stock = render('cn_a');
  const crypto = render('crypto');
  const locked = render('cn_a', { arena, is_locked: true });
  for (const [, label] of periodGates) {
    assert.ok(stock.includes(label) && locked.includes(label) && !crypto.includes(label), label);
  }
  assert.match(locked, /最少有效 IC 期数 关闭/);
  assert.match(locked, /正超额月份占比下限 0/);

  const { parseTomlToForm, buildTomlFromForm } = await vite.ssrLoadModule('/src/components/JobConfigForm.tsx');
  const base = { llm: {}, eval: {}, budget: {}, quality_gate: { min_ic_periods: 200n, min_positive_year_ratio: 0.6 } };
  const { form, config, error } = parseTomlToForm('[quality_gate]\nmin_ic_periods = false\nmax_single_month_pnl_share = 0.25', base);
  assert.equal(error, undefined);
  const serialized = parse(buildTomlFromForm(form, config, undefined, arena));
  assert.equal(serialized.quality_gate.min_ic_periods, false);
  assert.equal(serialized.quality_gate.max_single_month_pnl_share, 0.25);
  assert.equal('min_positive_year_ratio' in serialized.quality_gate, false);
  assert.equal(base.quality_gate.min_ic_periods, 200n);

  const { qualityDiagnostics } = await vite.ssrLoadModule('/src/components/ConsoleUI.tsx');
  const gate = { failures: ['unstable_months', 'single_month_concentration'], positive_month_ratio: 0, max_single_month_pnl_share: 0.975 };
  for (const diagnostic of [gate, { quality_gate: gate }]) {
    assert.deepEqual(qualityDiagnostics(JSON.stringify(diagnostic)), ['正超额月份占比不足（0%）', '单月收益过度集中（97.5%）']);
  }
  assert.deepEqual(qualityDiagnostics('{}'), []);
  assert.deepEqual(qualityDiagnostics('invalid'), []);
});
