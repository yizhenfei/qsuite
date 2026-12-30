import { PeriodGateFields } from './PeriodGateFields';
import { parsePeriodGates, periodGates, periodInputsFromToml, writePeriodGatesToToml } from './periodGates';
import type { PeriodGateInputs } from './periodGates';
import { parse } from 'smol-toml';
import type { TomlTable } from 'smol-toml';
import { UniverseSelect } from './UniverseSelect';
import { isStockOnlyNeutralize, neutralizeLabel, neutralizeOptions } from './studyLabels';
import { useState } from 'react';
import { applyEdits, serializeConfig } from './miningSettings';
import type { Edits, MiningConfig } from './miningSettings';
import { modelParameters, numericParameters, validateParameters } from './llmParameters';
import type { NumericParameters } from './llmParameters';
import { applyArenaDefaultsToForm, stripUntouchedArenaGatesFromToml } from './arenaJobConfig';
import type { ExplicitArenaGates } from './arenaJobConfig';
import type { LlmModel, MiningArenaRecord, MiningUniverse } from '../api/types';

export type ConfigMode = 'ui' | 'toml';

export interface MiningFormState extends NumericParameters {
  extraPrompt: string;
  reasoningEffort: string;
  universe: string;
  neutralize: string;
  execPrice: string;
  startDate: string;
  endDate: string;
  minIr: string;
  minFitness: string;
  minRankIc: string;
  maxTurnover: string;
  maxCorr: string;
  periods: PeriodGateInputs;
  autoFlip: boolean;
  windowProbe: boolean;
  allowReplace: boolean;
  maxRounds: string;
  maxTokens: string;
  minListDays: string;
  truncation: string;
  decay: string;
  icHorizon: string;
}

const LEGACY_SNAPSHOT_DEFAULTS: MiningFormState = {
  extraPrompt: '',
  timeoutSecs: '300',
  maxRetries: '3',
  batchSize: '8',
  temperature: '0.7',
  reasoningEffort: '',
  maxOutputTokens: '24576',
  universe: 'all-stock',
  neutralize: 'sector',
  execPrice: 'open',
  startDate: '2020-01-01',
  endDate: '2024-12-31',
  minIr: '0.80',
  minFitness: '0.25',
  minRankIc: '0.015',
  maxTurnover: '1.20',
  maxCorr: '0.60',
  periods: {},
  autoFlip: true,
  windowProbe: true,
  allowReplace: false,
  maxRounds: '100',
  maxTokens: '',
  minListDays: '60',
  truncation: '0.08',
  decay: '0',
  icHorizon: '1',
};

export const ADVANCED_KEYS: (keyof Omit<MiningFormState, 'periods'>)[] = [
  'minIr', 'minFitness', 'minRankIc', 'maxTurnover', 'maxCorr',
  'autoFlip', 'windowProbe', 'allowReplace', 'maxRounds', 'maxTokens',
  'minListDays', 'truncation', 'decay', 'icHorizon',
];

const jobFields = {
  universe: ['eval', 'universe'],
  neutralize: ['eval', 'neutralize'],
  execPrice: ['eval', 'exec_price'],
  startDate: ['eval', 'start_date'],
  endDate: ['eval', 'end_date'],
  minListDays: ['eval', 'min_list_days'],
  truncation: ['eval', 'truncation'],
  decay: ['eval', 'decay'],
  icHorizon: ['eval', 'ic_horizon'],
  minIr: ['quality_gate', 'min_ir'],
  minFitness: ['quality_gate', 'min_fitness'],
  minRankIc: ['quality_gate', 'min_rank_ic_mean'],
  maxTurnover: ['quality_gate', 'max_two_sided_turnover'],
  autoFlip: ['quality_gate', 'auto_flip_sign'],
  windowProbe: ['window_probe', 'enabled'],
  maxCorr: ['dedup_gate', 'max_abs_rank_corr'],
  allowReplace: ['dedup_gate', 'allow_replace'],
  maxRounds: ['budget', 'max_rounds'],
  maxTokens: ['budget', 'max_total_tokens'],
} as const;

const formKeys = Object.keys(jobFields) as (keyof typeof jobFields)[];

export function jobDefaults(config: MiningConfig, model?: LlmModel): MiningFormState {
  const parameters = modelParameters(model);
  for (const { field, toml } of numericParameters) {
    if (!parameters[field]) parameters[field] = String(config.llm[toml] ?? '');
  }
  const fields = Object.fromEntries(formKeys.map(field => {
    const [section, key] = jobFields[field];
    const value = config[section][key];
    return [field, typeof value === 'boolean' ? value : String(value ?? '')];
  })) as Pick<MiningFormState, keyof typeof jobFields>;
  return { ...parameters, ...fields, periods: {}, reasoningEffort: model?.default_reasoning_effort ?? '', extraPrompt: '' };
}

export function num(value: string) {
  return Number(value.trim());
}

export function differs(current: string, baseline: string) {
  const a = num(current);
  const b = num(baseline);
  return Number.isFinite(a) && Number.isFinite(b) ? a !== b : current.trim() !== baseline.trim();
}

export function countModifiedAdvanced(form: MiningFormState, defaults = LEGACY_SNAPSHOT_DEFAULTS) {
  const periodChanges = periodGates.filter(([key]) => form.periods[key] !== defaults.periods[key]).length;
  return periodChanges + ADVANCED_KEYS.filter((key) => {
    const current = form[key];
    const baseline = defaults[key];
    if (key === 'maxTurnover' && (current === '' || baseline === '')) return current !== baseline;
    return typeof current === 'boolean'
      ? current !== baseline
      : differs(current, baseline as string);
  }).length;
}

export function buildTomlFromForm(
  form: MiningFormState,
  config: MiningConfig,
  model?: LlmModel,
  range?: MiningArenaRecord,
  explicitGates?: ExplicitArenaGates,
) {
  const edits: Edits = {};
  for (const { field, toml } of numericParameters) {
    edits[`llm.${toml}`] = field === 'temperature' && !model?.supports_temperature ? '' : form[field];
  }
  for (const field of formKeys) {
    edits[jobFields[field].join('.')] = form[field];
  }
  const result = applyEdits(config, edits);
  stripUntouchedArenaGatesFromToml(result, range, explicitGates);
  const periods = parsePeriodGates(form.periods);
  if (!periods.ok) throw new Error(periods.error);
  writePeriodGatesToToml(result.quality_gate, periods.value);
  if (model?.reasoning_efforts.length) result.llm.reasoning_effort = form.reasoningEffort;
  if (form.extraPrompt.trim()) result.llm.extra_prompt = form.extraPrompt;
  if (!form.endDate && config.eval.end_date !== undefined) result.eval.end_date = '';
  if (!form.maxTokens && config.budget.max_total_tokens !== undefined) result.budget.max_total_tokens = 0n;
  return serializeConfig(result);
}

export function estimateWaveTokens(maxRounds: number): number {
  const estimated = (800 * maxRounds * maxRounds + 9700 * maxRounds) * 1.3;
  return Math.ceil(estimated / 10000) * 10000;
}

export function validateForm(form: MiningFormState, model: LlmModel): string | undefined {
  const intPositive = (raw: string, label: string) => {
    const value = num(raw);
    return Number.isInteger(value) && value > 0 ? undefined : `${label}须为正整数`;
  };
  const intRange = (raw: string, min: number, max: number, label: string) => {
    const value = num(raw);
    return Number.isInteger(value) && value >= min && value <= max ? undefined : `${label}须为 ${min}–${max} 的整数`;
  };
  const floatRange = (raw: string, min: number, max: number, label: string) => {
    const value = num(raw);
    return Number.isFinite(value) && value >= min && value <= max ? undefined : `${label}须在 ${min}–${max} 之间`;
  };
  const finiteNum = (raw: string, label: string) =>
    raw.trim() !== '' && Number.isFinite(num(raw)) ? undefined : `${label}须为有效数字`;

  if (!form.startDate.trim()) return '请选择评测开始日期';
  if (form.endDate.trim() && form.endDate < form.startDate) return '结束日期不能早于开始日期';
  if (!form.batchSize.trim()) return '请填写每轮生成因子数';
  if (form.reasoningEffort && !model.reasoning_efforts.includes(form.reasoningEffort)) return '模型不支持所选推理强度';
  return (
    validateParameters(form, model.supports_temperature)
    ?? finiteNum(form.minIr, '最低 IR')
    ?? finiteNum(form.minFitness, '最低 Fitness')
    ?? floatRange(form.minRankIc, 0, 1, '最低 RankIC')
    ?? (num(form.maxTurnover) >= 0 && Number.isFinite(num(form.maxTurnover)) ? undefined : '最大双边换手须为非负数')
    ?? floatRange(form.maxCorr, 0, 1, '去重相关上限')
    ?? intPositive(form.maxRounds, '最大轮次')
    ?? (form.maxTokens.trim() ? intPositive(form.maxTokens, 'Token 上限') : undefined)
    ?? (Number.isInteger(num(form.minListDays)) && num(form.minListDays) >= 0 ? undefined : '最小上市天数须为非负整数')
    ?? floatRange(form.truncation, 0, 0.5, '单票权重上限')
    ?? intRange(form.decay, 0, 60, '信号衰减天数')
    ?? intRange(form.icHorizon, 1, 60, 'IC 预测期')
  );
}

export interface ParsedTomlForm {
  form: MiningFormState;
  config?: MiningConfig;
  error?: string;
}

const LEGACY_TOML_SECTIONS = ['gate1', 'gate2', 'mining'] as const;

function asPlainTable(value: unknown, name: string): TomlTable {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error(`配置节 [${name}] 必须为表结构`);
  }
  return value as TomlTable;
}

function readTomlString(table: TomlTable, section: string, key: string): string {
  const value = table[key];
  if (typeof value !== 'string') throw new Error(`[${section}].${key} 必须为字符串`);
  return value;
}

function readTomlBool(table: TomlTable, section: string, key: string): boolean {
  const value = table[key];
  if (typeof value !== 'boolean') throw new Error(`[${section}].${key} 必须为布尔值`);
  return value;
}

function readTomlInteger(table: TomlTable, section: string, key: string): string {
  const value = table[key];
  if (typeof value !== 'bigint') throw new Error(`[${section}].${key} 必须为整数`);
  return value.toString();
}

function readTomlNumber(table: TomlTable, section: string, key: string): string {
  const value = table[key];
  if (typeof value === 'bigint') return value.toString();
  if (typeof value === 'number' && Number.isFinite(value)) return String(value);
  throw new Error(`[${section}].${key} 必须为有限数值`);
}

function mergeTomlConfig(base: MiningConfig | undefined, incoming: TomlTable): MiningConfig {
  const merged: MiningConfig = {};
  if (base) {
    for (const [k, v] of Object.entries(base)) {
      merged[k] = v && typeof v === 'object' && !Array.isArray(v) ? { ...v } : {};
    }
  }
  for (const [section, value] of Object.entries(incoming)) {
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      merged[section] = { ...(merged[section] ?? {}), ...(value as TomlTable) };
    }
  }
  return merged;
}

export function parseTomlToForm(raw: string | null | undefined, base?: MiningConfig): ParsedTomlForm {
  if (!raw || !raw.trim()) {
    return { form: { ...LEGACY_SNAPSHOT_DEFAULTS }, config: base };
  }
  let doc: TomlTable;
  try {
    doc = parse(raw, { integersAsBigInt: true, unsafeKeyBehaviour: 'throw' }) as TomlTable;
  } catch (cause) {
    return {
      form: { ...LEGACY_SNAPSHOT_DEFAULTS, maxOutputTokens: '', endDate: '' },
      error: `TOML 解析失败：${cause instanceof Error ? cause.message : String(cause)}`,
    };
  }
  for (const legacy of LEGACY_TOML_SECTIONS) {
    if (legacy in doc) {
      return {
        form: { ...LEGACY_SNAPSHOT_DEFAULTS, maxOutputTokens: '', endDate: '' },
        error: `检测到已废弃的配置节 [${legacy}]，请改用标准配置结构（[quality_gate] / [dedup_gate] / [budget]）。`,
      };
    }
  }
  const parsed: MiningFormState = {
    ...LEGACY_SNAPSHOT_DEFAULTS,
    maxOutputTokens: '',
    endDate: '',
  };
  try {
    if ('llm' in doc) {
      const llm = asPlainTable(doc.llm, 'llm');
      for (const parameter of numericParameters) {
        if (parameter.toml in llm) {
          parsed[parameter.field] = parameter.field === 'temperature'
            ? readTomlNumber(llm, 'llm', parameter.toml)
            : readTomlInteger(llm, 'llm', parameter.toml);
        }
      }
      if ('reasoning_effort' in llm) parsed.reasoningEffort = readTomlString(llm, 'llm', 'reasoning_effort');
      if ('extra_prompt' in llm) parsed.extraPrompt = readTomlString(llm, 'llm', 'extra_prompt');
    }
    if ('eval' in doc) {
      const ev = asPlainTable(doc.eval, 'eval');
      if ('start_date' in ev) parsed.startDate = readTomlString(ev, 'eval', 'start_date');
      if ('end_date' in ev) parsed.endDate = readTomlString(ev, 'eval', 'end_date');
      if ('universe' in ev) parsed.universe = readTomlString(ev, 'eval', 'universe');
      if ('neutralize' in ev) parsed.neutralize = readTomlString(ev, 'eval', 'neutralize');
      if ('exec_price' in ev) parsed.execPrice = readTomlString(ev, 'eval', 'exec_price');
      if ('min_list_days' in ev) parsed.minListDays = readTomlInteger(ev, 'eval', 'min_list_days');
      if ('truncation' in ev) parsed.truncation = readTomlNumber(ev, 'eval', 'truncation');
      if ('decay' in ev) parsed.decay = readTomlInteger(ev, 'eval', 'decay');
      if ('ic_horizon' in ev) parsed.icHorizon = readTomlInteger(ev, 'eval', 'ic_horizon');
    }
    if ('quality_gate' in doc) {
      const qg = asPlainTable(doc.quality_gate, 'quality_gate');
      if ('min_ir' in qg) parsed.minIr = readTomlNumber(qg, 'quality_gate', 'min_ir');
      if ('min_fitness' in qg) parsed.minFitness = readTomlNumber(qg, 'quality_gate', 'min_fitness');
      if ('min_rank_ic_mean' in qg) parsed.minRankIc = readTomlNumber(qg, 'quality_gate', 'min_rank_ic_mean');
      if ('max_two_sided_turnover' in qg) parsed.maxTurnover = readTomlNumber(qg, 'quality_gate', 'max_two_sided_turnover');
      parsed.periods = periodInputsFromToml(qg);
      if ('auto_flip_sign' in qg) parsed.autoFlip = readTomlBool(qg, 'quality_gate', 'auto_flip_sign');
    }
    if ('window_probe' in doc) {
      const wp = asPlainTable(doc.window_probe, 'window_probe');
      if ('enabled' in wp) parsed.windowProbe = readTomlBool(wp, 'window_probe', 'enabled');
    }
    if ('dedup_gate' in doc) {
      const dg = asPlainTable(doc.dedup_gate, 'dedup_gate');
      if ('max_abs_rank_corr' in dg) parsed.maxCorr = readTomlNumber(dg, 'dedup_gate', 'max_abs_rank_corr');
      if ('allow_replace' in dg) parsed.allowReplace = readTomlBool(dg, 'dedup_gate', 'allow_replace');
    }
    if ('budget' in doc) {
      const bg = asPlainTable(doc.budget, 'budget');
      if ('max_rounds' in bg) parsed.maxRounds = readTomlInteger(bg, 'budget', 'max_rounds');
      if ('max_total_tokens' in bg) parsed.maxTokens = readTomlInteger(bg, 'budget', 'max_total_tokens');
    }
  } catch (cause) {
    return {
      form: parsed,
      error: `TOML 字段校验失败：${cause instanceof Error ? cause.message : String(cause)}`,
    };
  }
  return { form: parsed, config: mergeTomlConfig(base, doc) };
}

export function MiningConfigBody({
  range,
  mode,
  universes,
  onModeChange,
  form,
  patchForm,
  onResetAll,
  selectedModel,
  defaults,
  toml,
  manualToml,
  onManualTomlChange,
  locked = false,
  busy = false,
}: {
  range?: MiningArenaRecord;
  universes?: MiningUniverse[];
  mode: ConfigMode;
  onModeChange: (next: ConfigMode) => void;
  form: MiningFormState;
  patchForm?: <K extends keyof MiningFormState>(key: K, value: MiningFormState[K]) => void;
  onResetAll?: () => void;
  selectedModel?: LlmModel;
  defaults?: MiningFormState;
  toml: string;
  manualToml?: string;
  onManualTomlChange?: (value: string | undefined) => void;
  locked?: boolean;
  busy?: boolean;
}) {
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const modifiedAdvancedCount = countModifiedAdvanced(
    form,
    range ? applyArenaDefaultsToForm(defaults ?? LEGACY_SNAPSHOT_DEFAULTS, range) : defaults,
  );
  const parsedRounds = num(form.maxRounds);
  const parsedTokens = num(form.maxTokens);
  const recommendedTokens = Number.isInteger(parsedRounds) && parsedRounds > 0
    ? estimateWaveTokens(parsedRounds)
    : undefined;
  const tokenBudgetLow = form.maxTokens.trim() !== ''
    && recommendedTokens !== undefined
    && Number.isInteger(parsedTokens)
    && parsedTokens > 0
    && parsedTokens < recommendedTokens;

  const showTemperature = selectedModel ? selectedModel.supports_temperature : (locked && form.temperature.trim() !== '');
  const effortOptions = selectedModel?.reasoning_efforts ?? [];
  const showEffort = effortOptions.length > 0 || (locked && form.reasoningEffort.trim() !== '');
  const mergedEfforts = form.reasoningEffort && !effortOptions.includes(form.reasoningEffort)
    ? [form.reasoningEffort, ...effortOptions]
    : effortOptions;

  return (
    <>
      <div className="config-heading job-mode-bar">
        <div className="mode-switch" role="tablist" aria-label="配置方式">
          <button type="button" role="tab" aria-selected={mode === 'ui'}
            className={mode === 'ui' ? 'active' : undefined} onClick={() => onModeChange('ui')}>表单配置</button>
          <button type="button" role="tab" aria-selected={mode === 'toml'}
            className={mode === 'toml' ? 'active' : undefined} onClick={() => onModeChange('toml')}>
            {locked ? 'TOML 查看' : 'TOML 编辑'}
          </button>
        </div>
        {!locked && onResetAll && (
          <button type="button" className="text-button muted" onClick={onResetAll} disabled={busy}>恢复默认</button>
        )}
      </div>

      {mode === 'ui' ? (
        <div className="form-stack">
          <section className="surface job-section">
            <h3>挖掘方向与生成设置</h3>
            <label htmlFor={locked ? 'job-extra-prompt' : 'mining-extra-prompt'}>额外提示词（可选）</label>
            <textarea id={locked ? 'job-extra-prompt' : 'mining-extra-prompt'} rows={3} value={form.extraPrompt}
              disabled={locked}
              onChange={(event) => patchForm?.('extraPrompt', event.target.value)}
              placeholder={locked ? '无额外提示词' : '补充研究方向、偏好字段或约束要求，支持多行输入'} />
            <div className="field-grid two">
              {numericParameters.map(({ field, label, min, max }) => {
                if (field === 'temperature' && !showTemperature) return null;
                return (
                  <label key={field}>{label}
                    <input className="mono" type="number" min={min} max={max} step={field === 'temperature' ? 'any' : 1}
                      required={field === 'batchSize'} placeholder={locked ? '未指定' : '使用默认值'}
                      value={form[field]} disabled={locked}
                      onChange={(event) => patchForm?.(field, event.target.value)} />
                  </label>
                );
              })}
              {showEffort && <label>Reasoning Effort
                <select value={form.reasoningEffort} disabled={locked}
                  onChange={(event) => patchForm?.('reasoningEffort', event.target.value)}>
                  <option value="">不指定推理强度</option>
                  {mergedEfforts.map((effort) => <option key={effort} value={effort}>{effort}</option>)}
                </select>
              </label>}
            </div>
          </section>

          {range ? <section className="surface job-section">
            继承靶场口径：{range.name} ({range.start_date} ~ {range.end_date}) · {range.universe} · {range.bar_interval} · {neutralizeLabel(range.neutralize)} · {range.exec_price}
            {range.market !== 'crypto' && ` · ${range.ic_horizon ?? 1}d IC`}
            {range.min_rank_ic != null && ` · RankIC≥${range.min_rank_ic}`}
            {range.min_rank_ic_ann_ir != null && ` · 年化IR≥${range.min_rank_ic_ann_ir}`}
          </section> : <section className="surface job-section">
            <div className="section-heading">
              <h3>评测范围</h3>
            </div>
            <div className="field-grid three">
              <label>股票池
                <UniverseSelect options={universes} value={form.universe} locked={locked}
                  onChange={value => patchForm?.('universe', value)} />
              </label>
              <label>中性化方式
                <select value={form.neutralize} disabled={locked}
                  onChange={(event) => patchForm?.('neutralize', event.target.value)}>
                  {!locked && !form.neutralize && <option value="">未指定</option>}
                  {neutralizeOptions.map((n) => (
                    <option key={n} value={n} disabled={form.universe === 'all-etf' && isStockOnlyNeutralize(n)}>
                      {neutralizeLabel(n)}
                    </option>
                  ))}
                </select>
              </label>
              <label>成交价格
                <select value={form.execPrice} disabled={locked}
                  onChange={(event) => patchForm?.('execPrice', event.target.value)}>
                  <option value="open">次日开盘价</option>
                  <option value="vwap">日内均价 (VWAP)</option>
                </select>
              </label>
            </div>
            <div className="field-grid two">
              <label>开始日期 *
                <input className="mono" type="date" required={!locked} disabled={locked} value={form.startDate}
                  onChange={(event) => patchForm?.('startDate', event.target.value)} />
              </label>
              <label>结束日期（留空至最新）
                <input className="mono" type="date" disabled={locked} value={form.endDate}
                  onChange={(event) => patchForm?.('endDate', event.target.value)} />
              </label>
            </div>
          </section>}

          <section className="surface job-section">
            <button type="button" className="advanced-toggle" aria-expanded={advancedOpen}
              onClick={() => setAdvancedOpen((open) => !open)}>
              <span className="mono muted" aria-hidden="true">{advancedOpen ? '▾' : '▸'}</span>
              <span className="strong">高级参数</span>
              {modifiedAdvancedCount > 0 && (
                <span className="factor-kind blue">已自定义 {modifiedAdvancedCount} 项</span>
              )}
            </button>
            {advancedOpen && (
              <div className="advanced-body form-stack">
                <div className="advanced-group">
                  <div className="muted">质量门控与去重</div>
                  <div className="field-grid four">
                    <label>最低 IR
                      <input className="mono" type="number" step="any" disabled={locked} value={form.minIr}
                        onChange={(event) => patchForm?.('minIr', event.target.value)} />
                    </label>
                    <label>最低 Fitness
                      <input className="mono" type="number" step="any" disabled={locked} value={form.minFitness}
                        onChange={(event) => patchForm?.('minFitness', event.target.value)} />
                    </label>
                    <label>最低 RankIC
                      <input className="mono" type="number" step="any" disabled={locked} value={form.minRankIc}
                        onChange={(event) => patchForm?.('minRankIc', event.target.value)} />
                    </label>
                    <label>最大双边换手
                      <input className="mono" type="number" min={0} step="any" disabled={locked} value={form.maxTurnover}
                        onChange={(event) => patchForm?.('maxTurnover', event.target.value)} />
                    </label>
                    <label>去重相关上限
                      <input className="mono" type="number" min={0} max={1} step="any" disabled={locked} value={form.maxCorr}
                        onChange={(event) => patchForm?.('maxCorr', event.target.value)} />
                    </label>
                    <label className="check-label check-align">
                      <input type="checkbox" disabled={locked} checked={form.autoFlip}
                        onChange={(event) => patchForm?.('autoFlip', event.target.checked)} />
                      自动翻转负号
                    </label>
                    <label className="check-label">
                      <input type="checkbox" disabled={locked} checked={form.windowProbe}
                        onChange={(event) => patchForm?.('windowProbe', event.target.checked)} />
                      启用窗口尺度探测{locked && ' (5/20/60/120/250)'}
                    </label>
                    <label className="check-label check-align">
                      <input type="checkbox" disabled={locked} checked={form.allowReplace}
                        onChange={(event) => patchForm?.('allowReplace', event.target.checked)} />
                      允许替换旧因子
                    </label>
                  </div>
                </div>

                {range?.market !== 'crypto' && (
                  <PeriodGateFields values={form.periods} onChange={(v) => patchForm?.('periods', v)}
                    arena={range} locked={locked} />
                )}

                <div className="advanced-group">
                  <div className="muted">单波预算</div>
                  <div className="field-grid two">
                    <label>最大轮次
                      <input className="mono" type="number" min={1} step={1} disabled={locked} value={form.maxRounds}
                        onChange={(event) => patchForm?.('maxRounds', event.target.value)} />
                    </label>
                    <label>Token 上限（可选）
                      <input className="mono" type="number" min={1} step={1} placeholder="不限" disabled={locked} value={form.maxTokens}
                        onChange={(event) => patchForm?.('maxTokens', event.target.value)} />
                    </label>
                  </div>
                  {!locked && tokenBudgetLow && recommendedTokens !== undefined && (
                    <div className="amber" style={{ fontSize: 12 }}>
                      当前 Token 上限低于 {parsedRounds} 轮估算合理值（约 {recommendedTokens.toLocaleString()}），可能导致本波次提前中断。
                    </div>
                  )}
                </div>

                <div className="advanced-group">
                  <div className="muted">评测细节</div>
                  <div className="field-grid four">
                    <label>最小上市天数
                      <input className="mono" type="number" min={0} step={1} disabled={locked || !!range} value={form.minListDays}
                        onChange={(event) => patchForm?.('minListDays', event.target.value)} />
                    </label>
                    <label>单票权重上限
                      <input className="mono" type="number" min={0} max={0.5} step="any" disabled={locked} value={form.truncation}
                        onChange={(event) => patchForm?.('truncation', event.target.value)} />
                    </label>
                    <label>信号衰减天数
                      <input className="mono" type="number" min={0} max={60} step={1} disabled={locked} value={form.decay}
                        onChange={(event) => patchForm?.('decay', event.target.value)} />
                    </label>
                    <label>IC 预测期（天）
                      <input className="mono" type="number" min={1} max={60} step={1} disabled={locked || !!range} value={form.icHorizon}
                        onChange={(event) => patchForm?.('icHorizon', event.target.value)} />
                    </label>
                  </div>
                </div>
              </div>
            )}
          </section>
        </div>
      ) : (
        <div className="config-input">
          <div className="config-heading">
            <label htmlFor={locked ? 'job-toml-readonly' : 'mining-toml'}>
              {locked ? '完整 TOML 配置快照（已锁定）' : '完整 TOML 配置（模型以上方选择为准，无需写 endpoint 和 model）'}
            </label>
            {!locked && onManualTomlChange && (
              <button type="button" className="text-button blue" onClick={() => onManualTomlChange(undefined)}>从当前表单重新生成</button>
            )}
          </div>
          {!locked && manualToml !== undefined && (
            <p className="toml-notice amber">评测范围以挖掘靶场为准，缺省参数由后端按所选模型和全站默认值补齐。</p>
          )}
          <textarea id={locked ? 'job-toml-readonly' : 'mining-toml'} className="mono" required={!locked} disabled={locked}
            rows={14} spellCheck={false}
            value={toml} onChange={(event) => onManualTomlChange?.(event.target.value)} />
        </div>
      )}
    </>
  );
}
