import { useState } from 'react';
import { applyEdits, serializeConfig } from './miningSettings';
import type { Edits, MiningConfig } from './miningSettings';
import { modelParameters, numericParameters, validateParameters } from './llmParameters';
import type { NumericParameters } from './llmParameters';
import { phaseSeq } from './study';
import type { LlmModel, StudyRecord } from '../api/types';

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
  posYear: string;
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
  posYear: '0.60',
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

export const ADVANCED_KEYS: (keyof MiningFormState)[] = [
  'minIr', 'minFitness', 'minRankIc', 'maxTurnover', 'maxCorr', 'posYear',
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
  posYear: ['quality_gate', 'min_positive_year_ratio'],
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
  return { ...parameters, ...fields, reasoningEffort: model?.default_reasoning_effort ?? '', extraPrompt: '' };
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
  return ADVANCED_KEYS.filter((key) => {
    const current = form[key];
    const baseline = defaults[key];
    if (key === 'maxTurnover' && (current === '' || baseline === '')) return current !== baseline;
    return typeof current === 'boolean'
      ? current !== baseline
      : differs(current, baseline as string);
  }).length;
}

export function buildTomlFromForm(form: MiningFormState, config: MiningConfig, model?: LlmModel) {
  const edits: Edits = {};
  for (const { field, toml } of numericParameters) {
    edits[`llm.${toml}`] = field === 'temperature' && !model?.supports_temperature ? '' : form[field];
  }
  for (const field of formKeys) {
    edits[jobFields[field].join('.')] = form[field];
  }
  const result = applyEdits(config, edits);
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
    ?? floatRange(form.posYear, 0, 1, '正收益年占比')
    ?? intPositive(form.maxRounds, '最大轮次')
    ?? (form.maxTokens.trim() ? intPositive(form.maxTokens, 'Token 上限') : undefined)
    ?? (Number.isInteger(num(form.minListDays)) && num(form.minListDays) >= 0 ? undefined : '最小上市天数须为非负整数')
    ?? floatRange(form.truncation, 0, 0.5, '单票权重上限')
    ?? intRange(form.decay, 0, 60, '信号衰减天数')
    ?? intRange(form.icHorizon, 1, 60, 'IC 预测期')
  );
}

function unquoteTomlScalar(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2) {
    try {
      return JSON.parse(trimmed) as string;
    } catch {
      return trimmed.slice(1, -1);
    }
  }
  if (trimmed.startsWith("'") && trimmed.endsWith("'") && trimmed.length >= 2) {
    return trimmed.slice(1, -1);
  }
  const hashIndex = trimmed.indexOf('#');
  return (hashIndex >= 0 ? trimmed.slice(0, hashIndex) : trimmed).trim();
}

export function parseTomlToForm(raw: string | null | undefined): MiningFormState {
  if (!raw || !raw.trim()) return { ...LEGACY_SNAPSHOT_DEFAULTS };
  const parsed: MiningFormState = {
    ...LEGACY_SNAPSHOT_DEFAULTS,
    maxOutputTokens: '',
    endDate: '',
  };
  const lines = raw.replace(/\r\n/g, '\n').split('\n');
  let section = '';
  let index = 0;

  while (index < lines.length) {
    const line = lines[index].trim();
    index += 1;
    if (!line || line.startsWith('#')) continue;
    const header = /^\[([a-zA-Z0-9_.-]+)\]$/.exec(line);
    if (header) {
      section = header[1];
      continue;
    }
    const eq = line.indexOf('=');
    if (eq < 0) continue;
    const key = line.slice(0, eq).trim();
    let valueRaw = line.slice(eq + 1).trim();
    let value: string;

    if (valueRaw.startsWith('"""') || valueRaw.startsWith("'''")) {
      const delimiter = valueRaw.slice(0, 3);
      let rest = valueRaw.slice(3);
      if (rest.startsWith('\n')) rest = rest.slice(1);
      const collected: string[] = [];
      let closed = false;
      const sameLineClose = rest.indexOf(delimiter);
      if (sameLineClose >= 0) {
        value = rest.slice(0, sameLineClose);
        closed = true;
      } else {
        if (rest.length > 0) collected.push(rest);
        while (index < lines.length) {
          const nextLine = lines[index];
          index += 1;
          const endIdx = nextLine.indexOf(delimiter);
          if (endIdx >= 0) {
            collected.push(nextLine.slice(0, endIdx));
            closed = true;
            break;
          }
          collected.push(nextLine);
        }
        value = closed ? collected.join('\n').replace(/\n$/, '') : collected.join('\n');
      }
      if (delimiter === '"""') {
        value = value.replace(/\\"\\"\\"/g, '"""').replace(/\\\\/g, '\\');
      }
    } else {
      value = unquoteTomlScalar(valueRaw);
    }

    if (section === 'llm') {
      const parameter = numericParameters.find((item) => item.toml === key);
      if (parameter) parsed[parameter.field] = value;
      else if (key === 'reasoning_effort') parsed.reasoningEffort = value;
      else if (key === 'extra_prompt') parsed.extraPrompt = value;
    } else if (section === 'eval') {
      if (key === 'start_date') parsed.startDate = value;
      else if (key === 'end_date') parsed.endDate = value;
      else if (key === 'universe') parsed.universe = value;
      else if (key === 'neutralize') parsed.neutralize = value;
      else if (key === 'exec_price') parsed.execPrice = value;
      else if (key === 'min_list_days') parsed.minListDays = value;
      else if (key === 'truncation') parsed.truncation = value;
      else if (key === 'decay') parsed.decay = value;
      else if (key === 'ic_horizon') parsed.icHorizon = value;
    } else if (section === 'quality_gate' || section === 'gate1') {
      if (key === 'min_ir') parsed.minIr = value;
      else if (key === 'min_fitness') parsed.minFitness = value;
      else if (key === 'min_rank_ic_mean') parsed.minRankIc = value;
      else if (key === 'max_two_sided_turnover') parsed.maxTurnover = value;
      else if (key === 'min_positive_year_ratio') parsed.posYear = value;
      else if (key === 'auto_flip_sign') parsed.autoFlip = value === 'true';
    } else if (section === 'window_probe') {
      if (key === 'enabled') parsed.windowProbe = value === 'true';
    } else if (section === 'dedup_gate' || section === 'gate2') {
      if (key === 'max_abs_rank_corr') parsed.maxCorr = value;
      else if (key === 'allow_replace') parsed.allowReplace = value === 'true';
    } else if (section === 'budget' || section === 'mining') {
      if (key === 'max_rounds') parsed.maxRounds = value;
      else if (key === 'max_total_tokens') parsed.maxTokens = value;
    }
  }

  return parsed;
}

export function MiningConfigBody({
  study,
  mode,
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
  study?: StudyRecord;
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
  const mining = study?.segments.find((s) => s.seq === phaseSeq(study, 'factor_mining'));
  const modifiedAdvancedCount = countModifiedAdvanced(form, study ? { ...(defaults ?? LEGACY_SNAPSHOT_DEFAULTS), minListDays: form.minListDays } : defaults);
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

          {study && mining ? <section className="surface job-section">
            继承课题口径：{mining.name} ({mining.start_date} ~ {mining.end_date ?? '最新'}) · {study.universe} · {study.neutralize} · {study.exec_price}
          </section> : <section className="surface job-section">
            <div className="section-heading">
              <h3>评测范围</h3>
            </div>
            <div className="field-grid three">
              <label>股票池
                <select value={form.universe} disabled={locked}
                  onChange={(event) => patchForm?.('universe', event.target.value)}>
                  {!locked && !['all-stock', '000905.SH', '000300.SH', '000016.SH', 'all-etf'].includes(form.universe) &&
                    <option value={form.universe}>{form.universe}</option>}
                  <option value="all-stock">全市场 A 股</option>
                  <option value="000905.SH">中证 500</option>
                  <option value="000300.SH">沪深 300</option>
                  <option value="000852.SH">中证 1000</option>
                  <option value="000016.SH">上证 50</option>
                  <option value="all-etf">场内 ETF</option>
                </select>
              </label>
              <label>中性化方式
                <select value={form.neutralize} disabled={locked}
                  onChange={(event) => patchForm?.('neutralize', event.target.value)}>
                  {!locked && !form.neutralize && <option value="">未指定</option>}
                  <option value="sector" disabled={form.universe === 'all-etf'}>一级行业</option>
                  <option value="industry" disabled={form.universe === 'all-etf'}>细分行业</option>
                  <option value="subindustry">子行业</option>
                  <option value="market">全市场</option>
                  <option value="none">不中性化</option>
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
                    <label>正收益年占比
                      <input className="mono" type="number" min={0} max={1} step="any" disabled={locked} value={form.posYear}
                        onChange={(event) => patchForm?.('posYear', event.target.value)} />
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
                      <input className="mono" type="number" min={0} step={1} disabled={locked || !!study} value={form.minListDays}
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
                      <input className="mono" type="number" min={1} max={60} step={1} disabled={locked} value={form.icHorizon}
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
            <p className="toml-notice amber">评测范围以课题为准，缺省参数由后端按所选模型和全站默认值补齐。</p>
          )}
          <textarea id={locked ? 'job-toml-readonly' : 'mining-toml'} className="mono" required={!locked} disabled={locked}
            rows={14} spellCheck={false}
            value={toml} onChange={(event) => onManualTomlChange?.(event.target.value)} />
        </div>
      )}
    </>
  );
}
