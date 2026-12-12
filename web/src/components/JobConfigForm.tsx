import { useState } from 'react';
import type { LlmModel } from '../api/types';

export type ConfigMode = 'ui' | 'toml';

export interface MiningFormState {
  extraPrompt: string;
  batchSize: string;
  temperature: string;
  reasoningEffort: string;
  maxOutputTokens: string;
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

export const DEFAULTS: MiningFormState = {
  extraPrompt: '',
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

const PROMPT_PRESETS = [
  { label: '+ 探索冷门字段', text: '优先组合库内使用次数较少的字段与算子，提升因子池多样性' },
  { label: '+ 中低换手量价', text: '侧重中低换手（5-20日窗口）量价与波动率结构因子，避免纯短期反转' },
  { label: '+ 资金承接/流动性', text: '结合换手率、成交额与振幅构造流动性冲击或资金承接类因子' },
];

function escapeTomlString(value: string) {
  if (value.includes('\n')) {
    return `"""\n${value.replace(/\\/g, '\\\\').replace(/"""/g, '\\"\\"\\"')}\n"""`;
  }
  return JSON.stringify(value);
}

export function num(value: string) {
  return Number(value.trim());
}

export function differs(current: string, baseline: string) {
  const a = num(current);
  const b = num(baseline);
  return Number.isFinite(a) && Number.isFinite(b) ? a !== b : current.trim() !== baseline.trim();
}

export function countModifiedAdvanced(form: MiningFormState) {
  return ADVANCED_KEYS.filter((key) => {
    const current = form[key];
    const baseline = DEFAULTS[key];
    return typeof current === 'boolean'
      ? current !== baseline
      : differs(current, baseline as string);
  }).length;
}

export function buildTomlFromForm(form: MiningFormState, model?: LlmModel) {
  const lines = ['[llm]'];
  lines.push(`batch_size = ${num(form.batchSize)}`);
  if (model?.supports_temperature && form.temperature.trim() && differs(form.temperature, DEFAULTS.temperature)) {
    lines.push(`temperature = ${num(form.temperature)}`);
  }
  if (form.reasoningEffort && model?.reasoning_efforts.includes(form.reasoningEffort)) {
    lines.push(`reasoning_effort = ${escapeTomlString(form.reasoningEffort)}`);
  }
  if (form.maxOutputTokens.trim()) {
    lines.push(`max_tokens = ${num(form.maxOutputTokens)}`);
  }
  const prompt = form.extraPrompt.trim();
  if (prompt) lines.push(`extra_prompt = ${escapeTomlString(prompt)}`);

  lines.push('', '[eval]');
  lines.push(`start_date = ${escapeTomlString(form.startDate.trim())}`);
  if (form.endDate.trim()) lines.push(`end_date = ${escapeTomlString(form.endDate.trim())}`);
  lines.push(`universe = ${escapeTomlString(form.universe)}`);
  lines.push(`neutralize = ${escapeTomlString(form.neutralize)}`);
  if (form.execPrice !== DEFAULTS.execPrice) lines.push(`exec_price = ${escapeTomlString(form.execPrice)}`);
  if (differs(form.minListDays, DEFAULTS.minListDays)) lines.push(`min_list_days = ${num(form.minListDays)}`);
  if (differs(form.truncation, DEFAULTS.truncation)) lines.push(`truncation = ${num(form.truncation)}`);
  if (differs(form.decay, DEFAULTS.decay)) lines.push(`decay = ${num(form.decay)}`);
  if (differs(form.icHorizon, DEFAULTS.icHorizon)) lines.push(`ic_horizon = ${num(form.icHorizon)}`);

  const qualityGate: string[] = [];
  if (differs(form.minIr, DEFAULTS.minIr)) qualityGate.push(`min_ir = ${num(form.minIr)}`);
  if (differs(form.minFitness, DEFAULTS.minFitness)) qualityGate.push(`min_fitness = ${num(form.minFitness)}`);
  if (differs(form.minRankIc, DEFAULTS.minRankIc)) qualityGate.push(`min_rank_ic_mean = ${num(form.minRankIc)}`);
  if (differs(form.maxTurnover, DEFAULTS.maxTurnover)) qualityGate.push(`max_two_sided_turnover = ${num(form.maxTurnover)}`);
  if (differs(form.posYear, DEFAULTS.posYear)) qualityGate.push(`min_positive_year_ratio = ${num(form.posYear)}`);
  if (form.autoFlip !== DEFAULTS.autoFlip) qualityGate.push(`auto_flip_sign = ${form.autoFlip}`);
  if (qualityGate.length) lines.push('', '[quality_gate]', ...qualityGate);

  if (form.windowProbe !== DEFAULTS.windowProbe) lines.push('', '[window_probe]', 'enabled = false');

  const dedupGate: string[] = [];
  if (differs(form.maxCorr, DEFAULTS.maxCorr)) dedupGate.push(`max_abs_rank_corr = ${num(form.maxCorr)}`);
  if (form.allowReplace !== DEFAULTS.allowReplace) dedupGate.push(`allow_replace = ${form.allowReplace}`);
  if (dedupGate.length) lines.push('', '[dedup_gate]', ...dedupGate);

  const budget: string[] = [`max_rounds = ${num(form.maxRounds)}`];
  if (form.maxTokens.trim()) budget.push(`max_total_tokens = ${num(form.maxTokens)}`);
  lines.push('', '[budget]', ...budget);

  return lines.join('\n');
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
  return (
    intRange(form.batchSize, 1, 128, '每轮生成因子数')
    ?? (model.supports_temperature && form.temperature.trim() ? floatRange(form.temperature, 0, 2, '采样温度') : undefined)
    ?? (form.maxOutputTokens.trim() ? intPositive(form.maxOutputTokens, '单次输出上限') : undefined)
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
  if (!raw || !raw.trim()) return { ...DEFAULTS };
  const parsed: MiningFormState = {
    ...DEFAULTS,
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
      if (key === 'batch_size') parsed.batchSize = value;
      else if (key === 'temperature') parsed.temperature = value;
      else if (key === 'reasoning_effort') parsed.reasoningEffort = value;
      else if (key === 'max_tokens') parsed.maxOutputTokens = value;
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
  mode,
  onModeChange,
  form,
  patchForm,
  onAppendPreset,
  onResetAll,
  selectedModel,
  toml,
  manualToml,
  onManualTomlChange,
  locked = false,
  busy = false,
}: {
  mode: ConfigMode;
  onModeChange: (next: ConfigMode) => void;
  form: MiningFormState;
  patchForm?: <K extends keyof MiningFormState>(key: K, value: MiningFormState[K]) => void;
  onAppendPreset?: (text: string) => void;
  onResetAll?: () => void;
  selectedModel?: LlmModel;
  toml: string;
  manualToml?: string;
  onManualTomlChange?: (value: string | undefined) => void;
  locked?: boolean;
  busy?: boolean;
}) {
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const modifiedAdvancedCount = countModifiedAdvanced(form);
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
            <div className="prompt-header">
              <label htmlFor={locked ? 'job-extra-prompt' : 'mining-extra-prompt'}>额外提示词（可选）</label>
              {!locked && onAppendPreset && (
                <div className="prompt-chips">
                  {PROMPT_PRESETS.map((preset) => (
                    <button type="button" key={preset.label} className="prompt-chip"
                      onClick={() => onAppendPreset(preset.text)}>{preset.label}</button>
                  ))}
                </div>
              )}
            </div>
            <textarea id={locked ? 'job-extra-prompt' : 'mining-extra-prompt'} rows={3} value={form.extraPrompt}
              disabled={locked}
              onChange={(event) => patchForm?.('extraPrompt', event.target.value)}
              placeholder={locked ? '无额外提示词' : '补充研究方向、偏好字段或约束要求，支持多行输入'} />
            <div className="field-grid two">
              <label>每轮生成因子数
                <input className="mono" type="number" min={1} max={128} step={1} value={form.batchSize}
                  disabled={locked}
                  onChange={(event) => patchForm?.('batchSize', event.target.value)} />
              </label>
              <label>单次输出上限（max_tokens，可选）
                <input className="mono" type="number" min={1} step={1} placeholder="不限" value={form.maxOutputTokens}
                  disabled={locked}
                  onChange={(event) => patchForm?.('maxOutputTokens', event.target.value)} />
              </label>
              {showTemperature && <label>采样温度
                <input className="mono" type="number" min={0} max={2} step={0.1} value={form.temperature}
                  disabled={locked}
                  onChange={(event) => patchForm?.('temperature', event.target.value)} />
              </label>}
              {showEffort && <label>Reasoning Effort
                <select value={form.reasoningEffort} disabled={locked}
                  onChange={(event) => patchForm?.('reasoningEffort', event.target.value)}>
                  <option value="">默认（不指定）</option>
                  {mergedEfforts.map((effort) => <option key={effort} value={effort}>{effort}</option>)}
                </select>
              </label>}
            </div>
          </section>

          <section className="surface job-section">
            <div className="section-heading">
              <h3>评测范围</h3>
              {form.universe === 'all-etf' && <span className="amber">场内 ETF 自动使用全市场中性化</span>}
            </div>
            <div className="field-grid three">
              <label>股票池
                <select value={form.universe} disabled={locked}
                  onChange={(event) => patchForm?.('universe', event.target.value)}>
                  <option value="all-stock">全市场 A 股</option>
                  <option value="000905.SH">中证 500</option>
                  <option value="000300.SH">沪深 300</option>
                  <option value="000016.SH">上证 50</option>
                  <option value="all-etf">场内 ETF</option>
                </select>
              </label>
              <label>中性化方式
                <select value={form.neutralize} disabled={locked}
                  onChange={(event) => patchForm?.('neutralize', event.target.value)}>
                  <option value="sector" disabled={form.universe === 'all-etf'}>一级行业</option>
                  <option value="industry" disabled={form.universe === 'all-etf'}>细分行业</option>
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
          </section>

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
                      <input className="mono" type="number" step="0.05" disabled={locked} value={form.minIr}
                        onChange={(event) => patchForm?.('minIr', event.target.value)} />
                    </label>
                    <label>最低 Fitness
                      <input className="mono" type="number" step="0.05" disabled={locked} value={form.minFitness}
                        onChange={(event) => patchForm?.('minFitness', event.target.value)} />
                    </label>
                    <label>最低 RankIC
                      <input className="mono" type="number" step="0.005" disabled={locked} value={form.minRankIc}
                        onChange={(event) => patchForm?.('minRankIc', event.target.value)} />
                    </label>
                    <label>最大双边换手
                      <input className="mono" type="number" min={0} step="0.1" disabled={locked} value={form.maxTurnover}
                        onChange={(event) => patchForm?.('maxTurnover', event.target.value)} />
                    </label>
                    <label>去重相关上限
                      <input className="mono" type="number" min={0} max={1} step="0.05" disabled={locked} value={form.maxCorr}
                        onChange={(event) => patchForm?.('maxCorr', event.target.value)} />
                    </label>
                    <label>正收益年占比
                      <input className="mono" type="number" min={0} max={1} step="0.05" disabled={locked} value={form.posYear}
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
                      启用窗口尺度探测 (5/20/60/120/250)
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
                      <input className="mono" type="number" min={1000} step={1} placeholder="不限" disabled={locked} value={form.maxTokens}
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
                      <input className="mono" type="number" min={0} step={1} disabled={locked} value={form.minListDays}
                        onChange={(event) => patchForm?.('minListDays', event.target.value)} />
                    </label>
                    <label>单票权重上限
                      <input className="mono" type="number" min={0} max={0.5} step="0.01" disabled={locked} value={form.truncation}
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
            <p className="toml-notice amber">已手动编辑 TOML；提交时将按下方配置原样下发。</p>
          )}
          <textarea id={locked ? 'job-toml-readonly' : 'mining-toml'} className="mono" required={!locked} disabled={locked}
            rows={14} spellCheck={false}
            value={toml} onChange={(event) => onManualTomlChange?.(event.target.value)} />
        </div>
      )}
    </>
  );
}
