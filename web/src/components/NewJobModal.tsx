import { useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import { ModelOptions, cleanProviderName } from './LlmOptions';
import type { Job, LlmModel } from '../api/types';
import { DEFAULT_USD_TO_CNY, Dialog, ErrorText, cnyToUsd, decimalInput, errorMessage, isUsd, useQuery } from './ui';

type ConfigMode = 'ui' | 'toml';

interface MiningFormState {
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

const DEFAULTS: MiningFormState = {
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

const ADVANCED_KEYS: (keyof MiningFormState)[] = [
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

function num(value: string) {
  return Number(value.trim());
}

function differs(current: string, baseline: string) {
  const a = num(current);
  const b = num(baseline);
  return Number.isFinite(a) && Number.isFinite(b) ? a !== b : current.trim() !== baseline.trim();
}

function buildTomlFromForm(form: MiningFormState, model?: LlmModel) {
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

function estimateWaveTokens(maxRounds: number): number {
  const estimated = (800 * maxRounds * maxRounds + 9700 * maxRounds) * 1.3;
  return Math.ceil(estimated / 10000) * 10000;
}

function validateForm(form: MiningFormState, model: LlmModel): string | undefined {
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

export default function NewJobModal({
  usdToCny = DEFAULT_USD_TO_CNY,
  onClose,
  onCreated,
}: {
  usdToCny?: string;
  onClose: () => void;
  onCreated: (job: Job) => void;
}) {
  const providers = useQuery(api.providers);
  const models = useQuery(api.models);
  const [title, setTitle] = useState('');
  const [chosenModel, setChosenModel] = useState<number>();
  const [maxCost, setMaxCost] = useState('5.00');
  const [minutes, setMinutes] = useState('60');
  const [total, setTotal] = useState('');
  const [mode, setMode] = useState<ConfigMode>('ui');
  const [form, setForm] = useState<MiningFormState>(DEFAULTS);
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [manualToml, setManualToml] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  const selectedModel = chosenModel === undefined ? models.data?.[0] : models.data?.find((item) => item.id === chosenModel);
  const provider = providers.data?.find((item) => item.id === selectedModel?.provider_id);
  const currency = selectedModel?.schedule.currency;
  const usdModel = currency ? isUsd(currency) : false;
  const generatedToml = buildTomlFromForm(form, selectedModel);
  const toml = manualToml ?? generatedToml;
  const maxCostUsdHint = usdModel && decimalInput(maxCost, true) ? `≈ $${cnyToUsd(maxCost, usdToCny, 2)}` : undefined;
  const totalUsdHint = usdModel && total.trim() && decimalInput(total, true) ? `≈ $${cnyToUsd(total, usdToCny, 2)}` : undefined;
  const modifiedAdvancedCount = ADVANCED_KEYS.filter((key) => {
    const current = form[key];
    const baseline = DEFAULTS[key];
    return typeof current === 'boolean'
      ? current !== baseline
      : differs(current, baseline as string);
  }).length;

  function patchForm<K extends keyof MiningFormState>(key: K, value: MiningFormState[K]) {
    setForm((current) => {
      const next = { ...current, [key]: value };
      if (key === 'universe' && value === 'all-etf' && (current.neutralize === 'sector' || current.neutralize === 'industry')) {
        next.neutralize = 'market';
      }
      return next;
    });
  }

  function switchMode(next: ConfigMode) {
    if (next === mode) return;
    setMode(next);
    setError(undefined);
  }

  function appendPreset(text: string) {
    setForm((current) => ({
      ...current,
      extraPrompt: current.extraPrompt.trim() ? `${current.extraPrompt.trim()}\n${text}` : text,
    }));
  }

  function resetAll() {
    setForm(DEFAULTS);
    setManualToml(undefined);
    setError(undefined);
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const windowSecs = Number(minutes) * 60;
    if (!selectedModel) return setError('请选择计价模型');
    if (!decimalInput(maxCost, true) || (total.trim() && !decimalInput(total, true))) {
      return setError('费用上限须为大于零的十进制金额');
    }
    if (!/^\d+$/.test(minutes) || !Number.isSafeInteger(windowSecs) || windowSecs <= 0) {
      return setError('时间窗口须为正整数分钟');
    }

    let configToml: string;
    if (mode === 'ui') {
      const validationError = validateForm(form, selectedModel);
      if (validationError) return setError(validationError);
      configToml = generatedToml;
    } else {
      if (!toml.trim()) return setError('请输入 TOML 配置');
      configToml = toml;
    }

    setBusy(true);
    try {
      const maxCostInModelCurrency = usdModel ? cnyToUsd(maxCost.trim(), usdToCny, 4) : maxCost.trim();
      const maxTotalInModelCurrency = total.trim()
        ? (usdModel ? cnyToUsd(total.trim(), usdToCny, 4) : total.trim())
        : undefined;
      const job = await api.submitJob({
        title: title.trim() || selectedModel.display_name,
        model_id: selectedModel.id,
        config_toml: configToml,
        cost_policy: {
          max_cost_per_factor: maxCostInModelCurrency,
          window_secs: windowSecs,
          max_total_cost: maxTotalInModelCurrency,
        },
      });
      onCreated(job);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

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

  return (
    <Dialog title="新建持续挖掘任务" wide onClose={onClose} busy={busy}>
      <form className="dialog-form" onSubmit={submit}>
        <div className="dialog-body form-stack">
          <div className="field-grid two">
            <label>任务名称（可选）
              <input value={title} onChange={(event) => setTitle(event.target.value)} />
            </label>
            <label>
              <span className="label-row">
                <span>选择模型 *</span>
                {provider && <span className="muted">{cleanProviderName(provider.name)}</span>}
              </span>
              <select required value={selectedModel?.id ?? ''} disabled={!models.data?.length}
                onChange={(event) => {
                  setChosenModel(Number(event.target.value));
                  patchForm('reasoningEffort', '');
                }}>
                {!models.data?.length && <option value="">{models.loading ? '正在加载模型…' : '暂无可选模型'}</option>}
                <ModelOptions models={models.data} providers={providers.data} />
              </select>
            </label>
          </div>
          {provider?.api_key_configured === false && (
            <p className="amber">
              {provider.protocol === 'codex_cli'
                ? `${provider.name} 尚未检测到可用登录态${provider.api_key_masked ? `（${provider.api_key_masked}）` : ''}，请在服务器执行 codex login --device-auth。`
                : `${provider.name} 尚未配置 API Key，请在 qsuited.toml 的 [llm.api_keys] 中配置。`}
            </p>
          )}
          <ErrorText message={providers.error} retry={providers.retry} />
          <ErrorText message={models.error && `模型报价 · ${models.error}`} retry={models.retry} />
          <div className="field-grid three">
            <label>
              <span className="label-row">
                <span>单因子上限 (¥)</span>
                {maxCostUsdHint && <span className="mono muted" title={`按 1 USD = ¥${usdToCny} 折算为美元提交`}>{maxCostUsdHint}</span>}
              </span>
              <input className="mono" required inputMode="decimal" value={maxCost} onChange={(event) => setMaxCost(event.target.value)} />
            </label>
            <label>时间窗口（分钟）
              <input className="mono" type="number" min={1} step={1} required value={minutes} onChange={(event) => setMinutes(event.target.value)} />
            </label>
            <label>
              <span className="label-row">
                <span>总费用上限 (¥)（可选）</span>
                {totalUsdHint && <span className="mono muted" title={`按 1 USD = ¥${usdToCny} 折算为美元提交`}>{totalUsdHint}</span>}
              </span>
              <input className="mono" inputMode="decimal" value={total} onChange={(event) => setTotal(event.target.value)} placeholder="不限" />
            </label>
          </div>

          <div className="config-heading job-mode-bar">
            <div className="mode-switch" role="tablist" aria-label="配置方式">
              <button type="button" role="tab" aria-selected={mode === 'ui'}
                className={mode === 'ui' ? 'active' : undefined} onClick={() => switchMode('ui')}>表单配置</button>
              <button type="button" role="tab" aria-selected={mode === 'toml'}
                className={mode === 'toml' ? 'active' : undefined} onClick={() => switchMode('toml')}>TOML 编辑</button>
            </div>
            <button type="button" className="text-button muted" onClick={resetAll} disabled={busy}>恢复默认</button>
          </div>

          {mode === 'ui' ? (
            <div className="form-stack">
              <section className="surface job-section">
                <h3>挖掘方向与生成设置</h3>
                <div className="prompt-header">
                  <label htmlFor="mining-extra-prompt">额外提示词（可选）</label>
                  <div className="prompt-chips">
                    {PROMPT_PRESETS.map((preset) => (
                      <button type="button" key={preset.label} className="prompt-chip"
                        onClick={() => appendPreset(preset.text)}>{preset.label}</button>
                    ))}
                  </div>
                </div>
                <textarea id="mining-extra-prompt" rows={3} value={form.extraPrompt}
                  onChange={(event) => patchForm('extraPrompt', event.target.value)}
                  placeholder="补充研究方向、偏好字段或约束要求，支持多行输入" />
                <div className="field-grid two">
                  <label>每轮生成因子数
                    <input className="mono" type="number" min={1} max={128} step={1} value={form.batchSize}
                      onChange={(event) => patchForm('batchSize', event.target.value)} />
                  </label>
                  <label>单次输出上限（max_tokens，可选）
                    <input className="mono" type="number" min={1} step={1} placeholder="不限" value={form.maxOutputTokens}
                      onChange={(event) => patchForm('maxOutputTokens', event.target.value)} />
                  </label>
                  {selectedModel?.supports_temperature && <label>采样温度
                    <input className="mono" type="number" min={0} max={2} step={0.1} value={form.temperature}
                      onChange={(event) => patchForm('temperature', event.target.value)} />
                  </label>}
                  {!!selectedModel?.reasoning_efforts.length && <label>Reasoning Effort
                    <select value={form.reasoningEffort} onChange={(event) => patchForm('reasoningEffort', event.target.value)}>
                      <option value="">默认（不指定）</option>
                      {selectedModel.reasoning_efforts.map((effort) => <option key={effort} value={effort}>{effort}</option>)}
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
                    <select value={form.universe} onChange={(event) => patchForm('universe', event.target.value)}>
                      <option value="all-stock">全市场 A 股</option>
                      <option value="000905.SH">中证 500</option>
                      <option value="000300.SH">沪深 300</option>
                      <option value="000016.SH">上证 50</option>
                      <option value="all-etf">场内 ETF</option>
                    </select>
                  </label>
                  <label>中性化方式
                    <select value={form.neutralize} onChange={(event) => patchForm('neutralize', event.target.value)}>
                      <option value="sector" disabled={form.universe === 'all-etf'}>一级行业</option>
                      <option value="industry" disabled={form.universe === 'all-etf'}>细分行业</option>
                      <option value="market">全市场</option>
                      <option value="none">不中性化</option>
                    </select>
                  </label>
                  <label>成交价格
                    <select value={form.execPrice} onChange={(event) => patchForm('execPrice', event.target.value)}>
                      <option value="open">次日开盘价</option>
                      <option value="vwap">日内均价 (VWAP)</option>
                    </select>
                  </label>
                </div>
                <div className="field-grid two">
                  <label>开始日期 *
                    <input className="mono" type="date" required value={form.startDate}
                      onChange={(event) => patchForm('startDate', event.target.value)} />
                  </label>
                  <label>结束日期（留空至最新）
                    <input className="mono" type="date" value={form.endDate}
                      onChange={(event) => patchForm('endDate', event.target.value)} />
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
                          <input className="mono" type="number" step="0.05" value={form.minIr}
                            onChange={(event) => patchForm('minIr', event.target.value)} />
                        </label>
                        <label>最低 Fitness
                          <input className="mono" type="number" step="0.05" value={form.minFitness}
                            onChange={(event) => patchForm('minFitness', event.target.value)} />
                        </label>
                        <label>最低 RankIC
                          <input className="mono" type="number" step="0.005" value={form.minRankIc}
                            onChange={(event) => patchForm('minRankIc', event.target.value)} />
                        </label>
                        <label>最大双边换手
                          <input className="mono" type="number" min={0} step="0.1" value={form.maxTurnover}
                            onChange={(event) => patchForm('maxTurnover', event.target.value)} />
                        </label>
                        <label>去重相关上限
                          <input className="mono" type="number" min={0} max={1} step="0.05" value={form.maxCorr}
                            onChange={(event) => patchForm('maxCorr', event.target.value)} />
                        </label>
                        <label>正收益年占比
                          <input className="mono" type="number" min={0} max={1} step="0.05" value={form.posYear}
                            onChange={(event) => patchForm('posYear', event.target.value)} />
                        </label>
                        <label className="check-label check-align">
                          <input type="checkbox" checked={form.autoFlip}
                            onChange={(event) => patchForm('autoFlip', event.target.checked)} />
                          自动翻转负号
                        </label>
                        <label className="check-label">
                          <input type="checkbox" checked={form.windowProbe}
                            onChange={(event) => patchForm('windowProbe', event.target.checked)} />
                          启用窗口尺度探测 (5/20/60/120/250)
                        </label>
                        <label className="check-label check-align">
                          <input type="checkbox" checked={form.allowReplace}
                            onChange={(event) => patchForm('allowReplace', event.target.checked)} />
                          允许替换旧因子
                        </label>
                      </div>
                    </div>

                    <div className="advanced-group">
                      <div className="muted">单波预算</div>
                      <div className="field-grid two">
                        <label>最大轮次
                          <input className="mono" type="number" min={1} step={1} value={form.maxRounds}
                            onChange={(event) => patchForm('maxRounds', event.target.value)} />
                        </label>
                        <label>Token 上限（可选）
                          <input className="mono" type="number" min={1000} step={1} placeholder="不限" value={form.maxTokens}
                            onChange={(event) => patchForm('maxTokens', event.target.value)} />
                        </label>
                      </div>
                      {tokenBudgetLow && recommendedTokens !== undefined && (
                        <div className="amber" style={{ fontSize: 12 }}>
                          当前 Token 上限低于 {parsedRounds} 轮估算合理值（约 {recommendedTokens.toLocaleString()}），可能导致本波次提前中断。
                        </div>
                      )}
                    </div>

                    <div className="advanced-group">
                      <div className="muted">评测细节</div>
                      <div className="field-grid four">
                        <label>最小上市天数
                          <input className="mono" type="number" min={0} step={1} value={form.minListDays}
                            onChange={(event) => patchForm('minListDays', event.target.value)} />
                        </label>
                        <label>单票权重上限
                          <input className="mono" type="number" min={0} max={0.5} step="0.01" value={form.truncation}
                            onChange={(event) => patchForm('truncation', event.target.value)} />
                        </label>
                        <label>信号衰减天数
                          <input className="mono" type="number" min={0} max={60} step={1} value={form.decay}
                            onChange={(event) => patchForm('decay', event.target.value)} />
                        </label>
                        <label>IC 预测期（天）
                          <input className="mono" type="number" min={1} max={60} step={1} value={form.icHorizon}
                            onChange={(event) => patchForm('icHorizon', event.target.value)} />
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
                <label htmlFor="mining-toml">完整 TOML 配置（模型以上方选择为准，无需写 endpoint 和 model）</label>
                <button type="button" className="text-button blue" onClick={() => setManualToml(undefined)}>从当前表单重新生成</button>
              </div>
              {manualToml !== undefined && (
                <p className="toml-notice amber">已手动编辑 TOML；提交时将按下方配置原样下发。</p>
              )}
              <textarea id="mining-toml" className="mono" required rows={14} spellCheck={false}
                value={toml} onChange={(event) => setManualToml(event.target.value)} />
            </div>
          )}

          <ErrorText message={error} />
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button muted" onClick={onClose} disabled={busy}>取消</button>
          <button type="submit" className="button primary" disabled={busy || !selectedModel}>{busy ? '提交中…' : '提交入队'}</button>
        </footer>
      </form>
    </Dialog>
  );
}
