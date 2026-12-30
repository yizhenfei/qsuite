import { parsePeriodGates } from './periodGates';
import { useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import {
  jobDefaults, MiningConfigBody, buildTomlFromForm, parseTomlToForm, validateForm,
} from './JobConfigForm';
import type { ConfigMode, MiningFormState } from './JobConfigForm';
import { applyArenaDefaultsToForm, extractExplicitArenaGatesFromToml } from './arenaJobConfig';
import type { ExplicitArenaGates } from './arenaJobConfig';
import { ModelOptions } from './LlmOptions';
import type { Job, MiningArenaRecord } from '../api/types';
import { DEFAULT_USD_TO_CNY, Dialog, ErrorText, cnyToUsd, decimalInput, errorMessage, isUsd, useQuery } from './ui';
import { loadMiningSettings } from './miningSettings';
import type { MiningConfig } from './miningSettings';

export default function NewJobModal({
  range,
  ranges,
  usdToCny = DEFAULT_USD_TO_CNY,
  onClose,
  onCreated,
}: {
  range?: MiningArenaRecord;
  ranges?: MiningArenaRecord[];
  usdToCny?: string;
  onClose: () => void;
  onCreated: (job: Job) => void;
}) {
  const activeRanges = (ranges ?? (range ? [range] : [])).filter((r) => r.status === 'active');
  const [selectedRangeId, setSelectedRangeId] = useState<number | undefined>(range?.id ?? activeRanges[0]?.id);
  const targetRange = range ?? activeRanges.find((r) => r.id === selectedRangeId) ?? activeRanges[0];
  const isCrypto = targetRange?.market === 'crypto';

  const settings = useQuery(loadMiningSettings);
  const providers = useQuery(api.providers);
  const universes = useQuery(api.miningUniverses, { enabled: !isCrypto });
  const models = useQuery(api.models);
  const [title, setTitle] = useState('');
  const [chosenModel, setChosenModel] = useState<number>();
  const [maxCost, setMaxCost] = useState('');
  const [customMinutes, setMinutes] = useState<string>();
  const [total, setTotal] = useState('');
  const [maxTotalOutputTokens, setMaxTotalOutputTokens] = useState('');
  const [mode, setMode] = useState<ConfigMode>('ui');
  const [overrides, setOverrides] = useState<Partial<MiningFormState>>({});
  const [explicitGates, setExplicitGates] = useState<ExplicitArenaGates>({});
  const [parsedBaseConfig, setParsedBaseConfig] = useState<MiningConfig>();
  const [manualToml, setManualToml] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  if (!settings.data) return (
    <Dialog title="新建 LLM 挖掘任务" wide onClose={onClose}>
      <div className="dialog-body">
        {settings.loading && <span className="muted">正在加载挖矿默认配置…</span>}
        <ErrorText message={settings.error && `挖矿默认配置 · ${settings.error}`} retry={settings.retry} />
      </div>
    </Dialog>
  );

  if (!targetRange) return (
    <Dialog title="新建 LLM 挖掘任务" onClose={onClose}>
      <div className="dialog-body">
        <p className="muted">当前市场暂无启用中的挖掘靶场，请先在「挖掘靶场」中创建一个闭合靶场。</p>
      </div>
      <footer className="dialog-footer">
        <button type="button" className="button" onClick={onClose}>关闭</button>
      </footer>
    </Dialog>
  );

  const activeConfig = parsedBaseConfig ?? settings.data.config;
  const minutes = customMinutes ?? settings.data.minutes;
  const selectedModel = chosenModel === undefined ? models.data?.[0] : models.data?.find((item) => item.id === chosenModel);
  const defaults = applyArenaDefaultsToForm(jobDefaults(activeConfig, selectedModel), targetRange);
  const form = {
    ...defaults,
    ...overrides,
    startDate: targetRange.start_date,
    endDate: targetRange.end_date,
    universe: targetRange.universe,
    neutralize: targetRange.neutralize,
    execPrice: targetRange.exec_price,
    minListDays: String(targetRange.min_list_days),
    icHorizon: String(targetRange.ic_horizon ?? 1),
  };
  const available = isCrypto || !universes.data || universes.data.some((item) => item.id === targetRange.universe);
  const provider = providers.data?.find((item) => item.id === selectedModel?.provider_id);
  const currency = selectedModel?.schedule.currency;
  const usdModel = currency ? isUsd(currency) : false;
  const toml = mode === 'toml'
    ? manualToml ?? buildTomlFromForm(form, activeConfig, selectedModel, targetRange, explicitGates)
    : '';
  const maxCostUsdHint = usdModel && decimalInput(maxCost, true) ? `≈ $${cnyToUsd(maxCost, usdToCny, 2)}` : undefined;
  const totalUsdHint = usdModel && total.trim() && decimalInput(total, true) ? `≈ $${cnyToUsd(total, usdToCny, 2)}` : undefined;

  function selectModel(id: number) {
    setChosenModel(id);
    setOverrides((current) => {
      const next = { ...current };
      const model = models.data?.find((item) => item.id === id);
      if (next.reasoningEffort && !model?.reasoning_efforts.includes(next.reasoningEffort)) delete next.reasoningEffort;
      return next;
    });
    setError(undefined);
  }

  function patchForm<K extends keyof MiningFormState>(key: K, value: MiningFormState[K]) {
    setOverrides((current) => ({ ...current, [key]: value }));
    if (key === 'minRankIc') {
      setExplicitGates((current) => ({ ...current, minRankIcMean: true }));
    } else if (key === 'maxTurnover') {
      setExplicitGates((current) => ({ ...current, maxTwoSidedTurnover: true }));
    }
  }

  function switchMode(next: ConfigMode) {
    if (next === mode) return;
    if (next === 'toml') {
      const periods = parsePeriodGates(form.periods, targetRange);
      if (!periods.ok) return setError(periods.error);
    }
    if (mode === 'toml' && next === 'ui' && manualToml !== undefined) {
      const parsed = parseTomlToForm(manualToml, activeConfig);
      if (parsed.error) {
        setError(parsed.error);
        return;
      }
      const tomlExplicit = extractExplicitArenaGatesFromToml(manualToml);
      const nextOverrides: Partial<MiningFormState> = { ...parsed.form };
      if (!tomlExplicit.minRankIcMean) delete nextOverrides.minRankIc;
      if (!tomlExplicit.maxTwoSidedTurnover) delete nextOverrides.maxTurnover;
      if (!tomlExplicit.icHorizon) delete nextOverrides.icHorizon;
      setParsedBaseConfig(parsed.config);
      setOverrides(nextOverrides);
      setExplicitGates(tomlExplicit);
      setManualToml(undefined);
    }
    setMode(next);
    setError(undefined);
  }

  function resetAll() {
    setMinutes(undefined);
    setParsedBaseConfig(undefined);
    setOverrides({ extraPrompt: form.extraPrompt });
    setExplicitGates({});
    setManualToml(undefined);
    setError(undefined);
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const windowSecs = Number(minutes) * 60;
    if (!selectedModel) return setError('请选择计价模型');
    if ((maxCost.trim() && !decimalInput(maxCost, true)) || (total.trim() && !decimalInput(total, true))) {
      return setError('费用上限须为大于零的十进制金额');
    }
    if (!/^\d+$/.test(minutes) || !Number.isSafeInteger(windowSecs) || windowSecs <= 0) {
      return setError('时间窗口须为正整数分钟');
    }
    const tokenLimit = maxTotalOutputTokens.trim();
    if (tokenLimit && (!Number.isSafeInteger(Number(tokenLimit)) || Number(tokenLimit) <= 0)) {
      return setError('总输出 Token 上限须为正整数');
    }

    let configToml: string;
    if (mode === 'ui') {
      const periods = parsePeriodGates(form.periods, targetRange);
      if (!periods.ok) return setError(periods.error);
      const validationError = validateForm(form, selectedModel);
      if (validationError) return setError(validationError);
      configToml = buildTomlFromForm(form, activeConfig, selectedModel, targetRange, explicitGates);
    } else {
      if (!toml.trim()) return setError('请输入 TOML 配置');
      const parsed = parseTomlToForm(toml, activeConfig);
      if (parsed.error) return setError(parsed.error);
      const periods = parsePeriodGates(parsed.form.periods, targetRange);
      if (!periods.ok) return setError(periods.error);
      configToml = toml;
    }

    setBusy(true);
    try {
      if (!available) return setError(`靶场标的池 ${targetRange.universe} 当前不可用`);
      const maxCostInModelCurrency = maxCost.trim()
        ? (usdModel ? cnyToUsd(maxCost.trim(), usdToCny, 4) : maxCost.trim())
        : undefined;
      const maxTotalInModelCurrency = total.trim()
        ? (usdModel ? cnyToUsd(total.trim(), usdToCny, 4) : total.trim())
        : undefined;
      const job = await api.submitJob({
        mining_arena_id: targetRange.id,
        title: title.trim() || selectedModel.display_name,
        model_id: selectedModel.id,
        config_toml: configToml,
        cost_policy: {
          max_cost_per_factor: maxCostInModelCurrency,
          window_secs: windowSecs,
          max_total_cost: maxTotalInModelCurrency,
          max_total_output_tokens: tokenLimit ? Number(tokenLimit) : undefined,
        },
      });
      onCreated(job);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title="新建 LLM 挖掘任务" wide onClose={onClose} busy={busy}>
      <form className="dialog-form" onSubmit={submit}>
        <div className="dialog-body form-stack">
          {!range && (
            <label>目标挖掘靶场 *
              <select
                value={targetRange.id}
                onChange={(e) => {
                  setSelectedRangeId(Number(e.target.value));
                  setManualToml(undefined);
                  setExplicitGates({});
                  setOverrides((current) => {
                    const next = { ...current };
                    delete next.icHorizon;
                    delete next.periods;
                    delete next.minRankIc;
                    delete next.maxTurnover;
                    return next;
                  });
                }}
              >
                {activeRanges.map((r) => (
                  <option key={r.id} value={r.id}>
                    {r.name}（{r.universe} · {r.start_date} ~ {r.end_date}）
                  </option>
                ))}
              </select>
            </label>
          )}
          <div className="field-grid two">
            <label>任务名称（可选）
              <input value={title} onChange={(event) => setTitle(event.target.value)} />
            </label>
            <label>
              <span className="label-row">
                <span>选择模型 *</span>
                {provider && <span className="muted">{provider.name}</span>}
              </span>
              <select required value={selectedModel?.id ?? ''} disabled={!models.data?.length}
                onChange={(event) => selectModel(Number(event.target.value))}>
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
          <div className="field-grid two">
            <label>
              <span className="label-row">
                <span>单因子上限 (¥)（可选）</span>
                {maxCostUsdHint && <span className="mono muted" title={`按 1 USD = ¥${usdToCny} 折算为美元提交`}>{maxCostUsdHint}</span>}
              </span>
              <input className="mono" placeholder="不限" inputMode="decimal" value={maxCost} onChange={(event) => setMaxCost(event.target.value)} />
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
            <label>总输出 Token 上限（可选）
              <input className="mono" type="number" min={1} step={1} placeholder="不限"
                value={maxTotalOutputTokens} onChange={(event) => setMaxTotalOutputTokens(event.target.value)} />
            </label>
          </div>

          {!isCrypto && <ErrorText message={universes.error} retry={universes.retry} />}
          {!isCrypto && universes.data && !available && <ErrorText message={`靶场股票池 ${targetRange.universe} 当前不可用`} />}
          <MiningConfigBody range={targetRange}
            universes={universes.data}
            mode={mode}
            onModeChange={switchMode}
            form={form}
            defaults={defaults}
            patchForm={patchForm}
            onResetAll={resetAll}
            selectedModel={selectedModel}
            toml={toml}
            manualToml={manualToml}
            onManualTomlChange={setManualToml}
            busy={busy}
          />

          <ErrorText message={error} />
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button muted" onClick={onClose} disabled={busy}>取消</button>
          <button type="submit" className="button primary" disabled={busy || !selectedModel || !available}>{busy ? '提交中…' : '提交入队'}</button>
        </footer>
      </form>
    </Dialog>
  );
}
