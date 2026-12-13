import { parse } from 'smol-toml';
import { useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import {
  jobDefaults, MiningConfigBody, buildTomlFromForm, validateForm,
} from './JobConfigForm';
import type { ConfigMode, MiningFormState } from './JobConfigForm';
import { ModelOptions } from './LlmOptions';
import type { Job } from '../api/types';
import { DEFAULT_USD_TO_CNY, Dialog, ErrorText, cnyToUsd, decimalInput, errorMessage, isUsd, useQuery } from './ui';
import { loadMiningSettings } from './miningSettings';

export default function NewJobModal({
  usdToCny = DEFAULT_USD_TO_CNY,
  onClose,
  onCreated,
}: {
  usdToCny?: string;
  onClose: () => void;
  onCreated: (job: Job) => void;
}) {
  const settings = useQuery(loadMiningSettings);
  const providers = useQuery(api.providers);
  const universes = useQuery(api.miningUniverses);
  const models = useQuery(api.models);
  const [title, setTitle] = useState('');
  const [chosenModel, setChosenModel] = useState<number>();
  const [maxCost, setMaxCost] = useState('');
  const [customMinutes, setMinutes] = useState<string>();
  const [total, setTotal] = useState('');
  const [maxTotalOutputTokens, setMaxTotalOutputTokens] = useState('');
  const [mode, setMode] = useState<ConfigMode>('ui');
  const [overrides, setOverrides] = useState<Partial<MiningFormState>>({});
  const [manualToml, setManualToml] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  if (!settings.data) return (
    <Dialog title="新建持续挖掘任务" wide onClose={onClose}>
      <div className="dialog-body">
        {settings.loading && <span className="muted">正在加载挖矿默认配置…</span>}
        <ErrorText message={settings.error && `挖矿默认配置 · ${settings.error}`} retry={settings.retry} />
      </div>
    </Dialog>
  );

  const { config } = settings.data;
  const minutes = customMinutes ?? settings.data.minutes;
  const selectedModel = chosenModel === undefined ? models.data?.[0] : models.data?.find((item) => item.id === chosenModel);
  const defaults = jobDefaults(config, selectedModel);
  const form = { ...defaults, ...overrides };
  const available = universes.data?.some(item => item.id === form.universe);
  const provider = providers.data?.find((item) => item.id === selectedModel?.provider_id);
  const currency = selectedModel?.schedule.currency;
  const usdModel = currency ? isUsd(currency) : false;
  const toml = mode === 'toml' ? manualToml ?? buildTomlFromForm(form, config, selectedModel) : '';
  const maxCostUsdHint = usdModel && decimalInput(maxCost, true) ? `≈ $${cnyToUsd(maxCost, usdToCny, 2)}` : undefined;
  const totalUsdHint = usdModel && total.trim() && decimalInput(total, true) ? `≈ $${cnyToUsd(total, usdToCny, 2)}` : undefined;

  function selectModel(id: number) {
    setChosenModel(id);
    setOverrides((current) => {
      const next = { ...current };
      const model = models.data?.find(item => item.id === id);
      if (next.reasoningEffort && !model?.reasoning_efforts.includes(next.reasoningEffort)) delete next.reasoningEffort;
      return next;
    });
    setError(undefined);
  }

  function patchForm<K extends keyof MiningFormState>(key: K, value: MiningFormState[K]) {
    setOverrides((current) => {
      const next = { ...current, [key]: value };
      if (key === 'universe' && value === 'all-etf' && (form.neutralize === 'sector' || form.neutralize === 'industry')) {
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

  function resetAll() {
    setMinutes(undefined);
    setOverrides({ extraPrompt: form.extraPrompt });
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
      const validationError = validateForm(form, selectedModel);
      if (validationError) return setError(validationError);
      configToml = buildTomlFromForm(form, config, selectedModel);
    } else {
      if (!toml.trim()) return setError('请输入 TOML 配置');
      configToml = toml;
    }

    setBusy(true);
    try {
      const evaluation = parse(configToml, { integersAsBigInt: true, unsafeKeyBehaviour: 'throw' }).eval;
      const universe = evaluation && typeof evaluation === 'object' && 'universe' in evaluation
        ? evaluation.universe : config.eval.universe;
      if (!universes.data?.some(item => item.id === universe)) {
        return setError('股票池当前不可用，请重新选择');
      }
      const maxCostInModelCurrency = maxCost.trim()
        ? (usdModel ? cnyToUsd(maxCost.trim(), usdToCny, 4) : maxCost.trim())
        : undefined;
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

          <ErrorText message={universes.error} retry={universes.retry} />
          <MiningConfigBody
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
          <button type="submit" className="button primary" disabled={busy || !selectedModel || !universes.data || (mode === 'ui' && !available)}>{busy ? '提交中…' : '提交入队'}</button>
        </footer>
      </form>
    </Dialog>
  );
}
