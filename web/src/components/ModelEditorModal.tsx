import { useId, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import { modelParameters, numericParameters, optionalNumber, validateParameters } from './llmParameters';
import { ProviderOptions, SortOrderInput, validSortOrder } from './LlmOptions';
import type { LlmModel, LlmModelInput, LlmProvider, PricingSource, ModelSchedule, PriceRates, TierRule } from '../api/types';
import { Dialog, ErrorText, Icon, decimalInput, errorMessage, rateFields, weekdayOrder, weekdays } from './ui';

type RuleDraft = TierRule & { key: number };

const rateKeys = Object.keys(rateFields) as (keyof PriceRates)[];
const emptyRates: PriceRates = {
  input_cache_hit_per_1m: '', input_cache_miss_per_1m: '', output_per_1m: '',
};
const emptyWindow = { start: '', end: '' };

function cleanRates(rates: PriceRates): PriceRates {
  return {
    input_cache_hit_per_1m: rates.input_cache_hit_per_1m.trim(),
    input_cache_miss_per_1m: rates.input_cache_miss_per_1m.trim(),
    output_per_1m: rates.output_per_1m.trim(),
  };
}

function Rates({ rates, currency, onChange }: { rates: PriceRates; currency: string; onChange: (rates: PriceRates) => void }) {
  return (
    <div className="field-grid three">
      {rateKeys.map((key) => (
        <label key={key}>{rateFields[key]}{currency ? ` (${currency})` : ''}
          <input className="mono" inputMode="decimal" required value={rates[key]} placeholder="0.00"
            onChange={(event) => onChange({ ...rates, [key]: event.target.value })} />
        </label>
      ))}
    </div>
  );
}

export default function ModelEditorModal({ providers, sources, initial, onClose, onSaved }: {
  providers: LlmProvider[];
  sources: PricingSource[];
  initial?: LlmModel;
  onClose: () => void;
  onSaved: (model: LlmModel) => void;
}) {
  const [providerId, setProviderId] = useState(initial?.provider_id ?? '');
  const [sourceId, setSourceId] = useState(initial?.pricing_source_id ?? null);
  const [model, setModel] = useState(initial?.api_model ?? '');
  const [displayName, setDisplayName] = useState(initial?.display_name ?? '');
  const [temperature, setTemperature] = useState(initial?.supports_temperature ?? true);
  const [jsonObject, setJsonObject] = useState(initial?.supports_json_object ?? true);
  const [efforts, setEfforts] = useState(initial?.reasoning_efforts.join(', ') ?? '');
  const [sortOrder, setSortOrder] = useState(String(initial?.sort_order ?? 0));
  const [defaultEffort, setDefaultEffort] = useState(initial?.default_reasoning_effort ?? '');
  const [parameters, setParameters] = useState(() => modelParameters(initial));
  const effortOptions = [...new Set(efforts.split(/[,，]/).map((value) => value.trim()).filter(Boolean))];
  const providerSources = sources.filter((source) => source.provider_id === providerId);
  const [currency, setCurrency] = useState(initial?.schedule.currency ?? 'CNY');
  const [timezone, setTimezone] = useState(String(initial?.schedule.timezone_offset_minutes ?? 480));
  const [defaultName, setDefaultName] = useState(initial?.schedule.default_tier_name ?? 'off_peak');
  const [defaultRates, setDefaultRates] = useState(initial?.schedule.default_tier ?? emptyRates);
  const [rules, setRules] = useState<RuleDraft[]>(() => (initial?.schedule.override_rules ?? []).map((rule, key) => ({ ...rule, key })));
  const ruleKey = useRef(rules.length);
  const currencyID = useId();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  function editRule(key: number, fields: Partial<TierRule>) {
    setRules((current) => current.map((rule) => rule.key === key ? { ...rule, ...fields } : rule));
  }

  function addRule() {
    const key = ruleKey.current++;
    setRules((current) => [...current, {
      key, name: '', weekdays: weekdayOrder.slice(0, 5), exclude_cn_holidays: false,
      windows: [emptyWindow], rates: emptyRates,
    }]);
  }

  function moveRule(index: number, step: -1 | 1) {
    setRules((current) => {
      const next = [...current];
      [next[index], next[index + step]] = [next[index + step], next[index]];
      return next;
    });
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    if (!validSortOrder(sortOrder)) return setError('排序值须为 32 位有符号整数');
    if (defaultEffort && !effortOptions.includes(defaultEffort)) return setError('默认推理强度须在支持列表中');
    const parameterError = validateParameters(parameters, temperature);
    if (parameterError) return setError(parameterError);
    const offset = Number(timezone);
    if (!model.trim() || !currency.trim() || !defaultName.trim()) return setError('请填写模型、币种和默认时段名称');
    if (!/^-?\d+$/.test(timezone) || Math.abs(offset) > 1439) return setError('时区偏移须为 −1439 到 1439 的整数分钟');
    if ([defaultRates, ...rules.map((rule) => rule.rates)].some((rates) => rateKeys.some((key) => !decimalInput(rates[key])))) {
      return setError('每项费率须为非负的十进制金额');
    }
    for (const [index, rule] of rules.entries()) {
      if (!rule.name.trim() || !rule.weekdays.length || !rule.windows.length) {
        return setError(`规则 ${index + 1} 需要名称、适用日期和时间区间`);
      }
      if (rule.windows.some(({ start, end }) => !start || !end || start === end)) {
        return setError(`规则 ${index + 1} 的开始和结束时间须不同`);
      }
    }
    const schedule: ModelSchedule = {
      model: model.trim(),
      currency: currency.trim(),
      timezone_offset_minutes: offset,
      default_tier_name: defaultName.trim(),
      default_tier: cleanRates(defaultRates),
      override_rules: rules.map(({ name, weekdays, exclude_cn_holidays, windows, rates }) => ({
        name: name.trim(), weekdays, exclude_cn_holidays, windows, rates: cleanRates(rates),
      })),
    };
    const input: LlmModelInput = {
      provider_id: providerId,
      api_model: model.trim(),
      display_name: displayName.trim() || model.trim(),
      supports_temperature: temperature,
      supports_json_object: jsonObject,
      sort_order: Number(sortOrder),
      reasoning_efforts: effortOptions,
      default_reasoning_effort: defaultEffort || null,
      default_temperature: temperature ? optionalNumber(parameters.temperature) : null,
      default_max_tokens: optionalNumber(parameters.maxOutputTokens),
      default_batch_size: optionalNumber(parameters.batchSize),
      timeout_secs: optionalNumber(parameters.timeoutSecs),
      max_retries: optionalNumber(parameters.maxRetries),
      pricing_source_id: sourceId,
      schedule,
    };
    setBusy(true);
    try {
      onSaved(initial ? await api.updateModel(initial.id, input) : await api.createModel(input));
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog wide title={initial ? '编辑模型报价' : '手动新增模型'} onClose={onClose} busy={busy}>
      <form className="dialog-form" onSubmit={save}>
        <div className="dialog-body form-stack">
          <div className="field-grid two">
            <label>供应商
              <select required value={providerId} onChange={(event) => {
                const nextId = event.target.value;
                setProviderId(nextId);
                setSourceId(null);
                if (!initial) {
                  const selected = providers.find((item) => item.id === nextId);
                  if (selected?.protocol === 'codex_cli') {
                    setTemperature(false);
                    setCurrency('USD');
                  }
                }
              }}>
                <ProviderOptions providers={providers} />
              </select>
            </label>
            <label>定价抓取源
              <select value={sourceId ?? ''} onChange={(event) => setSourceId(event.target.value ? Number(event.target.value) : null)}>
                <option value="">手动定价</option>
                {sourceId !== null && !providerSources.some(({ id }) => id === sourceId) && <option value={sourceId}>#{sourceId}</option>}
                {providerSources.map(({ id, name }) => <option key={id} value={id}>{name}</option>)}
              </select>
            </label>
            <SortOrderInput value={sortOrder} onChange={setSortOrder} />
            <label>API 模型名<input className="mono" required value={model} onChange={(event) => setModel(event.target.value)} /></label>
            <label>显示名称（可选）<input value={displayName} placeholder={model} onChange={(event) => setDisplayName(event.target.value)} /></label>
          </div>
          <div className="weekday-list">
            <label className="check-label"><input type="checkbox" checked={temperature}
              onChange={(event) => setTemperature(event.target.checked)} />支持采样温度</label>
            <label className="check-label"><input type="checkbox" checked={jsonObject}
              onChange={(event) => setJsonObject(event.target.checked)} />支持 JSON 对象</label>
          </div>
          <label>Reasoning Effort（可选，用逗号分隔）
            <input className="mono" placeholder="low, medium, high" value={efforts} onChange={(event) => setEfforts(event.target.value)} />
          </label>
          <fieldset className="editor-block form-stack">
            <legend>模型默认参数（可留空）</legend>
            <div className="field-grid three">
              <label>默认推理强度
                <select value={defaultEffort} onChange={(event) => setDefaultEffort(event.target.value)}>
                  <option value="">不指定</option>
                  {defaultEffort && !effortOptions.includes(defaultEffort) && (
                    <option value={defaultEffort} disabled>{defaultEffort}（不支持）</option>
                  )}
                  {effortOptions.map((effort) => <option key={effort} value={effort}>{effort}</option>)}
                </select>
              </label>
              {numericParameters.map(({ field, label, min, max }) => (
                <label key={field}>{label}
                  <input className="mono" type="number" min={min} max={max} step={field === 'temperature' ? 'any' : 1}
                    disabled={field === 'temperature' && !temperature}
                    value={field === 'temperature' && !temperature ? '' : parameters[field]}
                    onChange={(event) => setParameters({ ...parameters, [field]: event.target.value })} />
                </label>
              ))}
            </div>
          </fieldset>
          <div className="field-grid two">
            <label>币种<input className="mono" required list={currencyID} value={currency} onChange={(event) => setCurrency(event.target.value)} /></label>
            <datalist id={currencyID}><option value="CNY" /><option value="USD" /></datalist>
            <label>UTC 偏移（分钟）<input className="mono" required type="number" min={-1439} max={1439} step={1}
              value={timezone} onChange={(event) => setTimezone(event.target.value)} /></label>
          </div>

          <fieldset className="editor-block form-stack">
            <legend>默认时段 · 每百万 Tokens</legend>
            <label>时段名称<input className="mono" required value={defaultName} onChange={(event) => setDefaultName(event.target.value)} /></label>
            <Rates rates={defaultRates} currency={currency} onChange={setDefaultRates} />
          </fieldset>

          <div className="section-heading">
            <div><h3>覆盖规则</h3><span className="muted">按顺序应用首条匹配规则</span></div>
            <button type="button" className="button muted" onClick={addRule}>+ 添加规则</button>
          </div>
          {rules.map((rule, index) => (
            <fieldset key={rule.key} className="editor-block form-stack">
              <legend>规则 <span className="mono">{index + 1}</span></legend>
              <div className="rule-heading">
                <label>时段名称<input className="mono" required value={rule.name} placeholder="peak"
                  onChange={(event) => editRule(rule.key, { name: event.target.value })} /></label>
                <div className="row-buttons">
                  <button type="button" className="icon-button" aria-label={`上移规则 ${index + 1}`}
                    disabled={index === 0} onClick={() => moveRule(index, -1)}><Icon name="up" /></button>
                  <button type="button" className="icon-button" aria-label={`下移规则 ${index + 1}`}
                    disabled={index === rules.length - 1} onClick={() => moveRule(index, 1)}><Icon name="down" /></button>
                  <button type="button" className="text-button red" onClick={() => setRules((items) => items.filter(({ key }) => key !== rule.key))}>移除规则</button>
                </div>
              </div>
              <div className="weekday-list" role="group" aria-label="适用日期">
                {weekdayOrder.map((day) => (
                  <label className="check-label" key={day}>
                    <input type="checkbox" checked={rule.weekdays.includes(day)} onChange={(event) =>
                      editRule(rule.key, { weekdays: event.target.checked ? [...rule.weekdays, day] : rule.weekdays.filter((item) => item !== day) })} />
                    {weekdays[day]}
                  </label>
                ))}
              </div>
              <label className="check-label"><input type="checkbox" checked={rule.exclude_cn_holidays}
                onChange={(event) => editRule(rule.key, { exclude_cn_holidays: event.target.checked })} />
                排除中国法定节假日
              </label>
              <div className="form-stack windows-editor">
                {rule.windows.map((window, windowIndex) => (
                  <div className="time-window" key={windowIndex}>
                    <label>开始时间<input className="mono" type="time" required value={window.start}
                      onChange={(event) => editRule(rule.key, { windows: rule.windows.map((item, i) =>
                        i === windowIndex ? { ...item, start: event.target.value } : item) })} /></label>
                    <label>结束时间<input className="mono" type="time" required value={window.end}
                      onChange={(event) => editRule(rule.key, { windows: rule.windows.map((item, i) =>
                        i === windowIndex ? { ...item, end: event.target.value } : item) })} /></label>
                    <button type="button" className="text-button muted" aria-label={`移除时间区间 ${windowIndex + 1}`}
                      disabled={rule.windows.length === 1} onClick={() => editRule(rule.key, { windows: rule.windows.filter((_, i) => i !== windowIndex) })}>移除</button>
                  </div>
                ))}
                <button type="button" className="text-button muted self-start" onClick={() => editRule(rule.key, { windows: [...rule.windows, emptyWindow] })}>+ 添加时间区间</button>
              </div>
              <Rates rates={rule.rates} currency={currency} onChange={(rates) => editRule(rule.key, { rates })} />
            </fieldset>
          ))}
          <ErrorText message={error} />
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button muted" onClick={onClose} disabled={busy}>取消</button>
          <button type="submit" className="button primary" disabled={busy}>{busy ? '保存中…' : '保存'}</button>
        </footer>
      </form>
    </Dialog>
  );
}
