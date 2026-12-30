import { PeriodGateFields } from './PeriodGateFields';
import { parsePeriodGates, periodInputsFromToml, writePeriodGatesToToml } from './periodGates';
import type { PeriodGateInputs } from './periodGates';
import { UniverseSelect } from './UniverseSelect';
import { isStockOnlyNeutralize } from './studyLabels';
import { useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import { applyEdits, loadMiningSettings, parseSettings, readSettings, sections, serializeConfig, unpackSettings } from './miningSettings';
import type { Edits, MiningConfig } from './miningSettings';
import { ErrorText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

export default function MiningSettingsCard({ notify }: { notify: Notify }) {
  const query = useQuery(loadMiningSettings);
  const universes = useQuery(api.miningUniverses);
  const [minutes, setMinutes] = useState<string>();
  const [base, setBase] = useState<MiningConfig>();
  const [edits, setEdits] = useState<Edits>({});
  const [periods, setPeriods] = useState<PeriodGateInputs>();
  const [raw, setRaw] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const config = base ?? query.data?.config;
  const windowMinutes = minutes ?? query.data?.minutes ?? '';

  const etf = (edits['eval.universe'] ?? config?.eval.universe) === 'all-etf';

  function change(path: string, value: string | boolean) {
    const next = { ...edits, [path]: value };
    const neutralize = next['eval.neutralize'] ?? config?.eval.neutralize;
    if (path === 'eval.universe' && value === 'all-etf' && isStockOnlyNeutralize(String(neutralize ?? ''))) {
      next['eval.neutralize'] = 'market';
    }
    setEdits(next);
  }

  function formToml(base: MiningConfig) {
    const config = applyEdits(base, edits);
    if (periods) {
      const parsed = parsePeriodGates(periods);
      if (!parsed.ok) throw new Error(parsed.error);
      writePeriodGatesToToml(config.quality_gate, parsed.value);
    }
    return serializeConfig(config);
  }

  function switchMode() {
    if (!config) return;
    try {
      if (raw === undefined) setRaw(formToml(config));
      else {
        setBase(parseSettings(raw));
        setEdits({});
        setPeriods(undefined);
        setRaw(undefined);
      }
      setError(undefined);
    } catch (cause) {
      setError(errorMessage(cause));
    }
  }

  function restore() {
    if (!query.data) return;
    try {
      const defaults = readSettings(query.data.defaults);
      setMinutes(defaults.minutes);
      setBase(defaults.config);
      setEdits({});
      setPeriods(undefined);
      if (raw !== undefined) setRaw(query.data.defaults.config_toml);
      setError(undefined);
    } catch (cause) {
      setError(errorMessage(cause));
    }
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!config || busy) return;
    const seconds = Number(windowMinutes) * 60;
    if (!Number.isSafeInteger(seconds) || seconds <= 0 || !/^\d+$/.test(windowMinutes)) {
      return setError('成本观察窗口须为正整数分钟');
    }
    setError(undefined);
    try {
      const toml = raw ?? formToml(config);
      const { eval: evaluation, window_probe, dedup_gate } = parseSettings(toml);
      if (evaluation.end_date && String(evaluation.end_date) < String(evaluation.start_date)) {
        return setError('评测结束日期不能早于开始日期');
      }
      if (window_probe.enabled && Array.isArray(window_probe.grid) && !window_probe.grid.length) {
        return setError('启用窗口探测时请填写探测窗口');
      }
      if (Number(dedup_gate.coarse_margin) > Number(dedup_gate.max_abs_rank_corr)) {
        return setError('粗筛余量不能超过绝对秩相关系数上限');
      }
      setBusy(true);
      const updated = await api.updateMiningSettings({ config_toml: toml, window_secs: seconds });
      const current = unpackSettings(updated);
      query.update(() => current);
      setMinutes(undefined);
      setBase(undefined);
      setEdits({});
      setPeriods(undefined);
      if (raw !== undefined) setRaw(updated.current.config_toml);
      notify('挖矿默认配置已保存，新建任务将使用此配置');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="surface settings-card form-stack" onSubmit={save}>
      <div className="panel-heading">
        <h2>因子挖矿默认配置</h2>
        <span className="muted">仅用于新建任务，任务参数优先于模型默认值，模型默认值优先于全站配置</span>
      </div>
      <ErrorText message={universes.error} retry={universes.retry} />
      <ErrorText message={query.error} retry={query.retry} />
      {query.loading && <span className="muted">正在加载挖矿默认配置…</span>}
      {config && <fieldset disabled={busy} className="form-stack">
        <div className="config-heading">
          <label>成本观察窗口（分钟）
            <input type="number" className="mono" min={1} step={1} required value={windowMinutes}
              onChange={event => setMinutes(event.target.value)} />
          </label>
          <button type="button" className="button muted" onClick={switchMode}>
            {raw === undefined ? '高级 TOML 编辑' : '返回表单'}
          </button>
        </div>
        {raw !== undefined ? (
          <label className="config-input">完整 TOML 配置
            <textarea className="mono" rows={24} required spellCheck={false} value={raw}
              onChange={event => setRaw(event.target.value)} />
          </label>
        ) : sections.map(({ name, title, fields }) => (
          <section className="surface job-section" key={name}>
            <h3>{title}</h3>
            <div className="field-grid four">
              {fields.map(({ key, label, kind, min, max, optional, options }) => {
                const path = `${name}.${key}`;
                const value = edits[path] ?? config[name][key] ?? '';
                if (kind === 'boolean') return (
                  <label key={key} className="check-label">
                    <input type="checkbox" checked={value === true} onChange={event => change(path, event.target.checked)} />
                    {label}
                  </label>
                );
                return (
                  <label key={key} title={path}>{label}
                    {path === 'eval.universe' ? (
                      <UniverseSelect options={universes.data} value={String(value)} onChange={next => change(path, next)} />
                    ) : options ? (
                      <select value={String(value)} onChange={event => change(path, event.target.value)}>
                        {optional && <option value="">未指定</option>}
                        {value && !Object.hasOwn(options, String(value)) && <option>{String(value)}</option>}
                        {Object.entries(options).map(([id, text]) => (
                          <option key={id} value={id} disabled={etf && key === 'neutralize' && isStockOnlyNeutralize(id)}>
                            {text}
                          </option>
                        ))}
                      </select>
                    ) : (
                      <input className="mono" type={kind === 'grid' ? 'text' : kind === 'date' ? 'date' : 'number'}
                        required={!optional && kind !== 'grid'} min={min} max={max} step={kind === 'float' ? 'any' : 1}
                        placeholder={optional ? '未指定' : undefined} value={String(value)}
                        onChange={event => change(path, event.target.value)} />
                    )}
                  </label>
                );
              })}
            </div>
            {name === 'quality_gate' && (
              <PeriodGateFields values={periods ?? periodInputsFromToml(config.quality_gate)} onChange={setPeriods} />
            )}
          </section>
        ))}
        <div className="settings-actions">
          <button type="button" className="button muted" onClick={restore}>填入出厂默认值</button>
          <button type="submit" className="button primary">{busy ? '保存中…' : '保存挖矿配置'}</button>
        </div>
      </fieldset>}
      <ErrorText message={error} />
    </form>
  );
}
