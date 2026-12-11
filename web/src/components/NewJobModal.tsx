import { useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { Job } from '../api/types';
import { Dialog, ErrorText, currencySymbol, decimalInput, errorMessage, useQuery } from './ui';

const template = `[llm]
endpoint = "https://api.deepseek.com/v1"
batch_size = 6

[eval]
start_date = "2020-01-01"
end_date = "2024-12-31"
universe = "all-stock"
neutralize = "sector"`;

export default function NewJobModal({ onClose, onCreated }: { onClose: () => void; onCreated: (job: Job) => void }) {
  const models = useQuery(api.models);
  const [title, setTitle] = useState('');
  const [chosenModel, setChosenModel] = useState<string>();
  const [extraPrompt, setExtraPrompt] = useState('');
  const [toml, setToml] = useState(template);
  const [mode, setMode] = useState<'inline' | 'path'>('inline');
  const [path, setPath] = useState('');
  const [maxCost, setMaxCost] = useState('5.00');
  const [minutes, setMinutes] = useState('60');
  const [total, setTotal] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const model = chosenModel ?? models.data?.find((item) => item.model === 'deepseek-flash')?.model ?? models.data?.[0]?.model ?? '';
  const currency = models.data?.find((item) => item.model === model)?.currency;
  const units = currency ? ` (${currencySymbol(currency).trim()})` : '';

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const windowSecs = Number(minutes) * 60;
    if (!model) return setError('请选择计价模型');
    if (!decimalInput(maxCost, true) || (total.trim() && !decimalInput(total, true))) {
      return setError('费用上限须为大于零的十进制金额');
    }
    if (!/^\d+$/.test(minutes) || !Number.isSafeInteger(windowSecs) || windowSecs <= 0) {
      return setError('时间窗口须为正整数分钟');
    }
    if (mode === 'inline' && !toml.trim()) return setError('请输入 TOML 配置');
    if (mode === 'path' && !path.trim()) return setError('请输入服务端本地路径');
    const config = mode === 'inline' ? { config_toml: toml } : { config_path: path.trim() };
    setBusy(true);
    try {
      const job = await api.submitJob({
        title: title.trim() || undefined,
        extra_prompt: extraPrompt.trim() || undefined,
        ...config,
        cost_policy: {
          pricing_model: model,
          max_cost_per_factor: maxCost.trim(),
          window_secs: windowSecs,
          max_total_cost: total.trim() || undefined,
        },
      });
      onCreated(job);
    } catch (error) {
      setError(errorMessage(error));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title="新建持续挖掘任务" onClose={onClose} busy={busy}>
      <form className="dialog-form" onSubmit={submit}>
        <div className="dialog-body form-stack">
          <div className="field-grid two">
            <label>任务名称（可选）<input value={title} onChange={(event) => setTitle(event.target.value)} placeholder="全市场量价挖掘" /></label>
            <label>选择模型 *
              <select className="mono" required value={model} disabled={!models.data?.length} onChange={(event) => setChosenModel(event.target.value)}>
                {!models.data?.length && <option value="">{models.loading ? '正在加载模型…' : '暂无可选模型'}</option>}
                {models.data?.map((item) => <option key={item.model} value={item.model}>{item.model}</option>)}
              </select>
            </label>
          </div>
          <ErrorText message={models.error && `模型报价 · ${models.error}`} retry={models.retry} />
          <div className="field-grid three">
            <label>单因子上限{units}<input className="mono" required inputMode="decimal" value={maxCost} onChange={(event) => setMaxCost(event.target.value)} /></label>
            <label>时间窗口（分钟）<input className="mono" type="number" min={1} step={1} required value={minutes} onChange={(event) => setMinutes(event.target.value)} /></label>
            <label>总费用上限{units}（可选）<input className="mono" inputMode="decimal" value={total} onChange={(event) => setTotal(event.target.value)} placeholder="不限" /></label>
          </div>
          <label>额外提示词（extra_prompt，可选）
            <textarea rows={3} value={extraPrompt} onChange={(event) => setExtraPrompt(event.target.value)}
              placeholder="例如：优先组合库内使用次数较少的字段与算子，避免与已有反转因子高度相关" />
          </label>
          <div className="config-input">
            <div className="config-heading">
              <label htmlFor={mode === 'inline' ? 'mining-toml' : 'mining-path'}>qfactor mine TOML 配置（模型以上方选择为准，无需写 model）</label>
              <div className="config-modes" role="group" aria-label="配置输入方式">
                <button type="button" className="text-button" aria-pressed={mode === 'inline'} onClick={() => setMode('inline')}>编辑 TOML</button>
                <button type="button" className="text-button" aria-pressed={mode === 'path'} onClick={() => setMode('path')}>本地路径</button>
              </div>
            </div>
            {mode === 'inline' ? (
              <textarea id="mining-toml" className="mono" required rows={8} spellCheck={false}
                value={toml} onChange={(event) => setToml(event.target.value)} />
            ) : (
              <input id="mining-path" className="mono" aria-label="服务端本地路径" required placeholder="./configs/mine_csi500.toml"
                value={path} onChange={(event) => setPath(event.target.value)} />
            )}
          </div>
          <ErrorText message={error} />
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button muted" onClick={onClose} disabled={busy}>取消</button>
          <button type="submit" className="button primary" disabled={busy || !model}>{busy ? '提交中…' : '提交入队'}</button>
        </footer>
      </form>
    </Dialog>
  );
}
