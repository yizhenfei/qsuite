import { Fragment, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { ModelPricing, ParserConfig, PriceRates, PricingSource, SourceInput } from '../api/types';
import ModelEditorModal from './ModelEditorModal';
import {
  Dialog, Empty, ErrorText, dateLabel, describeRule, durationLabel, errorMessage,
  money, rateFields, tierLabel, timeZoneLabel, useQuery,
} from './ui';
import type { Notify } from './ui';

const dailyInterval = 24 * 60 * 60;
const rateKeys = Object.keys(rateFields) as (keyof PriceRates)[];

function sourceInput(source: PricingSource): SourceInput {
  return {
    name: source.name,
    url: source.url,
    auto_sync_enabled: source.auto_sync_enabled,
    sync_interval_secs: source.sync_interval_secs,
  };
}

function ParserForm({ initial, notify }: { initial: ParserConfig | null; notify: Notify }) {
  const [endpoint, setEndpoint] = useState(initial?.endpoint ?? '');
  const [model, setModel] = useState(initial?.model ?? '');
  const [key, setKey] = useState('');
  const [masked, setMasked] = useState(initial?.api_key ?? '');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const apiKey = key.trim() ? key : masked;
    if (!apiKey) return setError('请输入 API Key');
    setBusy(true);
    try {
      const updated = await api.saveParser({ endpoint: endpoint.trim(), model: model.trim(), api_key: apiKey });
      setEndpoint(updated.endpoint);
      setModel(updated.model);
      setMasked(updated.api_key);
      setKey('');
      notify('已保存解析用 LLM 配置');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="parser-form" onSubmit={save}>
      <div className="panel-heading">
        <h2>全局解析用 LLM</h2>
        <button type="submit" className="text-button blue" disabled={busy}>{busy ? '保存中…' : '保存'}</button>
      </div>
      <input type="url" className="mono" aria-label="Endpoint" placeholder="Endpoint" required
        value={endpoint} onChange={(event) => setEndpoint(event.target.value)} disabled={busy} />
      <div className="field-grid two">
        <input className="mono" aria-label="Model" placeholder="Model" required value={model}
          onChange={(event) => setModel(event.target.value)} disabled={busy} />
        <input className="mono" type="password" autoComplete="new-password" aria-label="API Key" placeholder={masked || 'API Key'}
          required={!masked} value={key} onChange={(event) => setKey(event.target.value)} disabled={busy} />
      </div>
      <ErrorText message={error} />
    </form>
  );
}

function ParserCard({ notify }: { notify: Notify }) {
  const config = useQuery(api.parser);
  return (
    <section className="surface parser-card" aria-label="全局解析用 LLM">
      {config.data !== undefined ? <ParserForm initial={config.data} notify={notify} /> : (
        <>
          <div className="panel-heading"><h2>全局解析用 LLM</h2></div>
          <ErrorText message={config.error} retry={config.retry} />
          {config.loading && <Empty>正在加载解析配置…</Empty>}
        </>
      )}
    </section>
  );
}

function SourceEditor({ initial, onClose, onSaved }: {
  initial?: PricingSource;
  onClose: () => void;
  onSaved: (source: PricingSource) => void;
}) {
  const [input, setInput] = useState<SourceInput>(() => initial ? sourceInput(initial) : {
    name: '', url: '', auto_sync_enabled: false, sync_interval_secs: dailyInterval,
  });
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const body: SourceInput = {
      name: input.name.trim(),
      url: input.url.trim(),
      auto_sync_enabled: input.auto_sync_enabled,
      sync_interval_secs: input.sync_interval_secs,
    };
    if (!body.name || !body.url) return setError('请输入抓取源名称和网页 URL');
    setBusy(true);
    try {
      onSaved(initial ? await api.updateSource(initial.id, body) : await api.createSource(body));
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title={initial ? '编辑抓取源' : '添加抓取源'} onClose={onClose} busy={busy}>
      <form className="dialog-form" onSubmit={save}>
        <div className="dialog-body form-stack">
          <label>名称<input required value={input.name} onChange={(event) => setInput({ ...input, name: event.target.value })} /></label>
          <label>网页 URL<input className="mono" type="url" required value={input.url} onChange={(event) => setInput({ ...input, url: event.target.value })} /></label>
          <label className="check-label">
            <input type="checkbox" checked={input.auto_sync_enabled} onChange={(event) => setInput({ ...input, auto_sync_enabled: event.target.checked })} />
            <span className="mono">{durationLabel(input.sync_interval_secs)}</span> 自动检查
          </label>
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

type DeleteTarget = { kind: 'source'; item: PricingSource } | { kind: 'model'; item: ModelPricing };

function DeleteDialog({ target, onClose, onDeleted }: { target: DeleteTarget; onClose: () => void; onDeleted: () => void }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const isSource = target.kind === 'source';
  const label = isSource ? '抓取源' : '模型报价';
  const name = isSource ? target.item.name : target.item.model;

  async function remove() {
    setBusy(true);
    setError(undefined);
    try {
      if (target.kind === 'source') await api.deleteSource(target.item.id);
      else await api.deleteModel(target.item.model);
      onDeleted();
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title={`删除${label}`} onClose={onClose} busy={busy}>
      <div className="dialog-body form-stack">
        <p>确认删除{label} <span className="mono">{name}</span>？</p>
        <ErrorText message={error} />
      </div>
      <footer className="dialog-footer">
        <button type="button" className="button muted" onClick={onClose} disabled={busy}>取消</button>
        <button type="button" className="button danger" onClick={() => void remove()} disabled={busy}>{busy ? '删除中…' : '确认删除'}</button>
      </footer>
    </Dialog>
  );
}

function ScheduleRows({ schedule, separateZones, onEdit, onDelete }: {
  schedule: ModelPricing;
  separateZones: boolean;
  onEdit: () => void;
  onDelete: () => void;
}) {
  const tiers = [
    ...schedule.override_rules.map((rule) => ({ name: rule.name, window: describeRule(rule), rates: rule.rates })),
    { name: schedule.default_tier_name, window: schedule.override_rules.length ? '其余时间' : '全天', rates: schedule.default_tier },
  ];
  return (
    <Fragment>
      {tiers.map(({ name, window, rates }, index) => (
        <tr key={index}>
          <td className="strong">
            {index === 0 && <>{schedule.model}{separateZones && <div className="muted">{timeZoneLabel(schedule.timezone_offset_minutes)}</div>}</>}
          </td>
          <td className={name === 'off_peak' ? 'green' : 'muted'}>{tierLabel(name)}</td>
          <td className="muted">{window}</td>
          {rateKeys.map((key) => (
            <td key={key} className={`numeric ${key === 'output_per_1m' ? 'strong' : ''}`}
              title={schedule.currency}>{money(rates[key], schedule.currency)}</td>
          ))}
          <td className="numeric">
            {index === 0 && <div className="row-buttons justify-end">
              <button type="button" className="text-button muted" aria-label={`编辑模型 ${schedule.model}`} onClick={onEdit}>编辑</button>
              <button type="button" className="text-button red" aria-label={`删除模型 ${schedule.model}`} onClick={onDelete}>删除</button>
            </div>}
          </td>
        </tr>
      ))}
    </Fragment>
  );
}

export default function PricingView({ notify, refreshStatus }: { notify: Notify; refreshStatus: () => void }) {
  const [sourceRevision, setSourceRevision] = useState(0);
  const [modelRevision, setModelRevision] = useState(0);
  const [sourceEditor, setSourceEditor] = useState<PricingSource | 'new'>();
  const [modelEditor, setModelEditor] = useState<ModelPricing | 'new'>();
  const [deleteTarget, setDeleteTarget] = useState<DeleteTarget>();
  const [busySources, setBusySources] = useState<Record<number, 'toggle' | 'sync' | undefined>>({});
  const [sourceError, setSourceError] = useState<string>();
  const sources = useQuery(api.sources, { refresh: sourceRevision });
  const models = useQuery(api.models, { refresh: modelRevision });
  const zones = new Set(models.data?.map((schedule) => schedule.timezone_offset_minutes));
  const currencies = new Set(models.data?.map((schedule) => schedule.currency));
  const priceUnit = models.data?.length ? [
    currencies.size === 1 ? `${models.data[0].currency} / 1M Tokens` : '每百万 Tokens',
    zones.size === 1 ? timeZoneLabel(models.data[0].timezone_offset_minutes) : undefined,
  ].filter(Boolean).join(' · ') : '每百万 Tokens';

  function changeSource(updated: PricingSource) {
    sources.update((current) => current.some((item) => item.id === updated.id)
      ? current.map((item) => item.id === updated.id ? updated : item)
      : [...current, updated]);
  }

  async function sourceAction(source: PricingSource, action: 'toggle' | 'sync', checked?: boolean) {
    const id = source.id;
    setBusySources((current) => ({ ...current, [id]: action }));
    setSourceError(undefined);
    try {
      if (action === 'toggle') {
        changeSource(await api.updateSource(id, { ...sourceInput(source), auto_sync_enabled: checked === true }));
      } else {
        const event = await api.syncSource(id);
        const message = event.status === 'pending' ? '报价变动待确认' : event.status === 'verified' ? '报价已自动核验' : event.status;
        notify(`${message} · 事件 #${event.id}`, event.status === 'pending' ? 'amber' : 'green');
      }
    } catch (cause) {
      const message = `${source.name} · ${errorMessage(cause)}`;
      setSourceError(message);
      if (action === 'sync') notify(message, 'red');
    } finally {
      setBusySources((current) => ({ ...current, [id]: undefined }));
      setSourceRevision((value) => value + 1);
      refreshStatus();
    }
  }

  return (
    <section className="view" aria-label="模型报价">
      <div className="pricing-cards">
        <ParserCard notify={notify} />
        <section className="surface sources-card" aria-label="报价网页抓取源">
          <div className="panel-heading bordered">
            <h2>报价网页抓取源</h2>
            <button type="button" className="text-button muted" onClick={() => setSourceEditor('new')}>+ 添加源</button>
          </div>
          <ErrorText message={sources.error} retry={sources.retry} />
          <ErrorText message={sourceError} />
          {!sources.data?.length && <Empty>
            {sources.loading ? '正在加载抓取源…' : sources.error ? '抓取源暂不可用' : '暂无抓取源'}
          </Empty>}
          <ul className="sources-list">
            {sources.data?.map((source) => {
              const busy = busySources[source.id];
              return (
                <li className="source-row" key={source.id}>
                  <div className="source-info">
                    <div className="source-name">
                      <h3>{source.name}</h3>
                      <label className={`check-label ${source.auto_sync_enabled ? 'green' : 'muted'}`}>
                        <input type="checkbox" role="switch" checked={source.auto_sync_enabled} disabled={!!busy}
                          onChange={(event) => void sourceAction(source, 'toggle', event.target.checked)} />
                        <span><span className="mono">{durationLabel(source.sync_interval_secs)}</span> 自动检查</span>
                      </label>
                    </div>
                    <div className="source-meta mono muted">
                      <span className="truncate" title={source.url}>{source.url}</span>
                      <span>· 上次核验 <time dateTime={source.last_verified_at ?? undefined}
                        title={source.last_verified_at ?? undefined}>{dateLabel(source.last_verified_at)}</time></span>
                    </div>
                    {source.last_error && <p className="source-error red">{source.last_error}</p>}
                  </div>
                  <div className="row-buttons">
                    <button type="button" className="button primary" disabled={!!busy}
                      onClick={() => void sourceAction(source, 'sync')}>{busy === 'sync' ? '同步中…' : '同步报价'}</button>
                    <button type="button" className="text-button muted" disabled={!!busy}
                      aria-label={`编辑抓取源 ${source.name}`} onClick={() => setSourceEditor(source)}>编辑</button>
                    <button type="button" className="text-button red" disabled={!!busy}
                      aria-label={`删除抓取源 ${source.name}`} onClick={() => setDeleteTarget({ kind: 'source', item: source })}>删除</button>
                  </div>
                </li>
              );
            })}
          </ul>
        </section>
      </div>
      <section className="surface pricing-table-card" aria-label="生效分时段价目表">
        <div className="panel-heading bordered">
          <div className="pricing-heading"><h2>生效分时段价目表</h2><span className="mono muted">{priceUnit}</span></div>
          <button type="button" className="text-button muted" onClick={() => setModelEditor('new')}>+ 手动新增模型</button>
        </div>
        <ErrorText message={models.error} retry={models.retry} />
        <div className="table-scroll">
          <table className="data-table pricing-table mono">
            <thead><tr>
              <th scope="col">模型</th><th scope="col">时段</th><th scope="col">时间区间</th>
              {rateKeys.map((key) => <th key={key} scope="col" className="numeric">{rateFields[key]}</th>)}
              <th scope="col" className="numeric">操作</th>
            </tr></thead>
            <tbody>
              {!models.data?.length && <tr><td colSpan={7}><Empty>
                {models.loading ? '正在加载报价…' : models.error ? '价目表暂不可用' : '暂无模型报价'}
              </Empty></td></tr>}
              {models.data?.map((schedule) => (
                <ScheduleRows key={schedule.model} schedule={schedule} separateZones={zones.size > 1}
                  onEdit={() => setModelEditor(schedule)} onDelete={() => setDeleteTarget({ kind: 'model', item: schedule })} />
              ))}
            </tbody>
          </table>
        </div>
      </section>
      {sourceEditor && <SourceEditor initial={sourceEditor === 'new' ? undefined : sourceEditor}
        onClose={() => setSourceEditor(undefined)} onSaved={(source) => {
          changeSource(source);
          setSourceEditor(undefined);
          setSourceRevision((value) => value + 1);
          refreshStatus();
          notify('已保存抓取源');
        }} />}
      {modelEditor && <ModelEditorModal initial={modelEditor === 'new' ? undefined : modelEditor}
        onClose={() => setModelEditor(undefined)} onSaved={() => {
          setModelEditor(undefined);
          setModelRevision((value) => value + 1);
          notify('已保存模型报价');
        }} />}
      {deleteTarget && <DeleteDialog target={deleteTarget} onClose={() => setDeleteTarget(undefined)} onDeleted={() => {
        if (deleteTarget.kind === 'source') {
          const id = deleteTarget.item.id;
          sources.update((current) => current.filter((source) => source.id !== id));
          setSourceRevision((value) => value + 1);
          refreshStatus();
          notify('已删除抓取源', 'muted');
        } else {
          const model = deleteTarget.item.model;
          models.update((current) => current.filter((item) => item.model !== model));
          setModelRevision((value) => value + 1);
          notify('已删除模型报价', 'muted');
        }
        setDeleteTarget(undefined);
      }} />}
    </section>
  );
}
