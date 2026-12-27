import { Fragment, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import { ModelOptions, ProviderOptions, SortOrderInput, validSortOrder } from './LlmOptions';
import type { LlmProvider, LlmProviderInput, LlmModel, PriceRates, PricingSource, SourceInput } from '../api/types';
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
    provider_id: source.provider_id,
    name: source.name,
    url: source.url,
    auto_sync_enabled: source.auto_sync_enabled,
    sync_interval_secs: source.sync_interval_secs,
  };
}

function ProviderEditor({ initial, onClose, onSaved }: {
  initial?: LlmProvider;
  onClose: () => void;
  onSaved: () => void;
}) {
  const [id, setId] = useState(initial?.id ?? '');
  const [name, setName] = useState(initial?.name ?? '');
  const [sortOrder, setSortOrder] = useState(String(initial?.sort_order ?? 0));
  const [protocol, setProtocol] = useState(initial?.protocol ?? 'openai_compat');
  const [endpoint, setEndpoint] = useState(initial?.endpoint ?? '');
  const [requiresApproval, setRequiresApproval] = useState(initial?.requires_approval ?? true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const isCodexCli = protocol === 'codex_cli';

  function handleProtocolChange(next: string) {
    setProtocol(next);
    if (next === 'codex_cli' && !endpoint.trim()) {
      setEndpoint('codex');
    } else if (next !== 'codex_cli' && endpoint.trim() === 'codex') {
      setEndpoint('');
    }
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const trimmedEndpoint = endpoint.trim() || (isCodexCli ? 'codex' : '');
    if (!validSortOrder(sortOrder)) return setError('排序值须为 32 位有符号整数');
    const input: LlmProviderInput = {
      max_concurrent_requests: Number(new FormData(event.currentTarget).get('concurrency')),
      requires_approval: requiresApproval,
      sort_order: Number(sortOrder), id: id.trim(), name: name.trim(), endpoint: trimmedEndpoint, protocol,
    };
    if (!input.id || !input.name) return setError('请填写供应商 ID 和名称');
    setBusy(true);
    setError(undefined);
    try {
      if (initial) await api.updateProvider(initial.id, input);
      else await api.createProvider(input);
      onSaved();
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title={initial ? '编辑供应商' : '添加供应商'} onClose={onClose} busy={busy}>
      <form className="dialog-form" onSubmit={save}>
        <div className="dialog-body form-stack">
          <label>供应商 ID<input className="mono" required readOnly={!!initial} value={id} onChange={(event) => setId(event.target.value)} /></label>
          <label>名称<input required value={name} onChange={(event) => setName(event.target.value)} /></label>
          <label>最大并发请求数<input type="number" name="concurrency" required min={1} max={4294967295}
            key={protocol} defaultValue={initial?.max_concurrent_requests ?? (isCodexCli ? 1 : 4)} /></label>
          <SortOrderInput value={sortOrder} onChange={setSortOrder} />
          <label>协议
            <select className="mono" value={protocol} onChange={(event) => handleProtocolChange(event.target.value)}>
              <option value="openai_compat">openai_compat（HTTP API）</option>
              <option value="codex_cli">codex_cli（本机 Codex CLI）</option>
            </select>
          </label>
          {isCodexCli ? (
            <label>CLI 命令或路径
              <input className="mono" type="text" required placeholder="codex 或 /data/app/bin/codex" value={endpoint} onChange={(event) => setEndpoint(event.target.value)} />
            </label>
          ) : (
            <label>Endpoint
              <input className="mono" type="url" required placeholder="https://api.example.com/v1" value={endpoint} onChange={(event) => setEndpoint(event.target.value)} />
            </label>
          )}
          <label className="check-label">
            <input type="checkbox" checked={requiresApproval} onChange={(event) => setRequiresApproval(event.target.checked)} />
            定向挖掘需要管理员审批
          </label>
          <p className="muted">关闭后，研究角色提交该供应商模型的定向挖掘提案将自动启动，并可直接查看和取消对应任务。</p>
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

function ParserCard({ providers, models, notify, refresh }: {
  providers?: LlmProvider[];
  models?: LlmModel[];
  notify: Notify;
  refresh: number;
}) {
  const parser = useQuery(api.parser, { refresh });
  const [busy, setBusy] = useState(false);

  async function change(value: string) {
    setBusy(true);
    try {
      const setting = await api.updateParser({ model_id: value ? Number(value) : null });
      parser.update(() => setting);
      notify(setting.model_id === null ? '已清除解析模型' : '已保存解析模型');
    } catch (cause) {
      notify(errorMessage(cause), 'red');
    } finally {
      setBusy(false);
    }
  }

  return (
    <section className="surface parser-card" aria-label="全局解析用 LLM">
      <div className="panel-heading">
        <h2>全局解析用 LLM</h2>
        {busy && <span className="muted">保存中…</span>}
      </div>
      <ErrorText message={parser.error} retry={parser.retry} />
      <select aria-label="解析模型" disabled={busy || !parser.data || !models}
        value={parser.data?.model_id ?? ''} onChange={(event) => void change(event.target.value)}>
        <option value="">{parser.loading || !models ? '正在加载…' : '未配置'}</option>
        <ModelOptions models={models} providers={providers} />
      </select>
      <p className="muted">用于解析各供应商的报价网页，选择后自动保存。</p>
    </section>
  );
}

function SourceEditor({ providers, initial, onClose, onSaved }: {
  providers: LlmProvider[];
  initial?: PricingSource;
  onClose: () => void;
  onSaved: (source: PricingSource) => void;
}) {
  const [input, setInput] = useState<SourceInput>(() => initial ? sourceInput(initial) : {
    provider_id: '', name: '', url: '', auto_sync_enabled: false, sync_interval_secs: dailyInterval,
  });
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const body: SourceInput = {
      provider_id: input.provider_id,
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
          <label>供应商
            <select required value={input.provider_id} onChange={(event) => setInput({ ...input, provider_id: event.target.value })}>
              <ProviderOptions providers={providers} />
            </select>
          </label>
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

type DeleteTarget = { kind: 'provider'; item: LlmProvider } | { kind: 'source'; item: PricingSource } | { kind: 'model'; item: LlmModel };

function DeleteDialog({ providerName, target, onClose, onDeleted }: { providerName?: string; target: DeleteTarget; onClose: () => void; onDeleted: () => void }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const label = target.kind === 'source' ? '抓取源' : target.kind === 'provider' ? '供应商' : '模型';
  const name = target.kind === 'model'
    ? `${providerName ?? target.item.provider_id} · ${target.item.display_name} (#${target.item.id})`
    : target.item.name;

  async function remove() {
    setBusy(true);
    setError(undefined);
    try {
      if (target.kind === 'source') await api.deleteSource(target.item.id);
      else if (target.kind === 'provider') await api.deleteProvider(target.item.id);
      else await api.deleteModel(target.item.id);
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

function ScheduleRows({ model, providerName, separateZones, onEdit, onDelete }: {
  model: LlmModel;
  providerName: string;
  separateZones: boolean;
  onEdit: () => void;
  onDelete: () => void;
}) {
  const { schedule } = model;
  const tiers = [
    ...schedule.override_rules.map((rule) => ({ name: rule.name, window: describeRule(rule), rates: rule.rates })),
    { name: schedule.default_tier_name, window: schedule.override_rules.length ? '其余时间' : '全天', rates: schedule.default_tier },
  ];
  return (
    <Fragment>
      {tiers.map(({ name, window, rates }, index) => (
        <tr key={index}>
          <td className="strong">
            {index === 0 && <>
              <div>{providerName} · {model.display_name}</div>
              <div className="muted">排序 {model.sort_order}</div>
              {model.display_name !== model.api_model && <div className="muted">{model.api_model}</div>}
              <div className="model-capabilities">
                {model.supports_temperature && <span className="llm-badge">temp</span>}
                {model.supports_json_object && <span className="llm-badge">json_object</span>}
                {model.reasoning_efforts.map((effort) => <span key={effort} className="llm-badge blue" title="Reasoning Effort">{effort}</span>)}
              </div>
              <div className="muted">{schedule.currency}{separateZones && ` · ${timeZoneLabel(schedule.timezone_offset_minutes)}`}</div>
            </>}
          </td>
          <td className={name === 'off_peak' ? 'green' : 'muted'}>{tierLabel(name)}</td>
          <td className="muted">{window}</td>
          {rateKeys.map((key) => (
            <td key={key} className={`numeric ${key === 'output_per_1m' ? 'strong' : ''}`}
              title={schedule.currency}>{money(rates[key], schedule.currency)}</td>
          ))}
          <td className="numeric">
            {index === 0 && <div className="row-buttons justify-end">
              <button type="button" className="text-button muted" aria-label={`编辑模型 ${providerName} · ${model.display_name}`} onClick={onEdit}>编辑</button>
              <button type="button" className="text-button red" aria-label={`删除模型 ${providerName} · ${model.display_name}`} onClick={onDelete}>删除</button>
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
  const providers = useQuery(api.providers);
  const providerNames = new Map(providers.data?.map(({ id, name }) => [id, name]));
  const [providerEditor, setProviderEditor] = useState<LlmProvider | 'new'>();
  const [sourceEditor, setSourceEditor] = useState<PricingSource | 'new'>();
  const [modelEditor, setModelEditor] = useState<LlmModel | 'new'>();
  const [deleteTarget, setDeleteTarget] = useState<DeleteTarget>();
  const [busySources, setBusySources] = useState<Record<number, 'toggle' | 'sync' | undefined>>({});
  const [sourceError, setSourceError] = useState<string>();
  const sources = useQuery(api.sources, { refresh: sourceRevision });
  const models = useQuery(api.models, { refresh: modelRevision });
  const zones = new Set(models.data?.map(({ schedule }) => schedule.timezone_offset_minutes));
  const currencies = new Set(models.data?.map(({ schedule }) => schedule.currency));
  const priceUnit = models.data?.length ? [
    currencies.size === 1 ? `${models.data[0].schedule.currency} / 1M Tokens` : '每百万 Tokens',
    zones.size === 1 ? timeZoneLabel(models.data[0].schedule.timezone_offset_minutes) : undefined,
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
      <section className="surface pricing-table-card" aria-label="供应商">
        <div className="panel-heading bordered">
          <div className="pricing-heading">
            <h2>供应商 (Providers)</h2>
            <span className="muted">API 供应商在 <code>qsuited.toml</code> 的 <code>[llm.api_keys]</code> 中配置密钥；<code>codex_cli</code> 复用服务器本机 <code>codex</code> 登录态。</span>
          </div>
          <button type="button" className="text-button muted" onClick={() => setProviderEditor('new')}>+ 添加供应商</button>
        </div>
        <ErrorText message={providers.error} retry={providers.retry} />
        <div className="table-scroll">
          <table className="data-table">
            <thead><tr>
              <th>名称</th><th>ID</th><th>协议</th><th>Endpoint / CLI</th><th>审批策略</th><th>凭据状态</th><th className="numeric">操作</th>
            </tr></thead>
            <tbody>
              {!providers.data?.length && <tr><td colSpan={7}><Empty>
                {providers.loading ? '正在加载供应商…' : providers.error ? '供应商暂不可用' : '请先添加供应商，再配置模型和抓取源'}
              </Empty></td></tr>}
              {providers.data?.map((provider) => {
                const isCodex = provider.protocol === 'codex_cli';
                const requiresApprovalPolicy = provider.requires_approval ?? true;
                const statusLabel = isCodex
                  ? (provider.api_key_configured
                    ? `CLI 已登录${provider.api_key_masked ? ` · ${provider.api_key_masked}` : ''}`
                    : `CLI 未就绪${provider.api_key_masked ? ` · ${provider.api_key_masked}` : ''}`)
                  : (provider.api_key_configured ? `已配置 ${provider.api_key_masked ?? ''}` : '未配置');
                return (
                <tr key={provider.id}>
                  <td className="strong">{provider.name}<div className="muted">排序 {provider.sort_order}</div></td>
                  <td className="mono">{provider.id}</td>
                  <td className="mono muted">{provider.protocol}</td>
                  <td className="mono">{provider.endpoint}</td>
                  <td><span className={`llm-badge ${requiresApprovalPolicy ? '' : 'green'}`}>
                    {requiresApprovalPolicy ? '需审批' : '免审批'}
                  </span></td>
                  <td><span className={`llm-badge ${provider.api_key_configured ? 'green' : 'amber'}`}>
                    {statusLabel}
                  </span></td>
                  <td className="numeric">
                    <div className="row-buttons justify-end">
                      <button type="button" className="text-button muted" aria-label={`编辑供应商 ${provider.name}`}
                        onClick={() => setProviderEditor(provider)}>编辑</button>
                      <button type="button" className="text-button red" aria-label={`删除供应商 ${provider.name}`}
                        onClick={() => setDeleteTarget({ kind: 'provider', item: provider })}>删除</button>
                    </div>
                  </td>
                </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>
      <div className="pricing-cards">
        <ParserCard providers={providers.data} models={models.data} notify={notify} refresh={modelRevision} />
        <section className="surface sources-card" aria-label="定价抓取源">
          <div className="panel-heading bordered">
            <h2>定价抓取源</h2>
            <button type="button" className="text-button muted" disabled={!providers.data?.length} onClick={() => setSourceEditor('new')}>+ 添加源</button>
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
                      <span className="llm-badge">{providerNames.get(source.provider_id) ?? source.provider_id}</span>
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
      <section className="surface pricing-table-card" aria-label="模型列表与分时定价">
        <div className="panel-heading bordered">
          <div className="pricing-heading"><h2>模型列表与分时定价</h2><span className="mono muted">{priceUnit}</span></div>
          <button type="button" className="text-button muted" disabled={!providers.data?.length} onClick={() => setModelEditor('new')}>+ 手动新增模型</button>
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
              {models.data?.map((model) => (
                <ScheduleRows key={model.id} model={model} providerName={providerNames.get(model.provider_id) ?? model.provider_id} separateZones={zones.size > 1}
                  onEdit={() => setModelEditor(model)} onDelete={() => setDeleteTarget({ kind: 'model', item: model })} />
              ))}
            </tbody>
          </table>
        </div>
      </section>
      {providerEditor && <ProviderEditor initial={providerEditor === 'new' ? undefined : providerEditor}
        onClose={() => setProviderEditor(undefined)} onSaved={() => {
          setProviderEditor(undefined);
          providers.retry();
          setModelRevision((value) => value + 1);
          notify('已保存供应商');
        }} />}
      {sourceEditor && <SourceEditor providers={providers.data ?? []} initial={sourceEditor === 'new' ? undefined : sourceEditor}
        onClose={() => setSourceEditor(undefined)} onSaved={(source) => {
          changeSource(source);
          setSourceEditor(undefined);
          setSourceRevision((value) => value + 1);
          refreshStatus();
          notify('已保存抓取源');
        }} />}
      {modelEditor && <ModelEditorModal providers={providers.data ?? []} sources={sources.data ?? []}
        initial={modelEditor === 'new' ? undefined : modelEditor}
        onClose={() => setModelEditor(undefined)} onSaved={() => {
          setModelEditor(undefined);
          setModelRevision((value) => value + 1);
          notify('已保存模型报价');
        }} />}
      {deleteTarget && <DeleteDialog target={deleteTarget}
        providerName={deleteTarget.kind === 'model' ? providerNames.get(deleteTarget.item.provider_id) : undefined}
        onClose={() => setDeleteTarget(undefined)} onDeleted={() => {
          if (deleteTarget.kind === 'source') {
            const id = deleteTarget.item.id;
            sources.update((current) => current.filter((source) => source.id !== id));
            setSourceRevision((value) => value + 1);
            refreshStatus();
            notify('已删除抓取源', 'muted');
          } else if (deleteTarget.kind === 'provider') {
            providers.retry();
            notify('已删除供应商', 'muted');
          } else {
            models.update((current) => current.filter((item) => item.id !== deleteTarget.item.id));
            setModelRevision((value) => value + 1);
            notify('已删除模型报价', 'muted');
          }
          setDeleteTarget(undefined);
        }} />}
    </section>
  );
}
