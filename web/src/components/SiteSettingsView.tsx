import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { AutoscalerRuntimeSettings, ServiceStatus } from '../api/types';
import { Empty, ErrorText, decimalInput, durationLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import FactorImportSettingsCard from './FactorImportSettingsCard';
import MiningSettingsCard from './MiningSettingsCard';

function bytesLabel(bytes: number | null | undefined) {
  if (bytes == null) return '—';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let value = bytes;
  let index = 0;
  while (value >= 1024 && index < units.length - 1) {
    value /= 1024;
    index += 1;
  }
  return `${value >= 100 ? value.toFixed(0) : value.toFixed(1)} ${units[index]}`;
}

function autoscalerFields(settings: AutoscalerRuntimeSettings) {
  return {
    enabled: settings.enabled,
    fallback: settings.allow_pay_as_you_go_fallback,
    maximum: String(settings.max_instances),
    minutes: String(Number((settings.idle_shutdown_secs / 60).toFixed(3))),
  };
}

function AutoscalerCard({ notify }: { notify: Notify }) {
  const [poll, setPoll] = useState(false);
  const query = useQuery(api.autoscaler, { interval: poll ? 5000 : undefined });
  const { data } = query;
  const [draft, setDraft] = useState<ReturnType<typeof autoscalerFields>>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  useEffect(() => {
    if (data) setPoll(data.configured);
  }, [data?.configured]);

  const provider = data?.provider;
  const current = data && autoscalerFields(data.settings);
  const fields = draft ?? current;
  const dirty = fields && current && (fields.enabled !== current.enabled || fields.fallback !== current.fallback
    || fields.maximum !== current.maximum || fields.minutes !== current.minutes);

  async function submit(release: boolean) {
    if (!fields) return;
    setError(undefined);
    const maxLimit = Number(fields.maximum.trim());
    const mins = Number(fields.minutes.trim());
    if (!release) {
      if (!/^\d+$/.test(fields.maximum.trim()) || !Number.isSafeInteger(maxLimit) || maxLimit < 0 || maxLimit > 16) {
        return setError('最大云算力机台数须为 0–16 之间的整数');
      }
      if (!Number.isFinite(mins) || mins < 1 || mins > 1440) {
        return setError('空闲自动释放等待须为 1–1440 分钟');
      }
    } else if (!window.confirm('将暂停自动扩缩容，等当前批次完成后释放全部托管云实例。确定继续吗？')) {
      return;
    }
    setBusy(true);
    try {
      const updated = release ? await api.releaseAllAutoscalerInstances() : await api.updateAutoscalerSettings({
        enabled: fields.enabled,
        allow_pay_as_you_go_fallback: fields.fallback,
        max_instances: maxLimit,
        idle_shutdown_secs: Math.round(mins * 60),
      });
      query.update(() => updated);
      query.retry();
      setDraft(undefined);
      notify(release ? '已暂停自动扩缩容，正在排空云实例' : '弹性云算力配置已保存');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <section className="surface settings-card">
      <div className="panel-heading">
        <h2>弹性云算力</h2>
        {provider && (
          <span className="muted">
            {provider.region_id} · {provider.instance_types.join(' / ')}
            {data.demand_cores > 0 ? ` · 当前需求 ${data.demand_cores} 核` : ''}
          </span>
        )}
      </div>
      <ErrorText message={query.error} retry={query.retry} />
      {data && !data.configured && (
        <div className="muted">未在 qsuited.toml 配置 [autoscaler.aliyun]，当前仅使用手动接入或本机算力节点</div>
      )}
      {data?.configured && fields && (
        <form className="form-stack" onSubmit={(event) => { event.preventDefault(); void submit(false); }}>
          <div className="field-grid two">
            <label className="check-label">
              <input type="checkbox" disabled={busy} checked={fields.enabled}
                onChange={e => setDraft({ ...fields, enabled: e.target.checked })} />
              启用按需自动扩缩容
            </label>
            <label className="check-label">
              <input type="checkbox" disabled={busy} checked={fields.fallback}
                onChange={e => setDraft({ ...fields, fallback: e.target.checked })} />
              抢占式缺货时允许回退按量付费
            </label>
            <label>最大云算力机台数
              <input className="mono" type="number" min={0} max={16} step={1} required disabled={busy} value={fields.maximum}
                onChange={e => setDraft({ ...fields, maximum: e.target.value })} />
            </label>
            <label>空闲自动释放等待（分钟）
              <input className="mono" type="number" min={1} max={1440} step="any" required disabled={busy} value={fields.minutes}
                onChange={e => setDraft({ ...fields, minutes: e.target.value })} />
            </label>
          </div>
          <ErrorText message={error} />
          <ErrorText message={data.last_error ?? undefined} />
          {data.last_action && <div className="muted">{data.last_action}</div>}
          <div className="settings-actions">
            {(data.instances.length > 0 || data.settings.enabled) && (
              <button type="button" className="button" disabled={busy} onClick={() => void submit(true)}>
                排空并释放全部云实例
              </button>
            )}
            <button type="button" className="button muted" disabled={busy}
              onClick={() => { setDraft(autoscalerFields(data.defaults)); setError(undefined); }}>
              填入默认值
            </button>
            <button type="submit" className="button primary" disabled={!dirty || busy}>
              {busy ? '保存中…' : '保存配置'}
            </button>
          </div>
          {data.instances.length > 0 && (
            <div className="table-scroll">
              <table className="data-table compact" aria-label="托管云实例">
                <thead><tr>
                  {['实例', '规格 / 可用区', '计费', '状态', '节点连接', '空闲计时'].map(label =>
                    <th key={label} scope="col">{label}</th>)}
                </tr></thead>
                <tbody>{data.instances.map(instance => (
                  <tr key={instance.instance_id}>
                    <td className="mono">{instance.name || instance.instance_id}
                      {instance.private_ip && <div className="muted">{instance.private_ip}</div>}
                    </td>
                    <td className="mono">{instance.instance_type} / {instance.zone_id || '—'}</td>
                    <td>{instance.billing === 'spot' ? '抢占式' : '按量付费'}</td>
                    <td>{{ booting: '启动中', running: '运行中', draining: '排空释放中' }[instance.lifecycle]}</td>
                    <td>{instance.worker_connected ? `已接入（在途 ${instance.active_batches}）` : '等待握手'}</td>
                    <td className="mono">{instance.idle_secs == null ? '—' : durationLabel(instance.idle_secs)}</td>
                  </tr>
                ))}</tbody>
              </table>
            </div>
          )}
        </form>
      )}
    </section>
  );
}

function WorkersCard({ localLimit }: { localLimit?: number }) {
  const { data, error, retry } = useQuery(api.workers, { interval: 5000 });
  return (
    <section className="surface settings-card">
      <div className="panel-heading">
        <h2>算力节点</h2>
        {!!data?.length && <span className="muted">已连接 {data.length} 台</span>}
      </div>
      <ErrorText message={error} retry={retry} />
      {data?.length === 0 && !error && (
        <Empty>{localLimit === 0
          ? '暂无远程算力节点在线（当前已禁用本机计算，任务将排队等待远程节点接入）'
          : localLimit == null ? '暂无活跃节点' : '暂无活跃节点（有计算任务时将自动按需唤醒本机节点，或等待远程节点接入）'}</Empty>
      )}
      {!!data?.length && (
        <div className="table-scroll">
          <table className="data-table compact" aria-label="算力节点">
            <thead><tr>
              <th scope="col">节点</th>
              <th scope="col">类型</th>
              <th scope="col">状态</th>
              <th scope="col">计算核数</th>
              <th scope="col" className="numeric">在途批次</th>
              <th scope="col">缓存占用</th>
            </tr></thead>
            <tbody>{data.map((node) => (
              <tr key={node.worker_id}>
                <td className="mono">
                  {node.name}
                  {node.kind === 'remote' && <div className="muted">{node.peer_addr}</div>}
                </td>
                <td>{node.kind === 'remote' ? '远程' : '本机'}</td>
                <td>{node.state === 'active' ? '运行中' : '排空中'}</td>
                <td className="mono">
                  {node.compute_threads} / {node.cpu_cores} 核
                  {node.total_memory_mb > 0 && <span className="muted"> · {Math.round(node.total_memory_mb / 1024)} GB</span>}
                </td>
                <td className="numeric mono">{node.active_batches}</td>
                <td className="mono">
                  特征 {node.field_cache_used_mb}/{node.field_cache_limit_mb} MB · 去重 {node.dedup_cache_used_mb}/{node.dedup_cache_limit_mb} MB
                  {node.kind === 'remote' && <> · CAS {(node.cas_disk_used_mb / 1024).toFixed(1)}/{(node.cas_disk_limit_mb / 1024).toFixed(0)} GB</>}
                </td>
              </tr>
            ))}</tbody>
          </table>
        </div>
      )}
    </section>
  );
}

export default function SiteSettingsView({ status, notify, refreshStatus }: {
  status?: ServiceStatus;
  notify: Notify;
  refreshStatus: () => void;
}) {
  const query = useQuery(api.siteSettings);
  const [maxConcurrent, setMaxConcurrent] = useState('');
  const [usdToCny, setUsdToCny] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  useEffect(() => {
    if (!query.data) return;
    setMaxConcurrent(String(query.data.max_concurrent_jobs));
    setUsdToCny(query.data.usd_to_cny);
  }, [query.data]);

  const dirty = Boolean(
    query.data && (
      maxConcurrent.trim() !== String(query.data.max_concurrent_jobs)
      || usdToCny.trim() !== query.data.usd_to_cny
    ),
  );

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const limit = Number(maxConcurrent.trim());
    if (!/^\d+$/.test(maxConcurrent.trim()) || !Number.isSafeInteger(limit) || limit < 0 || limit > 64) {
      return setError('本机挖掘并发上限须为 0–64 之间的整数');
    }
    if (!decimalInput(usdToCny, true)) {
      return setError('美元兑人民币汇率须为大于零的十进制数');
    }
    setBusy(true);
    try {
      const updated = await api.updateSiteSettings({
        max_concurrent_jobs: limit,
        usd_to_cny: usdToCny.trim(),
      });
      query.update(() => updated);
      refreshStatus();
      notify('全站配置已保存并实时生效');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  function fillDefaults() {
    if (!query.data) return;
    setMaxConcurrent(String(query.data.defaults.max_concurrent_jobs));
    setUsdToCny(query.data.defaults.usd_to_cny);
    setError(undefined);
  }

  const storage = status?.storage;

  return (
    <section className="view settings-layout" aria-label="全站配置">
      <ErrorText message={query.error && `全站配置 · ${query.error}`} retry={query.retry} />

      <div className="settings-grid">
        <form className="surface settings-card form-stack" onSubmit={save}>
          <div className="panel-heading">
            <h2>调度与汇率设置</h2>
            <span className="muted">保存后实时生效，无需重启服务</span>
          </div>

          <div className="field-grid two">
            <label>本机挖掘并发上限
              <input className="mono" type="number" min={0} max={64} step={1} required
                disabled={query.loading || busy} value={maxConcurrent}
                onChange={(event) => setMaxConcurrent(event.target.value)} />
              <span className="settings-hint muted">
                设为 0 时本机仅作控制面（不启动本地 Worker）；大于 0 时无远程算力机将按需拉起本机 Worker 兜底（默认 {query.data?.defaults.max_concurrent_jobs ?? '—'}）
              </span>
            </label>

            <label>美元兑人民币汇率（USD → CNY）
              <input className="mono" inputMode="decimal" required
                disabled={query.loading || busy} value={usdToCny}
                onChange={(event) => setUsdToCny(event.target.value)} />
              <span className="settings-hint muted">
                用于美元模型的单因子成本折算与排序（默认 {query.data?.defaults.usd_to_cny ?? '—'}）
              </span>
            </label>
          </div>

          <ErrorText message={error} />

          <div className="settings-actions">
            <button type="button" className="button muted" disabled={!query.data || busy} onClick={fillDefaults}>
              填入默认值
            </button>
            <button type="submit" className="button primary" disabled={!query.data || !dirty || busy}>
              {busy ? '保存中…' : '保存配置'}
            </button>
          </div>
        </form>

        <section className="surface settings-card">
          <div className="panel-heading">
            <h2>运行状态概览</h2>
            {status && <span className="mono muted">v{status.version}</span>}
          </div>
          <dl className="parser-details">
            <dt className="muted">集群并发容量</dt>
            <dd className="mono">
              {status ? `${status.running_jobs} / ${status.cluster_max_concurrent_jobs}` : '—'}
              {status && (status.online_remote_workers > 0 || status.local_max_concurrent_jobs === 0) && (
                <div className="muted">本机 {status.local_max_concurrent_jobs} · 远程节点 {status.online_remote_workers} 台</div>
              )}
            </dd>
            <dt className="muted">在线计算线程</dt>
            <dd className="mono">{status?.total_compute_threads === 0 && status.local_max_concurrent_jobs > 0
              ? '按需唤醒' : status?.total_compute_threads ?? '—'}</dd>
            <dt className="muted">服务运行时长</dt>
            <dd className="mono">{status ? durationLabel(status.uptime_secs) : '—'}</dd>
            <dt className="muted">数据目录</dt>
            <dd className="mono">{storage?.home_dir ?? '—'}</dd>
            <dt className="muted">数据库 / WAL</dt>
            <dd className="mono">
              {storage ? `${bytesLabel(storage.db_size_bytes)} / ${bytesLabel(storage.wal_size_bytes)}` : '—'}
            </dd>
            <dt className="muted">磁盘可用空间</dt>
            <dd className="mono">
              {storage?.home_free_bytes != null
                ? `${bytesLabel(storage.home_free_bytes)} (${storage.home_free_percent?.toFixed(1) ?? '—'}%)`
                : '—'}
            </dd>
          </dl>
        </section>
      </div>
      <AutoscalerCard notify={notify} />
      <WorkersCard localLimit={status?.local_max_concurrent_jobs ?? query.data?.max_concurrent_jobs} />
      <MiningSettingsCard notify={notify} />
      <FactorImportSettingsCard notify={notify} />
    </section>
  );
}
