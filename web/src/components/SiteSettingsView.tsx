import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { ServiceStatus } from '../api/types';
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
      <WorkersCard localLimit={status?.local_max_concurrent_jobs ?? query.data?.max_concurrent_jobs} />
      <MiningSettingsCard notify={notify} />
      <FactorImportSettingsCard notify={notify} />
    </section>
  );
}
