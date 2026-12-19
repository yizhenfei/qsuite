import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api, ApiRequestError } from '../api/client';
import type { SiteResources, ServiceStatus } from '../api/types';
import { ErrorText, decimalInput, durationLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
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

const resources = [
  ['max_active_tasks','全局活跃任务上限'],
  ['compute_threads','本机计算线程数'],
  ['memory_limit_mb','内存上限（MB）'],
  ['field_cache_mb','字段缓存（MB）'],
  ['dedup_panel_cache_mb','去重面板缓存（MB）'],
  ['idle_timeout_secs','空闲超时（秒）'],
] as const;

export default function SiteSettingsView({ status, notify, refreshStatus }: {
  status?: ServiceStatus;
  notify: Notify;
  refreshStatus: () => void;
}) {
  const query = useQuery(api.siteSettings);
  const [local, setLocal] = useState(false);
  const [values, setValues] = useState<Record<string,string>>({});
  function fill(data: SiteResources) {
    setLocal(data.local_enabled);
    setValues(Object.fromEntries(resources.map(([key]) => [key, String(data[key] ?? '')])));
  }
  const [maxConcurrent, setMaxConcurrent] = useState('');
  const [lastPositiveLimit, setLastPositiveLimit] = useState('1');
  const [usdToCny, setUsdToCny] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  useEffect(() => {
    if (!query.data) return;
    fill(query.data);
    setMaxConcurrent(String(query.data.max_concurrent_jobs));
    setLastPositiveLimit(String(query.data.configured_max_concurrent_jobs || 1));
    setUsdToCny(query.data.usd_to_cny);
  }, [query.data]);

  const dirty = Boolean(
    query.data && (
      local !== query.data.local_enabled
      || resources.some(([key]) => values[key] !== String(query.data?.[key] ?? ''))
      || maxConcurrent.trim() !== String(query.data.max_concurrent_jobs)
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
    if (local && limit === 0) {
      return setError('启用本机计算时，挖掘并发上限须为 1–64 之间的整数');
    }
    if (values.memory_limit_mb && Number(values.field_cache_mb) + Number(values.dedup_panel_cache_mb) > Number(values.memory_limit_mb)) {
      return setError('字段缓存和去重面板缓存之和不能超过内存上限');
    }
    if (!decimalInput(usdToCny, true)) {
      return setError('美元兑人民币汇率须为大于零的十进制数');
    }
    setBusy(true);
    try {
      const optionalNum = (k: 'compute_threads' | 'memory_limit_mb' | 'field_cache_mb' | 'dedup_panel_cache_mb') =>
        values[k]?.trim() ? Number(values[k]) : null;
      const updated = await api.updateSiteSettings({
        max_active_tasks: Number(values.max_active_tasks),
        idle_timeout_secs: Number(values.idle_timeout_secs),
        compute_threads: optionalNum('compute_threads'),
        memory_limit_mb: optionalNum('memory_limit_mb'),
        field_cache_mb: optionalNum('field_cache_mb'),
        dedup_panel_cache_mb: optionalNum('dedup_panel_cache_mb'),
        state_version: query.data?.state_version,
        local_enabled: local,
        max_concurrent_jobs: limit,
        usd_to_cny: usdToCny.trim(),
      });
      query.update(() => updated);
      refreshStatus();
      notify('全站配置已保存并实时生效');
    } catch (cause) {
      if (cause instanceof ApiRequestError && cause.status === 409) {
        query.retry();
        setError('配置已更改，正在刷新，请核对后重新编辑。');
      } else setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  function fillDefaults() {
    if (!query.data) return;
    fill(query.data.defaults);
    setMaxConcurrent(String(query.data.defaults.max_concurrent_jobs));
    setLastPositiveLimit(String(query.data.defaults.configured_max_concurrent_jobs || 1));
    setUsdToCny(query.data.defaults.usd_to_cny);
    setError(undefined);
  }

  function handleLocalToggle(checked: boolean) {
    setLocal(checked);
    const trimmed = maxConcurrent.trim();
    const parsed = /^\d+$/.test(trimmed) ? Number(trimmed) : NaN;
    if (!checked) {
      if (Number.isSafeInteger(parsed) && parsed > 0 && parsed <= 64) {
        setLastPositiveLimit(String(parsed));
      }
      setMaxConcurrent('0');
    } else if (!Number.isSafeInteger(parsed) || parsed <= 0) {
      setMaxConcurrent(lastPositiveLimit || String(query.data?.configured_max_concurrent_jobs || 1));
    }
  }

  function handleMaxConcurrentChange(raw: string) {
    setMaxConcurrent(raw);
    const trimmed = raw.trim();
    if (!/^\d+$/.test(trimmed)) return;
    const parsed = Number(trimmed);
    if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > 64) return;
    if (parsed === 0) {
      setLocal(false);
    } else {
      setLastPositiveLimit(String(parsed));
      setLocal(true);
    }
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

          <label><input type="checkbox" checked={local} disabled={busy} onChange={e => handleLocalToggle(e.target.checked)} /> 启用本机计算</label>
          <div className="field-grid two">
            {resources.map(([key,title]) => <label key={key}>{title}
              <input type="number" min={key === 'memory_limit_mb' ? 512 : ['compute_threads','max_active_tasks'].includes(key) ? 1 : 0} max={key === 'max_active_tasks' ? 4294967295 : Number.MAX_SAFE_INTEGER}
                required={query.data?.defaults[key] != null} disabled={busy} placeholder="自动" value={values[key] ?? ''}
                onChange={e => setValues({...values, [key]: e.target.value})} />
            </label>)}
            <label>本机挖掘并发上限
              <input className="mono" type="number" min={0} max={64} step={1} required
                disabled={query.loading || busy} value={maxConcurrent}
                onChange={(event) => handleMaxConcurrentChange(event.target.value)} />
              <span className="settings-hint muted">
                默认 {query.data?.defaults.max_concurrent_jobs ?? '—'}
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
      <MiningSettingsCard notify={notify} />
    </section>
  );
}
