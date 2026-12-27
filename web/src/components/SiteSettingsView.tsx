import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api, ApiRequestError } from '../api/client';
import type { SiteResources, ServiceStatus } from '../api/types';
import { ErrorText, dateLabel, decimalInput, durationLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import MiningSettingsCard from './MiningSettingsCard';
import { formatUtcMs } from './crypto';
import {
  formatActiveReleaseText,
  formatReleaseFlags,
  isActiveFreshRelease,
  RELEASE_ERROR_RETRY_MS,
  releaseActionLabels,
  releaseFallbackState,
  releasePollIntervalMs,
  releaseResultLabel,
  shortBuildLabel,
} from './releaseInfo';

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
  ['max_active_tasks', '全局活跃任务上限'],
  ['compute_threads', '本机计算线程数'],
  ['memory_limit_mb', '内存上限（MB）'],
  ['field_cache_mb', '字段缓存（MB）'],
  ['dedup_panel_cache_mb', '去重面板缓存（MB）'],
  ['idle_timeout_secs', '空闲超时（秒）'],
] as const;

export default function SiteSettingsView({ status, notify, refreshStatus }: {
  status?: ServiceStatus;
  notify: Notify;
  refreshStatus: () => void;
}) {
  const query = useQuery(api.siteSettings);
  const readReleases = useCallback((signal: AbortSignal) => api.releases(10, signal), []);
  const releases = useQuery(readReleases, {
    interval: releasePollIntervalMs,
    errorRetryMs: RELEASE_ERROR_RETRY_MS,
  });
  const [local, setLocal] = useState(false);
  const [values, setValues] = useState<Record<string, string>>({});
  function fill(data: SiteResources) {
    setLocal(data.local_enabled);
    setValues(Object.fromEntries(resources.map(([key]) => [key, String(data[key] ?? '')])));
  }
  const [usdToCny, setUsdToCny] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  useEffect(() => {
    if (!query.data) return;
    fill(query.data);
    setUsdToCny(query.data.usd_to_cny);
  }, [query.data]);

  const dirty = Boolean(
    query.data && (
      local !== query.data.local_enabled
      || resources.some(([key]) => values[key] !== String(query.data?.[key] ?? ''))
      || usdToCny.trim() !== query.data.usd_to_cny
    ),
  );

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const maxActiveRaw = (values.max_active_tasks ?? '').trim();
    const maxActive = Number(maxActiveRaw);
    if (!/^\d+$/.test(maxActiveRaw) || !Number.isSafeInteger(maxActive) || maxActive < 1 || maxActive > 4294967295) {
      return setError('全局活跃任务上限须为 1–4294967295 之间的整数');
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
        max_active_tasks: maxActive,
        idle_timeout_secs: Number(values.idle_timeout_secs),
        compute_threads: optionalNum('compute_threads'),
        memory_limit_mb: optionalNum('memory_limit_mb'),
        field_cache_mb: optionalNum('field_cache_mb'),
        dedup_panel_cache_mb: optionalNum('dedup_panel_cache_mb'),
        state_version: query.data?.state_version,
        local_enabled: local,
        usd_to_cny: usdToCny.trim(),
      });
      query.update(() => updated);
      refreshStatus();
      notify(
        status && updated.max_active_tasks < status.active_tasks
          ? '全站配置已保存。活跃数低于上限后再领取任务。'
          : '全站配置已保存并实时生效',
      );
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
    setUsdToCny(query.data.defaults.usd_to_cny);
    setError(undefined);
  }

  const storage = status?.storage;
  const liveBuildId = releases.data?.live.build_id ?? status?.build_id;
  const liveShort = releases.data?.live.short_sha ?? shortBuildLabel(status?.build_id, status?.version);
  const liveProtocol = releases.data?.live.protocol_version ?? status?.protocol_version;
  const activeRelease = isActiveFreshRelease(releases.data?.current_release)
    ? releases.data?.current_release
    : undefined;
  const releaseHistory = releases.data?.history ?? [];
  const latestRelease = releaseHistory[0];
  const latestFlags = latestRelease ? formatReleaseFlags(latestRelease) : '';
  const latestFallback = releaseFallbackState({
    loading: releases.loading,
    error: releases.error,
  });

  return (
    <section className="view settings-layout" aria-label="全站配置">
      <ErrorText message={query.error && `全站配置 · ${query.error}`} retry={query.retry} />

      <div className="settings-grid">
        <form className="surface settings-card form-stack" onSubmit={save}>
          <div className="panel-heading">
            <h2>调度与汇率设置</h2>
            <span className="muted">保存后实时生效，无需重启服务</span>
          </div>

          <label>
            <input type="checkbox" checked={local} disabled={busy} onChange={(e) => setLocal(e.target.checked)} /> 启用本机计算
            <div className="settings-hint muted">
              {local ? '本机和远端节点都可接收新计算。' : '仅远端节点接收新计算。没有可用节点时任务等待算力。'}
            </div>
          </label>
          <div className="field-grid two">
            {resources.map(([key, title]) => (
              <label key={key}>
                {title}
                <input
                  type="number"
                  min={key === 'memory_limit_mb' ? 512 : ['compute_threads', 'max_active_tasks'].includes(key) ? 1 : 0}
                  max={key === 'max_active_tasks' ? 4294967295 : Number.MAX_SAFE_INTEGER}
                  required={query.data?.defaults[key] != null}
                  disabled={busy}
                  placeholder="自动"
                  value={values[key] ?? ''}
                  onChange={(e) => setValues({ ...values, [key]: e.target.value })}
                />
                {key === 'max_active_tasks' && (
                  <span className="settings-hint muted">
                    默认 {query.data?.defaults.max_active_tasks ?? '—'}
                  </span>
                )}
              </label>
            ))}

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
            {liveShort && (
              <span className="mono muted" title={liveBuildId ?? undefined}>
                {liveShort}{liveProtocol != null ? ` · 协议 v${liveProtocol}` : ''}
              </span>
            )}
          </div>
          <dl className="parser-details">
            {activeRelease && (
              <>
                <dt className="muted">进行中发布</dt>
                <dd className="mono">
                  {formatActiveReleaseText(activeRelease)}
                  {activeRelease.has_migration && <span className="muted"> · 含迁移</span>}
                </dd>
              </>
            )}
            <dt className="muted">最近发布</dt>
            <dd className="mono">
              {latestRelease ? (
                <>
                  <time title={latestRelease.deployed_at} dateTime={latestRelease.deployed_at}>
                    {dateLabel(latestRelease.deployed_at)}
                  </time>
                  {' · '}
                  {releaseActionLabels[latestRelease.action] ?? latestRelease.action}
                  {' · '}
                  <span className={latestRelease.result === 'succeeded' ? '' : 'red'}>
                    {releaseResultLabel(latestRelease.result)}
                  </span>
                  {latestFlags && <span className="muted"> · {latestFlags}</span>}
                </>
              ) : latestFallback === 'error' ? (
                <>
                  <span className="red" title={releases.error}>加载失败</span>
                  {' '}
                  <button type="button" className="text-button" onClick={releases.retry}>重试</button>
                </>
              ) : latestFallback === 'loading' ? (
                '加载中…'
              ) : (
                '暂无记录'
              )}
            </dd>
            <dt className="muted">全局活跃任务</dt>
            <dd className="mono">
              {status ? `${status.active_tasks} / ${status.max_active_tasks}` : '—'}
              {status && (
                <div className="muted">
                  运行中 {status.running_tasks} · 正在暂停 {status.pausing_tasks} · 正在取消 {status.cancelling_tasks} · 排队中 {status.queued_tasks}
                </div>
              )}
            </dd>
            <dt className="muted">算力接入</dt>
            <dd className="mono">
              {status ? `本机${status.local_enabled ? '已启用' : '已关闭'} · 远程节点 ${status.online_remote_workers} 台` : '—'}
            </dd>
            <dt className="muted">在线计算线程</dt>
            <dd className="mono">
              {status?.total_compute_threads === 0 && status.local_enabled
                ? '按需唤醒'
                : status?.total_compute_threads ?? '—'}
            </dd>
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
            <dt className="muted">加密行情快照</dt>
            <dd className="mono">
              {status?.crypto_market?.available
                ? `${status.crypto_market.instruments_count} 标的 · ${status.crypto_market.intervals.join('/')} · ${formatUtcMs(status.crypto_market.latest_bar_time_ms)}`
                : '未初始化'}
            </dd>
          </dl>
          {releaseHistory.length > 0 && (
            <details className="diff-value">
              <summary className="muted">最近发布记录（{releaseHistory.length} 条）</summary>
              <div className="table-scroll">
                <table className="data-table mono" aria-label="最近发布记录">
                  <thead>
                    <tr>
                      <th scope="col">时间</th>
                      <th scope="col">动作</th>
                      <th scope="col">版本</th>
                      <th scope="col">协议</th>
                      <th scope="col">结果</th>
                    </tr>
                  </thead>
                  <tbody>
                    {releaseHistory.map((item, idx) => {
                      const flags = formatReleaseFlags(item);
                      return (
                        <tr key={`${item.deployed_at}-${item.short_sha}-${idx}`}>
                          <td>
                            <time title={item.deployed_at} dateTime={item.deployed_at}>
                              {dateLabel(item.deployed_at)}
                            </time>
                          </td>
                          <td>{releaseActionLabels[item.action] ?? item.action}</td>
                          <td title={item.build_id ?? item.short_sha}>{item.short_sha}</td>
                          <td>{item.protocol_version != null ? `v${item.protocol_version}` : '—'}</td>
                          <td>
                            <span className={item.result === 'succeeded' ? '' : 'red'}>
                              {releaseResultLabel(item.result)}
                            </span>
                            {flags && <span className="muted"> · {flags}</span>}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </details>
          )}
        </section>
      </div>
      <MiningSettingsCard notify={notify} />
    </section>
  );
}
