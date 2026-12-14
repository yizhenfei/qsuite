import { useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { ServiceStatus } from '../api/types';
import { ErrorText, decimalInput, durationLabel, errorMessage, useQuery } from './ui';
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
    if (!/^\d+$/.test(maxConcurrent.trim()) || !Number.isSafeInteger(limit) || limit < 1 || limit > 64) {
      return setError('最大挖掘并发数须为 1–64 之间的整数');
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
            <label>最大挖掘并发数
              <input className="mono" type="number" min={1} max={64} step={1} required
                disabled={query.loading || busy} value={maxConcurrent}
                onChange={(event) => setMaxConcurrent(event.target.value)} />
              <span className="settings-hint muted">
                调大后立即拉起排队任务；调小不中断已运行任务（默认 {query.data?.defaults.max_concurrent_jobs ?? '—'}）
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
            <dt className="muted">当前并发</dt>
            <dd className="mono">{status ? `${status.running_jobs} / ${status.max_concurrent_jobs}` : '—'}</dd>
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
      <FactorImportSettingsCard notify={notify} />
    </section>
  );
}
