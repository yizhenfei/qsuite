import { api } from '../api/client';
import type { StudyRecord, StudySeedRunRecord } from '../api/types';
import { AppLink } from './AppLink';
import { seedPhases, statuses } from './ConsoleUI';
import { Empty, ErrorText, dateLabel, durationLabel, errorMessage } from './ui';
import type { Notify } from './ui';
import { useEffect, useState } from 'react';

export function isActiveSyncRun(run: StudySeedRunRecord) {
  return run.status === 'queued' || run.status === 'running';
}

function runElapsedSecs(run: StudySeedRunRecord) {
  const start = Date.parse(run.started_at ?? run.created_at);
  const end = Date.parse(run.finished_at ?? run.updated_at);
  if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) return 0;
  return Math.floor((end - start) / 1000);
}

function progressSummary(run: StudySeedRunRecord) {
  if (run.candidates_total > 0) {
    const evaluated = Math.min(run.evaluated_count, run.candidates_total);
    const pct = run.status === 'completed'
      ? 100
      : Math.min(100, Math.round((evaluated / run.candidates_total) * 100));
    return {
      pct,
      label: `${evaluated} / ${run.candidates_total} (${pct}%)`,
      sub: run.eval_cache_hits > 0 ? `缓存复用 ${run.eval_cache_hits}` : undefined,
    };
  }
  return {
    pct: run.status === 'completed' ? 100 : undefined,
    label: run.status === 'completed'
      ? '无新增候选'
      : run.status === 'running' && run.phase === 'queued'
        ? '启动中'
        : seedPhases[run.phase],
    sub: undefined,
  };
}

function RunState({ run }: { run: StudySeedRunRecord }) {
  if (run.status === 'running' && run.consecutive_failures > 0) {
    return (
      <span className="job-state amber" title={run.error_message ?? undefined}>
        重试等待 ({run.consecutive_failures})
      </span>
    );
  }
  if (run.status === 'running') {
    const label = run.phase === 'queued' ? '启动中' : `${statuses.running} · ${seedPhases[run.phase]}`;
    return (
      <span className="job-state green">
        <span className="dot live" aria-hidden="true" />
        {label}
      </span>
    );
  }
  if (run.status === 'queued') {
    return <span className="job-state muted">{statuses.queued}</span>;
  }
  if (run.status === 'completed') {
    return <span className="job-state green">{statuses.completed}</span>;
  }
  if (run.status === 'cancelled') {
    return <span className="job-state muted">{statuses.cancelled}</span>;
  }
  return (
    <span className="job-state red" title={run.error_message ?? undefined}>
      {statuses.failed}
    </span>
  );
}

export default function StudySeedsView({
  study,
  runs,
  loading,
  error,
  onRetryQuery,
  evaluatedExprCount,
  pendingSyncCount,
  firewallBlockedCount = 0,
  canSync,
  syncBusy,
  onStartSync,
  onMutated,
  onOpenFactorSets,
  notify,
}: {
  study: StudyRecord;
  runs: StudySeedRunRecord[];
  loading: boolean;
  error?: string;
  onRetryQuery: () => void;
  evaluatedExprCount: number;
  pendingSyncCount: number;
  firewallBlockedCount?: number;
  canSync: boolean;
  syncBusy: boolean;
  onStartSync: () => void;
  onMutated: () => void;
  onOpenFactorSets?: () => void;
  notify: Notify;
}) {
  const [busyId, setBusyId] = useState<number>();
  const [actionError, setActionError] = useState<string>();
  const hasActive = runs.some(isActiveSyncRun);

  useEffect(() => {
    const id = Number(new URLSearchParams(location.search).get('task'));
    if (id && runs.length) document.getElementById('seed-' + id)?.scrollIntoView({ block: 'center' });
  }, [runs.length]);

  async function cancelRun(run: StudySeedRunRecord) {
    setBusyId(run.id);
    setActionError(undefined);
    try {
      await api.cancelStudySeedRun(study.id, run.id);
      onMutated();
      notify(`已取消同步任务 #${run.id}`, 'muted');
    } catch (cause) {
      setActionError(`取消 #${run.id} 失败 · ${errorMessage(cause)}`);
    } finally {
      setBusyId(undefined);
    }
  }

  async function retryRun(run: StudySeedRunRecord) {
    setBusyId(run.id);
    setActionError(undefined);
    try {
      await api.retryStudySeedRun(study.id, run.id);
      onMutated();
      notify(`已从断点恢复同步任务 #${run.id}`, 'green');
    } catch (cause) {
      setActionError(`恢复 #${run.id} 失败 · ${errorMessage(cause)}`);
    } finally {
      setBusyId(undefined);
    }
  }

  return (
    <section className="view" aria-label="因子同步">
      <div className="toolbar">
        <span className="muted">
          课题已评测原料池 <span className="mono">{evaluatedExprCount}</span> 项
          {pendingSyncCount > 0 && <> · 全局库待同步 <span className="mono">{pendingSyncCount}</span> 项</>}
          {hasActive && ' · 分批落库，支持断点续跑'}
        </span>
        {canSync ? (
          <button
            type="button"
            className="button primary"
            disabled={hasActive || syncBusy}
            title={hasActive ? '当前课题已有进行中的同步任务' : undefined}
            onClick={onStartSync}
          >
            {syncBusy ? '正在启动…' : pendingSyncCount > 0 ? `同步全局因子 (+${pendingSyncCount})` : '同步全局因子'}
          </button>
        ) : <span className="muted">因子筛选阶段已定版</span>}
      </div>
      {firewallBlockedCount > 0 && (
        <div className="muted" style={{ fontSize: 12 }}>
          时间防火墙已过滤 <span className="mono">{firewallBlockedCount}</span> 项（发现截止日晚于本课题筛选段截止日，手工未打标因子免检）。
        </div>
      )}

      <ErrorText message={actionError} />
      <ErrorText message={error && `因子同步列表 · ${error}`} retry={onRetryQuery} />

      <div className="surface table-scroll" aria-busy={loading}>
        <table className="data-table" aria-label="因子同步任务列表">
          <thead>
            <tr>
              <th scope="col">任务</th>
              <th scope="col">状态 / 阶段</th>
              <th scope="col">同步进度</th>
              <th className="numeric" scope="col">新增入池</th>
              <th className="numeric" scope="col">防火墙过滤</th>
              <th className="numeric" scope="col">操作</th>
            </tr>
          </thead>
          <tbody>
            {!runs.length && (
              <tr>
                <td colSpan={6}>
                  <Empty>
                    {loading ? '正在加载同步记录…' : '暂无同步记录，点击右上角「同步全局因子」可将全局精选代表因子按本课题样本段增量评测入池'}
                  </Empty>
                </td>
              </tr>
            )}
            {runs.map((run) => {
              const prog = progressSummary(run);
              const elapsed = runElapsedSecs(run);
              const busy = busyId === run.id;
              const canRetry = canSync && !hasActive && run.status === 'failed';
              const canRetryNow = run.status === 'running' && run.consecutive_failures > 0;
              return (
                <tr key={run.id} id={'seed-' + run.id} className={String(run.id) === new URLSearchParams(location.search).get('task') ? 'linked-task' : ''}>
                  <td>
                    <div className="mono">
                      <span className="muted"><AppLink className="text-button" stopPropagation href={'/tasks/' + run.id}>#{run.id}</AppLink></span>
                      {run.resume_count > 0 && (
                        <span className="seed-resume-tag" title="已自动或手动从检查点恢复执行">
                          断点恢复 {run.resume_count} 次
                        </span>
                      )}
                    </div>
                    <div className="mono muted">
                      <time dateTime={run.created_at} title={run.created_at}>{dateLabel(run.created_at)}</time>
                      {elapsed > 0 && <> · {durationLabel(elapsed)}</>}
                    </div>
                  </td>
                  <td>
                    <RunState run={run} />
                    {run.error_message && (
                      <div className="muted truncate seed-error-note" title={run.error_message}>
                        {run.error_message}
                      </div>
                    )}
                  </td>
                  <td className="seed-progress-cell">
                    {prog.pct !== undefined && (
                      <div className="seed-progress-track" aria-hidden="true">
                        <div
                          className={`seed-progress-fill ${run.status === 'failed' ? 'red' : run.status === 'completed' ? 'green' : ''}`}
                          style={{ width: `${prog.pct}%` }}
                        />
                      </div>
                    )}
                    <div className="mono">{prog.label}</div>
                    {prog.sub && <div className="mono muted">{prog.sub}</div>}
                  </td>
                  <td className="numeric">
                    <div className={`mono ${run.synced_count > 0 ? 'green strong' : 'muted'}`}>
                      +{run.synced_count}
                    </div>
                    {run.already_in_study_count > 0 && (
                      <div className="mono muted">已存在 {run.already_in_study_count}</div>
                    )}
                  </td>
                  <td className="numeric mono muted">
                    {run.firewall_blocked_count ?? 0}
                  </td>
                  <td className="row-action numeric">
                    <span className="inline-actions">
                      {canRetryNow && (
                        <button type="button" className="text-button" disabled={busy} onClick={() => void retryRun(run)}>
                          立即重试
                        </button>
                      )}
                      {isActiveSyncRun(run) && (
                        <button type="button" className="text-button red" disabled={busy} onClick={() => void cancelRun(run)}>
                          {busy ? '处理中…' : '取消'}
                        </button>
                      )}
                      {canRetry && (
                        <button type="button" className="text-button" disabled={busy} onClick={() => void retryRun(run)}>
                          {busy ? '恢复中…' : '断点续跑'}
                        </button>
                      )}
                      {!isActiveSyncRun(run) && !canRetry && (run.status === 'completed' && evaluatedExprCount > 0 && onOpenFactorSets
                        ? <button type="button" className="text-button blue" onClick={onOpenFactorSets}>前往因子集 →</button>
                        : <span className="muted">—</span>)}
                    </span>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}
