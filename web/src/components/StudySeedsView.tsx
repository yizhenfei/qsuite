import { useCallback, useEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import type { StudyRecord, StudySeedRunPhase, StudySeedRunRecord } from '../api/types';
import { Empty, ErrorText, dateLabel, durationLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

const phaseLabels: Record<StudySeedRunPhase, string> = {
  queued: '排队中',
  curating: '全局整理',
  selecting: '筛选候选',
  evaluating: '样本内回测',
  deduping: '正交去重',
  admitting: '写入课题',
  completed: '已完成',
  cancelled: '已取消',
  failed: '失败',
};

function isActive(run: StudySeedRunRecord) {
  return run.status === 'queued' || run.status === 'running';
}

function runElapsedSecs(run: StudySeedRunRecord) {
  const start = Date.parse(run.started_at ?? run.created_at);
  const end = Date.parse(run.finished_at ?? run.updated_at);
  if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) return 0;
  return Math.floor((end - start) / 1000);
}

function progressSummary(run: StudySeedRunRecord) {
  if (run.phase === 'deduping' && run.quality_passed_count > 0) {
    const pct = Math.min(100, Math.round((run.deduped_count / run.quality_passed_count) * 100));
    return {
      pct,
      label: `去重 ${run.deduped_count} / ${run.quality_passed_count} (${pct}%)`,
      sub: run.corr_rejected_count > 0 ? `相关拦截 ${run.corr_rejected_count}` : undefined,
    };
  }
  if (run.candidates_total > 0) {
    const evaluated = Math.min(run.evaluated_count, run.candidates_total);
    const pct = run.status === 'completed'
      ? 100
      : Math.min(100, Math.round((evaluated / run.candidates_total) * 100));
    return {
      pct,
      label: `${evaluated} / ${run.candidates_total} (${pct}%)`,
      sub: run.eval_cache_hits > 0 ? `缓存命中 ${run.eval_cache_hits}` : undefined,
    };
  }
  return {
    pct: run.status === 'completed' ? 100 : undefined,
    label: run.status === 'completed' ? '0 / 0' : phaseLabels[run.phase],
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
    return (
      <span className="job-state green">
        <span className="dot live" aria-hidden="true" />
        运行中 · {phaseLabels[run.phase]}
      </span>
    );
  }
  if (run.status === 'queued') {
    return <span className="job-state muted">排队中</span>;
  }
  if (run.status === 'completed') {
    return <span className="job-state green">已完成</span>;
  }
  if (run.status === 'cancelled') {
    return <span className="job-state muted">已取消</span>;
  }
  return (
    <span className="job-state red" title={run.error_message ?? undefined}>
      失败
    </span>
  );
}

function formatCriteria(run: StudySeedRunRecord) {
  const parts: string[] = [];
  if (run.options.min_ir != null) parts.push(`IR≥${run.options.min_ir}`);
  if (run.options.min_fitness != null) parts.push(`Fit≥${run.options.min_fitness}`);
  if (run.options.min_rank_ic_mean != null) parts.push(`|IC|≥${run.options.min_rank_ic_mean}`);
  if (run.options.max_two_sided_turnover != null) parts.push(`换手≤${run.options.max_two_sided_turnover}`);
  if (run.options.max_abs_rank_corr != null) parts.push(`相关≤${run.options.max_abs_rank_corr}`);
  if (run.options.min_positive_year_ratio != null) parts.push(`正年≥${run.options.min_positive_year_ratio}`);
  if (run.options.min_autocorr != null) parts.push(`自相关≥${run.options.min_autocorr}`);
  return parts.join(' · ') || '默认阈值';
}

export default function StudySeedsView({
  study,
  canCreate,
  refreshKey,
  onStartSeed,
  onMutated,
  onOpenFactorSets,
  notify,
}: {
  study: StudyRecord;
  canCreate: boolean;
  refreshKey: number;
  onStartSeed: () => void;
  onMutated: () => void;
  onOpenFactorSets?: () => void;
  notify: Notify;
}) {
  const [poll, setPoll] = useState(true);
  const [revision, setRevision] = useState(0);
  const [busyId, setBusyId] = useState<number>();
  const [actionError, setActionError] = useState<string>();
  const prevActiveIds = useRef<Set<number>>(new Set());

  const readRuns = useCallback(
    (signal: AbortSignal) => api.studySeedRuns(study.id, signal),
    [study.id],
  );
  const query = useQuery(readRuns, {
    refresh: revision + refreshKey,
    interval: poll ? 2000 : undefined,
  });
  const runs = query.data ?? [];
  useEffect(() => {
    const id = Number(new URLSearchParams(location.search).get('task'));
    if (id && query.data) document.getElementById('seed-' + id)?.scrollIntoView({ block: 'center' });
  }, [!!query.data]);
  const hasActive = runs.some(isActive);

  useEffect(() => {
    setPoll(hasActive);
    const currentActive = new Set(runs.filter(isActive).map((r) => r.id));
    let completedAny = false;
    for (const id of prevActiveIds.current) {
      if (!currentActive.has(id)) {
        const finished = runs.find((r) => r.id === id);
        if (finished?.status === 'completed') completedAny = true;
      }
    }
    prevActiveIds.current = currentActive;
    if (completedAny) onMutated();
  }, [runs, hasActive, onMutated]);

  async function cancelRun(run: StudySeedRunRecord) {
    setBusyId(run.id);
    setActionError(undefined);
    try {
      await api.cancelStudySeedRun(study.id, run.id);
      setRevision((v) => v + 1);
      onMutated();
      notify(`已取消导入任务 #${run.id}`, 'muted');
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
      setRevision((v) => v + 1);
      onMutated();
      notify(`已从断点恢复导入任务 #${run.id}`, 'green');
    } catch (cause) {
      setActionError(`恢复 #${run.id} 失败 · ${errorMessage(cause)}`);
    } finally {
      setBusyId(undefined);
    }
  }

  return (
    <section className="view" aria-label="因子导入">
      <div className="toolbar">
        <span className="muted">
          共 <span className="mono">{runs.length}</span> 条导入任务
          {hasActive && ' · 支持 Worker 异常自动断点续跑'}
        </span>
        {canCreate && (
          <button
            type="button"
            className="button primary"
            disabled={hasActive}
            title={hasActive ? '当前课题已有进行中的导入任务' : undefined}
            onClick={onStartSeed}
          >
            + 新建导入
          </button>
        )}
      </div>

      <ErrorText message={actionError} />
      <ErrorText message={query.error && `因子导入列表 · ${query.error}`} retry={query.retry} />

      <div className="surface table-scroll" aria-busy={query.loading}>
        <table className="data-table" aria-label="因子导入任务列表">
          <thead>
            <tr>
              <th scope="col">任务</th>
              <th scope="col">状态 / 阶段</th>
              <th scope="col">进度</th>
              <th className="numeric" scope="col">达标 / 入库</th>
              <th scope="col">筛选条件</th>
              <th className="numeric" scope="col">操作</th>
            </tr>
          </thead>
          <tbody>
            {!runs.length && (
              <tr>
                <td colSpan={6}>
                  <Empty>
                    {query.loading ? '正在加载导入任务…' : '暂无因子导入任务，可点击右上角「+ 新建导入」从全局代表池导入'}
                  </Empty>
                </td>
              </tr>
            )}
            {runs.map((run) => {
              const prog = progressSummary(run);
              const elapsed = runElapsedSecs(run);
              const busy = busyId === run.id;
              const canRetry = canCreate && !hasActive && run.status === 'failed';
              const canRetryNow = run.status === 'running' && run.consecutive_failures > 0;
              return (
                <tr key={run.id} id={'seed-' + run.id} className={String(run.id) === new URLSearchParams(location.search).get('task') ? 'linked-task' : ''}>
                  <td>
                    <div className="mono">
                      <span className="muted"><a className="text-button" onClick={e => e.stopPropagation()} href={'/tasks/' + run.id}>#{run.id}</a></span>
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
                    <div className={`mono ${run.accepted_count > 0 ? 'green strong' : 'muted'}`}>
                      +{run.accepted_count}
                    </div>
                    <div className="mono muted">
                      达标 {run.quality_passed_count}
                      {run.corr_rejected_count > 0 && <> · 去重 {run.corr_rejected_count}</>}
                      {run.flipped_count > 0 && <> · 翻转 {run.flipped_count}</>}
                    </div>
                  </td>
                  <td className="mono muted">{formatCriteria(run)}</td>
                  <td className="row-action numeric">
                    <span className="inline-actions">
                      {canRetryNow && (
                        <button type="button" className="text-button" disabled={busy} onClick={() => void retryRun(run)}>
                          立即重试
                        </button>
                      )}
                      {isActive(run) && (
                        <button type="button" className="text-button red" disabled={busy} onClick={() => void cancelRun(run)}>
                          {busy ? '处理中…' : '取消'}
                        </button>
                      )}
                      {canRetry && (
                        <button type="button" className="text-button" disabled={busy} onClick={() => void retryRun(run)}>
                          {busy ? '恢复中…' : '断点续跑'}
                        </button>
                      )}
                      {!isActive(run) && !canRetry && (run.status === 'completed' && run.accepted_count > 0 && onOpenFactorSets
                        ? <button type="button" className="text-button blue" onClick={onOpenFactorSets}>查看因子集 →</button>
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
