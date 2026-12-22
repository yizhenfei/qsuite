import { useCallback, useEffect, useRef, useState } from 'react';
import { ApiRequestError, api } from '../api/client';
import type { CurationRunMode, ManagedTask, ManagedTaskPage, TaskStatus } from '../api/types';
import type { TaskTab } from '../routes';
import { AppLink } from './AppLink';
import { statuses } from './ConsoleUI';
import { Empty, ErrorText, Pagination, dateLabel, durationLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

const pageSize = 30;
const countFormat = new Intl.NumberFormat('zh-CN');

const tabLabels: Record<TaskTab, string> = {
  all: '全部',
  active: '进行中',
  paused: statuses.paused,
  completed: statuses.completed,
  failed: statuses.failed,
  cancelled: statuses.cancelled,
};

const statusTone: Record<TaskStatus, { tone: string; barTone: 'blue' | 'green' | 'amber' | 'red' | 'muted' }> = {
  queued: { tone: 'muted', barTone: 'blue' },
  running: { tone: 'green', barTone: 'blue' },
  pausing: { tone: 'amber', barTone: 'amber' },
  paused: { tone: 'amber', barTone: 'amber' },
  cancelling: { tone: 'muted', barTone: 'muted' },
  completed: { tone: 'green', barTone: 'green' },
  failed: { tone: 'red', barTone: 'red' },
  cancelled: { tone: 'muted', barTone: 'muted' },
};

type Counts = { total: number; active: number; paused: number; completed: number; failed: number; cancelled: number };

function deriveCounts(statusCounts: Record<TaskStatus, number>): Counts {
  const active = (statusCounts.queued ?? 0)
    + (statusCounts.running ?? 0)
    + (statusCounts.pausing ?? 0)
    + (statusCounts.cancelling ?? 0);
  const paused = statusCounts.paused ?? 0;
  const completed = statusCounts.completed ?? 0;
  const failed = statusCounts.failed ?? 0;
  const cancelled = statusCounts.cancelled ?? 0;
  return { total: active + paused + completed + failed + cancelled, active, paused, completed, failed, cancelled };
}

function CurationTaskStatus({ status }: { status: TaskStatus }) {
  const { tone } = statusTone[status];
  return (
    <span className={`job-state ${tone}`}>
      {status === 'running' ? <span className="dot live" aria-hidden="true" /> : <span className="dot" aria-hidden="true" />}
      {statuses[status]}
    </span>
  );
}

function TaskProgress({ task }: { task: ManagedTask }) {
  const done = task.progress.done;
  const total = task.progress.total ?? 0;
  const ratio = total > 0 ? Math.min(1, Math.max(0, done / total)) : (task.status === 'completed' ? 1 : 0);
  const pct = `${(ratio * 100).toFixed(1)}%`;
  const { barTone } = statusTone[task.status];
  return (
    <div className="task-progress">
      <div className="task-progress-meta mono">
        <span>{countFormat.format(done)} / {countFormat.format(total)}</span>
        <span className="muted">{pct}</span>
      </div>
      <span className="factor-bar" aria-hidden="true">
        <span className={barTone} style={{ width: `${ratio * 100}%` }} />
      </span>
    </div>
  );
}

function taskSubtitle(task: ManagedTask): { text: string; tone: string } | null {
  if (task.status === 'failed' && task.error_message) {
    return { text: task.error_message, tone: 'red' };
  }
  if ((task.status === 'running' || task.status === 'queued') && task.stage) {
    if (task.stage !== statuses[task.status]) return { text: task.stage, tone: 'muted' };
  }
  const anchor =
    task.curation_summary?.anchor_config?.stock
    ?? task.curation_summary?.anchor_config?.crypto
    ?? task.curation_summary?.anchor_config?.etf;
  if (anchor) return { text: `锚定窗 ${anchor.start_date}..${anchor.end_date}`, tone: 'muted' };
  return null;
}

export default function BackgroundTasksView({ tab, onTabChange, notify, refreshStatus }: {
  tab: TaskTab;
  onTabChange: (tab: TaskTab) => void;
  notify: Notify;
  refreshStatus: () => void;
}) {
  const [page, setPage] = useState(0);
  const [revision, setRevision] = useState(0);
  const [submitting, setSubmitting] = useState(false);
  const [actingId, setActingId] = useState<number>();
  const [actionError, setActionError] = useState<string>();
  const [fastPoll, setFastPoll] = useState(false);
  const [cachedCounts, setCachedCounts] = useState<Counts>();
  const trackedActive = useRef<Set<number>>(new Set());

  useEffect(() => {
    setPage(0);
    setActionError(undefined);
  }, [tab]);

  const offset = page * pageSize;
  const pollInterval = fastPoll ? 1500 : 15000;

  const readTasks = useCallback((signal: AbortSignal) => api.curationTasks({
    status: tab === 'all' ? undefined : tab,
    limit: pageSize,
    offset,
  }, signal), [tab, offset]);
  const readStats = useCallback((signal: AbortSignal) => api.curationStats(signal), []);

  const tasksQuery = useQuery<ManagedTaskPage>(readTasks, { refresh: revision, interval: pollInterval });
  const statsQuery = useQuery(readStats, { refresh: revision, interval: pollInterval });

  const [linked, setLinked] = useState(() => Number(new URLSearchParams(location.search).get('task')));
  const detail = useQuery(useCallback((signal: AbortSignal) => api.task(linked, signal), [linked]),
    { enabled: !!linked, refresh: revision, interval: pollInterval });
  const pageData = tasksQuery.data;
  const stats = statsQuery.data;
  const globalCountsQuery = useQuery<ManagedTaskPage>(
    useCallback((signal: AbortSignal) => api.curationTasks({ limit: 1, offset: 0 }, signal), []),
    { refresh: revision, interval: pollInterval },
  );
  const counts = globalCountsQuery.data ? deriveCounts(globalCountsQuery.data.status_counts) : cachedCounts;

  useEffect(() => {
    if (globalCountsQuery.data) {
      const nextCounts = deriveCounts(globalCountsQuery.data.status_counts);
      setCachedCounts(nextCounts);
      setFastPoll(nextCounts.active > 0);
    }
  }, [globalCountsQuery.data]);

  useEffect(() => {
    if (!pageData) return;
    if (page > 0 && offset >= pageData.total) {
      setPage(Math.max(0, Math.ceil(pageData.total / pageSize) - 1));
    }

    const prev = trackedActive.current;
    const next = new Set<number>();
    for (const item of pageData.items) {
      const id = item.task_id;
      if (item.status === 'queued' || item.status === 'running' || item.status === 'pausing' || item.status === 'cancelling') {
        next.add(id);
      } else if (prev.has(id)) {
        if (item.status === 'completed') {
          const kept = countFormat.format(item.curation_summary?.kept_count ?? 0);
          const dup = countFormat.format(item.curation_summary?.dup_count ?? 0);
          notify(`任务 #${id} 已完成（代表 ${kept} · 折叠重复 ${dup}）`, 'green');
          refreshStatus();
        } else if (item.status === 'failed') {
          notify(`任务 #${id} 执行中断：${item.error_message ?? '请检查任务详情'}`, 'red');
          refreshStatus();
        }
      }
    }
    trackedActive.current = next;
  }, [pageData, page, offset, notify, refreshStatus]);

  async function submitCuration(mode: CurationRunMode) {
    setSubmitting(true);
    setActionError(undefined);
    try {
      const task = await api.runCuration(mode);
      trackedActive.current.add(task.task_id);
      setFastPoll(true);
      if (tab !== 'all' && tab !== 'active') onTabChange('all');
      setPage(0);
      setRevision((v) => v + 1);
      refreshStatus();
      notify(`已提交${mode === 'full_rebuild' ? '全量治理' : '增量治理'}（#${task.task_id}）`);
    } catch (cause) {
      setActionError(errorMessage(cause));
    } finally {
      setSubmitting(false);
    }
  }

  async function controlTask(task: ManagedTask, action: 'pause' | 'resume' | 'cancel') {
    const id = task.task_id;
    setActingId(id);
    setActionError(undefined);
    try {
      const updated = await api.taskCommand(id, action, { expected_state_version: task.state_version });
      if (updated.status === 'queued' || updated.status === 'running' || updated.status === 'pausing' || updated.status === 'cancelling') {
        trackedActive.current.add(updated.task_id);
        setFastPoll(true);
      } else {
        trackedActive.current.delete(updated.task_id);
      }
      setRevision((v) => v + 1);
      refreshStatus();
      const verb = action === 'pause'
        ? (updated.status === 'pausing' ? '正在暂停' : '已暂停')
        : action === 'resume'
          ? '已从断点继续'
          : (updated.status === 'cancelling' ? '正在取消' : '已取消');
      notify(`任务 #${id} ${verb}`, action === 'cancel' ? 'muted' : action === 'pause' ? 'amber' : 'green');
    } catch (cause) {
      setRevision((v) => v + 1);
      if (cause instanceof ApiRequestError && cause.status === 409) {
        setActionError(`任务 #${id} · 状态已变化，正在刷新，请核对后再操作`);
      } else {
        setActionError(`任务 #${id} · ${errorMessage(cause)}`);
      }
    } finally {
      setActingId(undefined);
    }
  }

  async function retryTask(task: ManagedTask) {
    const id = task.task_id;
    setActingId(id);
    setActionError(undefined);
    try {
      const retried = await api.taskCommand(id, 'retry', {
        expected_state_version: task.state_version,
        op_id: `bg-retry-${id}-${Date.now()}`,
      });
      trackedActive.current.add(retried.task_id);
      setFastPoll(true);
      setRevision((v) => v + 1);
      refreshStatus();
      notify(`已重新提交治理任务（#${retried.task_id}）`, 'green');
    } catch (cause) {
      setRevision((v) => v + 1);
      if (cause instanceof ApiRequestError && cause.status === 409) {
        setActionError(`任务 #${id} · 状态已变化，正在刷新，请核对后再操作`);
      } else {
        setActionError(`任务 #${id} · ${errorMessage(cause)}`);
      }
    } finally {
      setActingId(undefined);
    }
  }

  const hasUnfinishedCuration = Boolean(counts && (counts.active > 0 || counts.paused > 0));
  const launchDisabled = submitting || actingId !== undefined || hasUnfinishedCuration;
  const launchHint = counts?.paused
    ? '存在已暂停的治理任务，请先在下方列表点击「继续」或「取消」'
    : counts?.active
      ? '已有治理任务正在执行中'
      : undefined;

  return (
    <section className="view" aria-label="因子治理">
      <section className="surface event-card" aria-label="因子库治理概览">
        <header className="event-header">
          <div className="event-title">
            <h2>因子库全局治理</h2>
            {stats && (
              <span className="muted">
                已治理 <span className="mono">{countFormat.format(stats.curated_factors)}</span> / <span className="mono">{countFormat.format(stats.total_expr_factors)}</span>
              </span>
            )}
          </div>
          <div className="row-buttons" title={launchHint}>
            <button type="button" className="button" disabled={launchDisabled}
              onClick={() => void submitCuration('full_rebuild')}>
              全量重刷
            </button>
            <button type="button" className="button primary" disabled={launchDisabled}
              onClick={() => void submitCuration('incremental')}>
              增量治理{stats && stats.pending_factors > 0 ? ` (${countFormat.format(stats.pending_factors)})` : ''}
            </button>
          </div>
        </header>
        <div className="event-summary">
          <ErrorText message={statsQuery.error && `治理统计 · ${statsQuery.error}`} retry={statsQuery.retry} />
          {stats && (
            <dl className="factor-grid">
              <div className="surface factor-card">
                <dt className="muted">公式因子总数</dt>
                <dd>
                  <span className="mono strong">{countFormat.format(stats.total_expr_factors)}</span>
                  <span className="muted">待治理增量 <span className="mono">{countFormat.format(stats.pending_factors)}</span></span>
                </dd>
              </div>
              <div className="surface factor-card">
                <dt className="muted">全局代表</dt>
                <dd>
                  <span className="mono green strong">{countFormat.format(stats.kept_count)}</span>
                  <span className="muted">
                    {stats.override_keep_count > 0
                      ? `含人工保留 ${countFormat.format(stats.override_keep_count)}`
                      : '新课题候选种子池'}
                  </span>
                </dd>
              </div>
              <div className="surface factor-card">
                <dt className="muted">折叠重复</dt>
                <dd>
                  <span className="mono strong">{countFormat.format(stats.dup_count)}</span>
                  <span className="muted">代数 / 秩等价 / 近邻变体</span>
                </dd>
              </div>
              <div className="surface factor-card">
                <dt className="muted">低质与历史死水</dt>
                <dd>
                  <span className="mono amber strong">{countFormat.format(stats.low_quality_count)}</span>
                  <span className="muted">
                    {stats.override_skip_count > 0
                      ? `含人工跳过 ${countFormat.format(stats.override_skip_count)}`
                      : '低覆盖 / 扎堆 / 闪烁 / 死水'}
                  </span>
                </dd>
              </div>
            </dl>
          )}
        </div>
      </section>

      <div className="toolbar">
        <div className="filter-list" role="group" aria-label="任务状态筛选">
          {(Object.keys(tabLabels) as TaskTab[]).map((key) => {
            const count = counts?.[key === 'all' ? 'total' : key];
            return (
              <button type="button" key={key} className={tab === key ? 'filter selected' : 'filter'}
                aria-pressed={tab === key} onClick={() => onTabChange(key)}>
                {tabLabels[key]}<span className="mono muted">{count ?? '—'}</span>
              </button>
            );
          })}
        </div>
      </div>

      <ErrorText message={tasksQuery.error && `治理任务 · ${tasksQuery.error}`} retry={tasksQuery.retry} />
      <ErrorText message={actionError} />

      <div className="surface table-scroll" aria-busy={tasksQuery.loading}>
        <table className="data-table">
          <thead>
            <tr>
              <th>ID</th>
              <th>任务</th>
              <th>状态</th>
              <th>进度</th>
              <th>治理统计</th>
              <th className="numeric">累计耗时</th>
              <th>更新时间</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            {!pageData?.items.length && (
              <tr>
                <td colSpan={8}>
                  <Empty>
                    {tasksQuery.loading ? '正在加载治理任务…' : tasksQuery.error ? '治理任务列表暂不可用' : '暂无治理任务记录'}
                  </Empty>
                </td>
              </tr>
            )}
            {linked > 0 && <tr><td colSpan={8}><ErrorText message={detail.error} />
              <button type="button" className="text-button" onClick={() => setLinked(0)}>查看全部治理任务</button></td></tr>}
            {(linked ? (detail.data ? [detail.data] : []) : pageData?.items)?.map((task) => {
              const id = task.task_id;
              const subtitle = taskSubtitle(task);
              const rowBusy = actingId === id;
              const kept = task.curation_summary?.kept_count ?? 0;
              const dup = task.curation_summary?.dup_count ?? 0;
              const low = task.curation_summary?.low_quality_count ?? 0;
              return (
                <tr key={id} aria-busy={rowBusy}>
                  <td className="mono muted"><AppLink className="text-button" stopPropagation href={'/tasks/' + id}>#{id}</AppLink></td>
                  <td>
                    <div className="strong">{task.title}</div>
                    {subtitle && <div className={subtitle.tone}>{subtitle.text}</div>}
                  </td>
                  <td><CurationTaskStatus status={task.status} /></td>
                  <td><TaskProgress task={task} /></td>
                  <td className="mono nowrap">
                    <span className="green">代表 {countFormat.format(kept)}</span>
                    <span className="muted"> · </span>
                    <span>重复 {countFormat.format(dup)}</span>
                    <span className="muted"> · </span>
                    <span className="amber">低质 {countFormat.format(low)}</span>
                  </td>
                  <td className="numeric mono nowrap">{durationLabel(Math.floor((task.curation_active_ms ?? 0) / 1000))}</td>
                  <td className="mono muted nowrap">{dateLabel(task.updated_at)}</td>
                  <td className="nowrap">
                    <div className="row-buttons">
                      {task.status === 'running' && (
                        <>
                          <button type="button" className="button" disabled={actingId !== undefined}
                            onClick={() => void controlTask(task, 'pause')}>
                            {rowBusy ? '处理中…' : '暂停'}
                          </button>
                          <button type="button" className="button muted" disabled={actingId !== undefined}
                            onClick={() => void controlTask(task, 'cancel')}>
                            取消
                          </button>
                        </>
                      )}
                      {task.status === 'queued' && (
                        <button type="button" className="button muted" disabled={actingId !== undefined}
                          onClick={() => void controlTask(task, 'cancel')}>
                          {rowBusy ? '处理中…' : '取消'}
                        </button>
                      )}
                      {(task.status === 'pausing' || task.status === 'cancelling') && (
                        <span className="muted">{statuses[task.status]}…</span>
                      )}
                      {task.status === 'paused' && (
                        <>
                          <button type="button" className="button primary" disabled={actingId !== undefined}
                            onClick={() => void controlTask(task, 'resume')}>
                            {rowBusy ? '处理中…' : '继续'}
                          </button>
                          <button type="button" className="button muted" disabled={actingId !== undefined}
                            onClick={() => void controlTask(task, 'cancel')}>
                            取消
                          </button>
                        </>
                      )}
                      {task.status === 'failed' && (
                        <button type="button" className="button primary" disabled={actingId !== undefined}
                          onClick={() => void retryTask(task)}>
                          {rowBusy ? '处理中…' : '重试'}
                        </button>
                      )}
                      {(task.status === 'completed' || task.status === 'cancelled') && (
                        <span className="muted">—</span>
                      )}
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>

      {pageData && (
        <div className="toolbar">
          <span className="mono muted">
            {pageData.items.length ? `${offset + 1}–${offset + pageData.items.length} / ` : ''}共 {countFormat.format(pageData.total)} 项
          </span>
          <Pagination page={page} hasNext={offset + pageSize < pageData.total} onChange={setPage} />
        </div>
      )}
    </section>
  );
}
