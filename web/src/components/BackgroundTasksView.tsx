import { useCallback, useEffect, useRef, useState } from 'react';
import { api, request, write } from '../api/client';
import type {
  BackgroundTask, BackgroundTaskCounts, BackgroundTaskPage, BackgroundTaskStatus, CurationRunMode,
} from '../api/types';
import type { TaskTab } from '../routes';
import { Empty, ErrorText, Pagination, dateLabel, durationLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

const pageSize = 30;
const countFormat = new Intl.NumberFormat('zh-CN');

const tabLabels: Record<TaskTab, string> = {
  all: '全部',
  active: '进行中',
  paused: '已暂停',
  completed: '已完成',
  failed: '失败',
  cancelled: '已取消',
};

const statusSpecs: Record<BackgroundTaskStatus, { label: string; tone: string; barTone: 'blue' | 'green' | 'amber' | 'red' | 'muted' }> = {
  queued: { label: '排队中', tone: 'muted', barTone: 'blue' },
  running: { label: '进行中', tone: 'green', barTone: 'blue' },
  pausing: { label: '正在暂停', tone: 'amber', barTone: 'amber' },
  paused: { label: '已暂停', tone: 'amber', barTone: 'amber' },
  cancelling: { label: '正在取消', tone: 'muted', barTone: 'muted' },
  completed: { label: '已完成', tone: 'green', barTone: 'green' },
  failed: { label: '失败', tone: 'red', barTone: 'red' },
  cancelled: { label: '已取消', tone: 'muted', barTone: 'muted' },
};

function TaskStatus({ status }: { status: BackgroundTaskStatus }) {
  const { label, tone } = statusSpecs[status];
  return (
    <span className={`job-state ${tone}`}>
      {status === 'running' ? <span className="dot live" aria-hidden="true" /> : <span className="dot" aria-hidden="true" />}
      {label}
    </span>
  );
}

function TaskProgress({ task }: { task: BackgroundTask }) {
  const done = task.progress_done;
  const total = task.progress_total;
  const ratio = total > 0 ? Math.min(1, Math.max(0, done / total)) : (task.status === 'completed' ? 1 : 0);
  const pct = `${(ratio * 100).toFixed(1)}%`;
  const { barTone } = statusSpecs[task.status];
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

function taskSubtitle(task: BackgroundTask): { text: string; tone: string } | null {
  if (task.status === 'failed' && task.error_message) {
    return { text: task.error_message, tone: 'red' };
  }
  if ((task.status === 'running' || task.status === 'queued') && task.stage) {
    const label = statusSpecs[task.status].label;
    if (task.stage !== label) return { text: task.stage, tone: 'muted' };
  }
  const range = task.summary.stock_anchor_range;
  if (range) return { text: `锚定窗 ${range}`, tone: 'muted' };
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
  const [cachedCounts, setCachedCounts] = useState<BackgroundTaskCounts>();
  const trackedActive = useRef<Set<number>>(new Set());

  useEffect(() => {
    setPage(0);
    setActionError(undefined);
  }, [tab]);

  const offset = page * pageSize;
  const pollInterval = fastPoll ? 1500 : 15000;

  const readTasks = useCallback((signal: AbortSignal) => api.backgroundTasks({
    status: tab === 'all' ? undefined : tab,
    limit: pageSize,
    offset,
  }, signal), [tab, offset]);
  const readStats = useCallback((signal: AbortSignal) => api.curationStats(signal), []);

  const tasksQuery = useQuery<BackgroundTaskPage>(readTasks, { refresh: revision, interval: pollInterval });
  const statsQuery = useQuery(readStats, { refresh: revision, interval: pollInterval });

  const [linked, setLinked] = useState(() => Number(new URLSearchParams(location.search).get('task')));
  const detail = useQuery(useCallback((signal: AbortSignal) => api.backgroundTask(linked, signal), [linked]),
    { enabled: !!linked, refresh: revision, interval: pollInterval });
  const pageData = tasksQuery.data;
  const stats = statsQuery.data;
  const counts = pageData?.counts ?? cachedCounts;

  useEffect(() => {
    if (!pageData) return;
    setCachedCounts(pageData.counts);
    if (page > 0 && offset >= pageData.total) {
      setPage(Math.max(0, Math.ceil(pageData.total / pageSize) - 1));
    }
    const activeNow = pageData.counts.active > 0;
    setFastPoll(activeNow);

    const prev = trackedActive.current;
    const next = new Set<number>();
    for (const item of pageData.items) {
      if (item.status === 'queued' || item.status === 'running' || item.status === 'pausing' || item.status === 'cancelling') {
        next.add(item.id);
      } else if (prev.has(item.id)) {
        if (item.status === 'completed') {
          const kept = countFormat.format(item.summary.kept_count ?? 0);
          const dup = countFormat.format(item.summary.dup_count ?? 0);
          notify(`任务 #${item.id} 已完成（代表 ${kept} · 折叠重复 ${dup}）`, 'green');
          refreshStatus();
        } else if (item.status === 'failed') {
          notify(`任务 #${item.id} 执行中断：${item.error_message ?? '请检查任务详情'}`, 'red');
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
      const task = await api.submitBackgroundTask({ kind: 'factor_curation', params: { mode } });
      trackedActive.current.add(task.id);
      setFastPoll(true);
      if (tab !== 'all' && tab !== 'active') onTabChange('all');
      setPage(0);
      setRevision((v) => v + 1);
      refreshStatus();
      notify(`已提交${task.title}（#${task.id}）`);
    } catch (cause) {
      setActionError(errorMessage(cause));
    } finally {
      setSubmitting(false);
    }
  }

  async function controlTask(id: number, action: 'pause' | 'resume' | 'cancel') {
    setActingId(id);
    setActionError(undefined);
    try {
      const updated = action === 'pause'
        ? await api.pauseBackgroundTask(id)
        : action === 'resume'
          ? await api.resumeBackgroundTask(id)
          : await api.cancelBackgroundTask(id);
      if (updated.status === 'queued' || updated.status === 'running' || updated.status === 'pausing' || updated.status === 'cancelling') {
        trackedActive.current.add(updated.id);
        setFastPoll(true);
      } else {
        trackedActive.current.delete(updated.id);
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
      setActionError(`任务 #${id} · ${errorMessage(cause)}`);
    } finally {
      setActingId(undefined);
    }
  }

  async function retryTask(id: number) {
    setActingId(id);
    setActionError(undefined);
    try {
      const task = await request<{ state_version: number }>(`/tasks/${id}`);
      const retried = await write<{ task_id: number }>(`/tasks/${id}/retry`, 'POST', {
        expected_state_version: task.state_version,
        op_id: `bg-retry-${id}-${Date.now()}`,
      });
      trackedActive.current.add(retried.task_id);
      setFastPoll(true);
      setRevision((v) => v + 1);
      refreshStatus();
      notify(`已重新提交治理任务（#${retried.task_id}）`, 'green');
    } catch (cause) {
      setActionError(`任务 #${id} · ${errorMessage(cause)}`);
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
    <section className="view" aria-label="后台任务">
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

      <ErrorText message={tasksQuery.error && `后台任务 · ${tasksQuery.error}`} retry={tasksQuery.retry} />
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
                    {tasksQuery.loading ? '正在加载后台任务…' : tasksQuery.error ? '后台任务列表暂不可用' : '暂无后台任务记录'}
                  </Empty>
                </td>
              </tr>
            )}
            {linked > 0 && <tr><td colSpan={10}><ErrorText message={detail.error} />
              <button type="button" className="text-button" onClick={() => setLinked(0)}>查看全部治理任务</button></td></tr>}
            {(linked ? (detail.data ? [detail.data] : []) : pageData?.items)?.map((task) => {
              const subtitle = taskSubtitle(task);
              const rowBusy = actingId === task.id;
              const kept = task.summary.kept_count ?? 0;
              const dup = task.summary.dup_count ?? 0;
              const low = task.summary.low_quality_count ?? 0;
              return (
                <tr key={task.id} aria-busy={rowBusy}>
                  <td className="mono muted"><a className="text-button" onClick={e => e.stopPropagation()} href={'/tasks/' + task.id}>#{task.id}</a></td>
                  <td>
                    <div className="strong">{task.title}</div>
                    {subtitle && <div className={subtitle.tone}>{subtitle.text}</div>}
                  </td>
                  <td><TaskStatus status={task.status} /></td>
                  <td><TaskProgress task={task} /></td>
                  <td className="mono nowrap">
                    <span className="green">代表 {countFormat.format(kept)}</span>
                    <span className="muted"> · </span>
                    <span>重复 {countFormat.format(dup)}</span>
                    <span className="muted"> · </span>
                    <span className="amber">低质 {countFormat.format(low)}</span>
                  </td>
                  <td className="numeric mono nowrap">{durationLabel(Math.floor(task.active_ms / 1000))}</td>
                  <td className="mono muted nowrap">{dateLabel(task.updated_at)}</td>
                  <td className="nowrap">
                    <div className="row-buttons">
                      {task.status === 'running' && (
                        <>
                          <button type="button" className="button" disabled={actingId !== undefined}
                            onClick={() => void controlTask(task.id, 'pause')}>
                            {rowBusy ? '处理中…' : '暂停'}
                          </button>
                          <button type="button" className="button muted" disabled={actingId !== undefined}
                            onClick={() => void controlTask(task.id, 'cancel')}>
                            取消
                          </button>
                        </>
                      )}
                      {task.status === 'queued' && (
                        <button type="button" className="button muted" disabled={actingId !== undefined}
                          onClick={() => void controlTask(task.id, 'cancel')}>
                          {rowBusy ? '处理中…' : '取消'}
                        </button>
                      )}
                      {(task.status === 'pausing' || task.status === 'cancelling') && (
                        <span className="muted">{statusSpecs[task.status].label}…</span>
                      )}
                      {task.status === 'paused' && (
                        <>
                          <button type="button" className="button primary" disabled={actingId !== undefined}
                            onClick={() => void controlTask(task.id, 'resume')}>
                            {rowBusy ? '处理中…' : '继续'}
                          </button>
                          <button type="button" className="button muted" disabled={actingId !== undefined}
                            onClick={() => void controlTask(task.id, 'cancel')}>
                            取消
                          </button>
                        </>
                      )}
                      {task.status === 'failed' && (
                        <button type="button" className="button primary" disabled={actingId !== undefined}
                          onClick={() => void retryTask(task.id)}>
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
