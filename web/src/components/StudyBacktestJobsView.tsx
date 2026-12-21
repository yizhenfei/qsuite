import { useCallback, useEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import type { BacktestTaskRecord, StudyRecord } from '../api/types';
import type { JobTab } from '../routes';
import { AppLink } from './AppLink';
import { label, waitReasonLabel } from './ConsoleUI';
import { statuses } from './taskLabels';
import { dateLabel, Dialog, durationLabel, Empty, ErrorText, errorMessage, Pagination, useQuery } from './ui';
import type { Notify } from './ui';
import { phaseSeq } from './study';
import { usePageSearch } from './usePageSearch';
import { fmtInt } from './backtest';
import NewBacktestModal from './NewBacktestModal';
import BacktestDrawer from './BacktestDrawer';

const pageSize = 50;
const tabs: { key: JobTab; title: string }[] = [
  { key: 'running', title: '运行中' },
  { key: 'queued', title: '排队中' },
  { key: 'ended', title: '已结束' },
];
const isActive = (t: BacktestTaskRecord) => t.status === 'queued' || t.status === 'running';

function Logs({ id, task, live, close }: { id: number; task: number; live: boolean; close: () => void }) {
  const [content, setContent] = useState('');
  const [error, setError] = useState('');
  const offset = useRef(0);
  const panel = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;
    async function read() {
      try {
        const chunk = await api.studyBacktestTaskLogs(id, task, offset.current, controller.signal);
        if (controller.signal.aborted) return;
        setError('');
        setContent(old => (chunk.offset ? old : '') + chunk.content);
        offset.current = chunk.next_offset;
        if (live || !chunk.eof) timer = window.setTimeout(read, chunk.eof ? 1500 : 100);
      } catch (cause) {
        if (controller.signal.aborted) return;
        setError(errorMessage(cause));
        if (live) timer = window.setTimeout(read, 2500);
      }
    }
    void read();
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [id, task, live]);
  useEffect(() => { if (panel.current) panel.current.scrollTop = panel.current.scrollHeight; }, [content]);
  return <Dialog title={'回测日志 #' + task} drawer onClose={close}>
    <ErrorText message={error} />
    <div className="log-panel" ref={panel}><pre className="mono">{content || '暂无日志'}</pre></div>
  </Dialog>;
}

function taskSubtitle(t: BacktestTaskRecord): string {
  const parts: string[] = [];
  if (t.name && t.name !== t.strategy_name) parts.push(t.strategy_name);
  const params = Object.entries(t.request?.params ?? {}).slice(0, 2);
  if (params.length) parts.push(params.map(([k, v]) => `${k}=${v}`).join(' · '));
  return parts.join(' · ');
}

function elapsedSecs(t: BacktestTaskRecord): number | null {
  if (!t.started_at) return null;
  const start = Date.parse(t.started_at);
  const end = t.finished_at ? Date.parse(t.finished_at) : Date.now();
  if (Number.isNaN(start) || Number.isNaN(end) || end < start) return null;
  return Math.floor((end - start) / 1000);
}

export default function StudyBacktestJobsView({
  study,
  openLibrary,
  notify,
}: {
  study: StudyRecord;
  openLibrary: () => void;
  notify: Notify;
}) {
  const { id, current_segment_seq: current } = study;
  const canSubmit = study.status === 'active' && current >= (phaseSeq(study, 'strategy_backtest') ?? Infinity);
  const [tab, setTab] = useState<JobTab>('running');
  const [segment, setSegment] = useState<number>();
  const [creating, setCreating] = useState(false);
  const [run, setRun] = useState<number>();
  const [logs, setLogs] = useState<number>();
  const [error, setError] = useState('');
  const [poll, setPoll] = useState(false);
  const [refresh, setRefresh] = useState(0);
  const [busyId, setBusyId] = useState<number>();
  const linkedTaskId = Number(new URLSearchParams(location.search).get('task')) || undefined;
  const handledLinkedTask = useRef<number>();
  const autoPicked = useRef(false);
  const { q, search, setSearch, page, offset, setPage } = usePageSearch(pageSize);

  const query = useQuery(
    useCallback(
      (signal: AbortSignal) => api.studyBacktestTasksPage(id, { tab, segment_seq: segment, q, limit: pageSize, offset }, signal),
      [id, tab, segment, q, offset],
    ),
    { refresh, interval: poll ? 2500 : undefined },
  );

  const counts = query.data?.counts;
  const items = query.data?.items ?? [];

  useEffect(() => {
    if (!counts) return;
    setPoll(counts.running > 0 || counts.queued > 0);
    if (!autoPicked.current && !q && !segment && !offset) {
      autoPicked.current = true;
      if (counts.running === 0 && counts.queued > 0) setTab('queued');
      else if (counts.running === 0 && counts.queued === 0 && counts.ended > 0) setTab('ended');
    }
  }, [counts, q, segment, offset]);

  useEffect(() => {
    if (!linkedTaskId || handledLinkedTask.current === linkedTaskId || !query.data) return;
    handledLinkedTask.current = linkedTaskId;
    const matched = items.find(t => t.id === linkedTaskId);
    if (matched?.status === 'completed' && matched.run_id != null) setRun(matched.run_id);
    else setLogs(linkedTaskId);
  }, [linkedTaskId, query.data, items]);

  async function cancelTask(taskId: number) {
    setBusyId(taskId);
    setError('');
    try {
      await api.cancelStudyBacktestTask(id, taskId);
      setRefresh(n => n + 1);
      notify(`已发送取消请求 #${taskId}`);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusyId(undefined);
    }
  }

  async function retryTask(t: BacktestTaskRecord) {
    setBusyId(t.id);
    setError('');
    try {
      const created = await api.submitStudyBacktestTask(id, {
        strategy_id: t.strategy_id,
        strategy_build_id: t.strategy_build_id,
        name: t.name ?? undefined,
        request: t.request,
      });
      setTab('queued');
      setPage(0);
      setRefresh(n => n + 1);
      notify(`已重新提交回测任务 #${created.id}`, 'green');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusyId(undefined);
    }
  }

  const showSegCol = segment === undefined;
  return (
    <section className="view" aria-label="回测任务">
      <div className="toolbar">
        <div className="filter-list" role="tablist" aria-label="任务状态">
          {tabs.map(({ key, title }) => (
            <button
              type="button"
              key={key}
              role="tab"
              aria-selected={tab === key}
              className={`filter ${tab === key ? 'selected' : ''}`}
              onClick={() => { setTab(key); setPage(0); }}
            >
              {title}
              <span className="mono muted">{counts?.[key] ?? '—'}</span>
            </button>
          ))}
        </div>
        <div className="toolbar-actions study-tools">
          <select
            id="bt-jobs-segment"
            name="segment_seq"
            className="work-select"
            aria-label="样本段"
            value={segment ?? ''}
            onChange={e => { setSegment(+e.target.value || undefined); setPage(0); }}
          >
            <option value="">全部已解锁阶段</option>
            {study.segments.filter(s => s.seq <= current).map(s => (
              <option key={s.seq} value={s.seq}>{s.name}</option>
            ))}
          </select>
          <div className="backtest-search">
            <input
              id="bt-jobs-search"
              name="q"
              type="search"
              aria-label="搜索回测任务"
              placeholder="搜索任务名 / 策略"
              value={search}
              onChange={e => setSearch(e.target.value)}
            />
            {search && (
              <button type="button" className="icon-button" aria-label="清空搜索" onClick={() => setSearch('')}>×</button>
            )}
          </div>
          {canSubmit && (
            <button type="button" className="button primary" onClick={() => setCreating(true)}>发起回测</button>
          )}
        </div>
      </div>

      <ErrorText message={query.error} retry={query.retry} />
      <ErrorText message={error} />

      <div className="surface table-scroll">
        <table className="data-table compact backtest-table">
          <thead>
            <tr>
              <th>ID</th>
              <th>任务名称</th>
              {showSegCol && <th>样本段</th>}
              <th>状态</th>
              <th>进度与阶段</th>
              <th className="numeric">提交 / 耗时</th>
              <th className="row-action numeric">操作</th>
            </tr>
          </thead>
          <tbody>
            {items.map(t => {
              const seg = study.segments.find(s => s.seq === t.segment_seq)?.name ?? '—';
              const sub = taskSubtitle(t);
              const done = t.progress_done ?? 0;
              const total = t.progress_total ?? 0;
              const pct = t.status === 'completed' ? 100 : total > 0 ? Math.min(100, Math.round((done / total) * 100)) : 0;
              const secs = elapsedSecs(t);
              const stageText = t.wait_reason
                ? waitReasonLabel(t.wait_reason)
                : label(t.stage, t.status === 'queued' ? '排队等待' : statuses[t.status]);
              const tone = t.status === 'failed' ? 'red'
                : t.status === 'running' || t.status === 'completed' ? 'green'
                : 'muted';
              return (
                <tr key={t.id}>
                  <td className="mono nowrap">
                    <AppLink className="text-button blue" href={'/tasks/' + t.id}>#{t.id}</AppLink>
                  </td>
                  <td className="backtest-name" title={`${t.name || t.strategy_name}\n${t.strategy_name} v${t.build_seq}`}>
                    <div className="strong truncate">{t.name || t.strategy_name}</div>
                    {sub && <div className="muted backtest-sub truncate">{sub}</div>}
                  </td>
                  {showSegCol && <td className="muted nowrap">{seg}</td>}
                  <td>
                    <span className={`job-state ${tone}`}>
                      {t.status === 'running' && <span className="dot live" aria-hidden="true" />}
                      {statuses[t.status]}
                    </span>
                  </td>
                  <td>
                    {t.status === 'failed' && t.error_message ? (
                      <div className="red backtest-error truncate" title={t.error_message}>{t.error_message}</div>
                    ) : (
                      <div className="seed-progress-cell">
                        <div className="seed-progress-track">
                          <div
                            className={`seed-progress-fill ${t.status === 'completed' ? 'green' : ''}`}
                            style={{ width: `${t.status === 'queued' ? 4 : pct}%` }}
                          />
                        </div>
                        <span className="mono muted nowrap">
                          {stageText}
                          {total > 0 && t.status !== 'queued' ? ` · ${fmtInt.format(done)}/${fmtInt.format(total)}` : ''}
                        </span>
                      </div>
                    )}
                  </td>
                  <td className="numeric mono muted nowrap">
                    <div>{dateLabel(t.created_at)}</div>
                    <div className="backtest-sub">{secs != null ? durationLabel(secs) : '—'}</div>
                  </td>
                  <td className="row-action numeric">
                    <div className="inline-actions">
                      {t.status === 'completed' && t.run_id != null && (
                        <button type="button" className="text-button blue" onClick={() => setRun(t.run_id!)}>查看结果</button>
                      )}
                      {(t.status === 'failed' || t.status === 'cancelled') && canSubmit && (
                        <button
                          type="button"
                          className="text-button blue"
                          disabled={busyId === t.id}
                          onClick={() => void retryTask(t)}
                        >
                          重试
                        </button>
                      )}
                      <button type="button" className="text-button muted" onClick={() => setLogs(t.id)}>日志</button>
                      {isActive(t) && (
                        <button
                          type="button"
                          className="text-button muted"
                          disabled={busyId === t.id}
                          onClick={() => void cancelTask(t.id)}
                        >
                          取消
                        </button>
                      )}
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {!items.length && (
          <Empty>{query.loading ? '正在加载回测任务…' : '当前状态下暂无回测任务'}</Empty>
        )}
      </div>

      {query.data && (
        <div className="toolbar">
          <span className="muted mono">共 {fmtInt.format(query.data.total)} 条任务</span>
          <Pagination page={page} onChange={setPage} hasNext={offset + pageSize < query.data.total} />
        </div>
      )}

      {creating && canSubmit && (
        <NewBacktestModal
          study={study}
          openLibrary={openLibrary}
          onClose={() => setCreating(false)}
          onSubmitted={() => {
            setCreating(false);
            setTab('queued');
            setPage(0);
            setRefresh(n => n + 1);
            notify('已提交回测任务', 'green');
          }}
        />
      )}
      {run != null && (
        <BacktestDrawer studyId={id} run={run} close={() => setRun(undefined)} />
      )}
      {logs != null && (
        <Logs id={id} task={logs} live={items.some(t => t.id === logs && isActive(t))} close={() => setLogs(undefined)} />
      )}
    </section>
  );
}
