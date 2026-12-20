import { useCallback, useEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import type { BacktestTaskRecord, BacktestTaskStatus, StudyRecord } from '../api/types';
import { dateLabel, Dialog, Empty, ErrorText, errorMessage, Pagination, useQuery } from './ui';
import { phaseSeq } from './study';
import { usePageSearch } from './usePageSearch';
import { metrics, display, segmentName, strategyLabel, toggleId } from './backtest';
import NewBacktestModal from './NewBacktestModal';
import BacktestDrawer from './BacktestDrawer';

const states: Record<BacktestTaskStatus, string> = {
  queued: '排队中', running: '运行中', completed: '已完成', failed: '失败', cancelled: '已取消',
};
const active = (t: BacktestTaskRecord) => t.status === 'queued' || t.status === 'running';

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

const columns = metrics.filter(m => ['年化收益', '年化超额', '夏普比率', '最大回撤', '卡玛比率', '年化双边换手', '总成交笔数'].includes(m.label));

export default function StudyBacktestsView({ study, onCompare, openLibrary }: {
  study: StudyRecord; onCompare: (ids: number[]) => void; openLibrary: () => void;
}) {
  const { id, current_segment_seq: current } = study;
  const canSubmit = study.status === 'active' && current >= (phaseSeq(study, 'strategy_backtest') ?? Infinity);
  const [segment, setSegment] = useState<number>();
  const [selected, setSelected] = useState<number[]>([]);
  const [creating, setCreating] = useState(false);
  const [run, setRun] = useState<number>();
  const linkedTaskId = Number(new URLSearchParams(location.search).get('task')) || undefined;
  const handledLinkedTask = useRef<number>();
  const [logs, setLogs] = useState<number | undefined>();
  const [error, setError] = useState('');
  const [poll, setPoll] = useState(false);
  const [refresh, setRefresh] = useState(0);
  const { q, search, setSearch, page, offset, setPage } = usePageSearch();
  const tasks = useQuery(useCallback((signal: AbortSignal) => api.studyBacktestTasks(id, { limit: 50 }, signal),
    [id]), { interval: poll ? 2500 : undefined });
  const runs = useQuery(useCallback((signal: AbortSignal) =>
    api.studyBacktests(id, { q, segment_seq: segment, offset, limit: 50 }, signal), [id, segment, q, offset]), { refresh });
  const previous = useRef<BacktestTaskRecord[]>();
  useEffect(() => {
    if (!linkedTaskId || handledLinkedTask.current === linkedTaskId || !tasks.data) return;
    handledLinkedTask.current = linkedTaskId;
    const matched = tasks.data.find(t => t.id === linkedTaskId);
    if (matched?.status === 'completed' && matched.run_id != null) {
      setRun(matched.run_id);
      setLogs(undefined);
    } else {
      setLogs(linkedTaskId);
    }
  }, [linkedTaskId, tasks.data]);
  useEffect(() => {
    const list = tasks.data;
    if (!list) return;
    setPoll(list.some(active));
    const old = previous.current;
    if (old && list.some(t => t.status === 'completed' && !old.some(p => p.id === t.id && p.status === 'completed'))) {
      setRefresh(n => n + 1);
    }
    previous.current = list;
  }, [tasks.data]);

  const visible = tasks.data?.filter(t => !segment || t.segment_seq === segment) ?? [];
  const strip = [...visible.filter(active), ...visible.filter(t => t.status === 'failed' || t.status === 'cancelled').slice(0, 3)];
  return <section className="view">
    <div className="toolbar">
      <select className="work-select" aria-label="样本段" value={segment ?? ''}
        onChange={e => { setSegment(+e.target.value || undefined); setPage(0); }}>
        <option value="">全部已解锁阶段</option>
        {study.segments.filter(s => s.seq <= current).map(s => <option key={s.seq} value={s.seq}>{s.name}</option>)}
      </select>
      <div className="toolbar-actions study-tools">
        <input placeholder="搜索回测名称或策略" value={search} onChange={e => setSearch(e.target.value)} />
        <button className="button" disabled={selected.length < 2 || selected.length > 4}
          onClick={() => onCompare(selected)}>对比所选 ({selected.length})</button>
        {canSubmit && <button className="button primary" onClick={() => setCreating(true)}>发起回测</button>}
      </div>
    </div>
    <ErrorText message={tasks.error} retry={tasks.retry} />
    <ErrorText message={error} />
    {!!strip.length && <div className="surface factor-card view">
      {strip.map(t => <div className="toolbar" key={t.id}>
        <span className="truncate" title={t.error_message ?? undefined}><a className="text-button" onClick={e => e.stopPropagation()} href={'/tasks/' + t.id}>#{t.id}</a>　{t.name || t.strategy_name}　{states[t.status]}　{t.error_message}</span>
        <div className="toolbar-actions">
          <button className="text-button" onClick={() => setLogs(t.id)}>查看日志</button>
          {active(t) && <button className="text-button muted" onClick={async () => {
            setError('');
            try { await api.cancelStudyBacktestTask(id, t.id); tasks.retry(); }
            catch (cause) { setError(errorMessage(cause)); }
          }}>取消</button>}
        </div>
      </div>)}
    </div>}
    <ErrorText message={runs.error} retry={runs.retry} />
    <div className="surface table-scroll">
      <table className="data-table compact">
        <thead><tr><th /><th>ID</th><th>回测名称 / 策略</th><th>样本段</th>
          {columns.map(m => <th className="numeric" key={m.label}>{m.short ?? m.label}</th>)}<th>创建时间</th><th /></tr></thead>
        <tbody>{runs.data?.items.map(r => <tr key={r.id} className="clickable-row" onClick={() => setRun(r.id)}>
          <td onClick={e => e.stopPropagation()}><input type="checkbox" aria-label={'选择回测 #' + r.id}
            checked={selected.includes(r.id)} disabled={selected.length >= 4 && !selected.includes(r.id)}
            onChange={() => setSelected(toggleId(selected, r.id))} /></td>
          <td className="mono muted">#{r.id}</td>
          <td><button className="text-button">{r.name && r.name !== r.strategy_name ? r.name : strategyLabel(r)}</button>
            {r.name && r.name !== r.strategy_name && <div className="muted">{strategyLabel(r)}</div>}
            <div>{r.factor_bindings?.map(b => <span key={b.slot} className="work-pill mono">{b.slot}→#{b.factor_id}</span>)}</div></td>
          <td>{segmentName(study, r)}</td>
          {columns.map(m => <td className="numeric mono" key={m.label}>{display(r.metrics, m)}</td>)}
          <td className="muted mono">{dateLabel(r.created_at)}</td>
          <td>{study.status === 'active' && r.segment_seq === current &&
            <button className="text-button muted" onClick={async e => {
              e.stopPropagation();
              if (!window.confirm('删除回测 #' + r.id + '？')) return;
              setError('');
              try {
                await api.deleteStudyBacktest(id, r.id);
                setSelected(ids => ids.filter(i => i !== r.id));
                if (page && runs.data?.items.length === 1) setPage(page - 1);
                runs.retry();
              } catch (cause) { setError(errorMessage(cause)); }
            }}>删除</button>}</td>
        </tr>)}</tbody>
      </table>
      {runs.data && !runs.data.items.length && <Empty>暂无回测记录</Empty>}
    </div>
    {runs.data && <Pagination page={page} onChange={setPage} hasNext={offset + 50 < runs.data.total} />}
    {creating && canSubmit && <NewBacktestModal study={study} openLibrary={openLibrary} onClose={() => setCreating(false)}
      onSubmitted={() => { setCreating(false); setPage(0); setSegment(undefined); setSearch(''); tasks.retry(); runs.retry(); }} />}
    {run && <BacktestDrawer studyId={id} run={run} close={() => setRun(undefined)} />}
    {logs && <Logs id={id} task={logs} live={!!tasks.data?.some(t => t.id === logs && active(t))} close={() => setLogs(undefined)} />}
  </section>;
}
