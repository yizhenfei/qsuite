import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { BacktestCompareItem, StudyRecord } from '../api/types';
import { display, metrics, segmentName, strategyLabel, toggleId } from './backtest';
import { Empty, ErrorText, Pagination, useQuery } from './ui';
import { usePageSearch } from './usePageSearch';
import BacktestChart from './BacktestChart';

function Comparison({ study, items }: { study: StudyRecord; items: BacktestCompareItem[] }) {
  const runs = items.map(i => i.summary);
  const keys = new Set(runs.flatMap(r => Object.keys(r.params ?? {})));
  const bindings = runs.map(r => r.factor_bindings?.map(b => b.slot + '→#' + b.factor_id).sort().join('、') || '无');
  const rows = [
    { name: '样本段', values: runs.map(r => segmentName(study, r)), diff: false },
    { name: '策略与版本', values: items.map(i => strategyLabel(i.summary, i.build_seq ?? undefined)), diff: false },
    { name: '挂载因子', values: bindings, diff: new Set(bindings).size > 1 },
  ];
  for (const key of keys) {
    const values = runs.map(r => r.params?.[key]);
    if (new Set(values).size > 1) rows.push({ name: '差异参数 · ' + key, values: values.map(v => v ?? '—'), diff: true });
  }
  return <>
    <BacktestChart items={items} />
    <div className="surface table-scroll">
      <table className="data-table work-compare">
        <thead><tr><th>回测</th>{runs.map(r => <th key={r.id}>#{r.id}　{r.name || r.strategy_name}</th>)}</tr></thead>
        <tbody>
          {rows.map(row => <tr key={row.name} className={row.diff ? 'work-diff' : ''}>
            <th>{row.name}</th>{row.values.map((value, i) => <td key={i}>{value}</td>)}
          </tr>)}
          {metrics.map(m => {
            const values = runs.map(r => m.read(r.metrics));
            const scores = values.map(v => v === null || !Number.isFinite(v) ? NaN : (m.lower ? -Math.abs(v) : v));
            const finite = scores.filter(Number.isFinite);
            const hasDiff = new Set(finite).size > 1;
            const best = hasDiff ? Math.max(...finite) : NaN;
            return <tr key={m.label}><th>{m.label}</th>{runs.map((r, i) =>
              <td key={r.id} className={hasDiff && scores[i] === best ? 'mono green' : 'mono'}>{display(r.metrics, m)}</td>)}</tr>;
          })}
        </tbody>
      </table>
    </div>
  </>;
}

export default function StudyBacktestCompareView({ study, compareIds }: { study: StudyRecord; compareIds?: number[] }) {
  const { id } = study;
  const [ids, setIds] = useState(compareIds);
  const [open, setOpen] = useState(!compareIds);
  const { q, search, setSearch, offset, page, setPage } = usePageSearch(20);
  const runs = useQuery(useCallback((signal: AbortSignal) =>
    api.studyBacktests(id, { q, limit: 20, offset }, signal), [id, q, offset]));
  useEffect(() => {
    if (!ids && runs.data) {
      const latest = runs.data.items.slice(0, 2).map(r => r.id);
      setIds(latest);
      if (latest.length === 2) setOpen(false);
    }
  }, [runs.data, ids]);
  const selected = ids ?? [];
  const compare = useQuery(useCallback((signal: AbortSignal) =>
    api.compareStudyBacktests(id, ids ?? [], signal), [id, ids]), { enabled: selected.length >= 2 && selected.length <= 4 });
  const results = compare.data;

  return <section className="view">
    <div className="toolbar">
      <div className="toolbar-actions">{selected.map(n =>
        <button className="filter selected" key={n} aria-label={'移除回测 #' + n}
          onClick={() => { setIds(toggleId(selected, n)); setOpen(true); }}>#{n} ×</button>)}</div>
      <button className="button" aria-expanded={open} onClick={() => setOpen(!open)}>{open ? '收起' : '选择回测'}</button>
    </div>
    <ErrorText message={runs.error} retry={runs.retry} />
    {open && <div className="surface factor-card view">
      <input placeholder="搜索回测名称或策略" value={search} onChange={e => setSearch(e.target.value)} />
      <div className="work-options">{runs.data?.items.map(r =>
        <button key={r.id} aria-pressed={selected.includes(r.id)} disabled={selected.length >= 4 && !selected.includes(r.id)}
          onClick={() => setIds(toggleId(selected, r.id))}>
          <span>#{r.id}</span><span className="truncate">{r.name ? r.name + ' · ' : ''}{strategyLabel(r)}</span>
          <span className="muted">{segmentName(study, r)}</span>
        </button>)}</div>
      {runs.data && <Pagination page={page} onChange={setPage} hasNext={offset + 20 < runs.data.total} />}
    </div>}
    <ErrorText message={compare.error} retry={compare.retry} />
    {selected.length < 2 ? <Empty>请选择 2 至 4 条回测</Empty> : results && <Comparison study={study}
      items={selected.flatMap(n => results.filter(item => item.summary.id === n))} />}
  </section>;
}
