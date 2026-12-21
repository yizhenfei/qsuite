import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { FactorPage, FactorQuery, FactorSort, FactorSortOrder, FactorStatus, StudyRecord } from '../api/types';
import FactorDrawer, { FactorKindPill, FactorState, factorName, factorSources, factorStatuses,
  irTone, metric, percent, returnTone } from './FactorDrawer';
import { Empty, ErrorText, Pagination, dateLabel, useQuery } from './ui';
import type { Notify } from './ui';
import { phaseSeq } from './study';
import { parseTsEval } from './crypto';

const pageSize = 50;
const statusFilters: (FactorStatus | 'total')[] = ['total', 'accepted', 'evaluated', 'draft', 'rejected'];
const columns: { label: string; numeric?: boolean; sort?: FactorSort; defaultOrder?: FactorSortOrder }[] = [
  { label: 'ID', numeric: true, sort: 'id', defaultOrder: 'asc' },
  { label: '因子名称 / 描述' },
  { label: '类型' },
  { label: '状态' },
  { label: '股票池' },
  { label: 'IR', numeric: true, sort: 'ir', defaultOrder: 'desc' },
  { label: 'Fitness', numeric: true, sort: 'fitness', defaultOrder: 'desc' },
  { label: 'RankIC IR', numeric: true, sort: 'rank_ic_ir', defaultOrder: 'desc' },
  { label: '年化超额', numeric: true, sort: 'ann_excess_return', defaultOrder: 'desc' },
  { label: '最大回撤', numeric: true, sort: 'max_drawdown', defaultOrder: 'desc' },
  { label: '双边换手', numeric: true, sort: 'two_sided_turnover', defaultOrder: 'desc' },
  { label: '来源' },
  { label: '更新时间', sort: 'updated_at', defaultOrder: 'desc' },
];
const cryptoColumns: typeof columns = [
  { label: 'ID', numeric: true, sort: 'id', defaultOrder: 'asc' },
  { label: '因子名称 / 描述' },
  { label: '类型' },
  { label: '状态' },
  { label: '扣费净夏普', numeric: true, sort: 'ir', defaultOrder: 'desc' },
  { label: '索提诺', numeric: true },
  { label: '获利因子', numeric: true },
  { label: '最大回撤', numeric: true, sort: 'max_drawdown', defaultOrder: 'desc' },
  { label: '日均换手', numeric: true, sort: 'two_sided_turnover', defaultOrder: 'desc' },
  { label: '换手边际 (bps)', numeric: true },
  { label: '跨段正收益比', numeric: true },
  { label: '来源' },
  { label: '更新时间', sort: 'updated_at', defaultOrder: 'desc' },
];

type Filters = FactorQuery & { sort: FactorSort; order: FactorSortOrder; offset: number };

export default function FactorsView({ study, onMutated, onSeed, refreshKey = 0, statusTab, onStatusTabChange, notify }: {
  study: StudyRecord;
  onMutated?: () => void;
  onSeed?: () => void;
  refreshKey?: number;
  statusTab?: FactorStatus;
  onStatusTabChange: (status?: FactorStatus) => void;
  notify: Notify;
}) {
  const [filters, setFilters] = useState<Filters>({
    segment_seq: phaseSeq(study, 'factor_mining') ?? study.current_segment_seq,
    status: statusTab,
    sort: 'fitness',
    order: 'desc',
    offset: 0,
  });

  useEffect(() => {
    setFilters((current) => (current.status === statusTab ? current : { ...current, status: statusTab, offset: 0 }));
  }, [statusTab]);
  const [search, setSearch] = useState('');
  const [selected, setSelected] = useState<number>();
  const [revision, setRevision] = useState(0);
  const [metadata, setMetadata] = useState<Pick<FactorPage, 'status_counts'>>();
  const page = filters.offset / pageSize;
  const readFactors = useCallback(
    (signal: AbortSignal) => api.factors({
      ...filters,
      kinds: filters.kind ? undefined : 'expr,gru',
      study_id: study.id,
      limit: pageSize,
    }, signal),
    [filters, study.id, study.current_segment_seq],
  );
  const { data, error, loading, retry } = useQuery(readFactors, { refresh: revision + refreshKey });

  function changeFilters(changes: FactorQuery) {
    setFilters((current) => ({ ...current, ...changes, offset: 0 }));
  }

  function toggleSort(sort: FactorSort, defaultOrder: FactorSortOrder) {
    setFilters((current) => ({
      ...current,
      sort,
      order: current.sort === sort ? (current.order === 'desc' ? 'asc' : 'desc') : defaultOrder,
      offset: 0,
    }));
  }

  useEffect(() => {
    const q = search.trim() || undefined;
    const timer = window.setTimeout(() => setFilters((current) =>
      current.q === q ? current : { ...current, q, offset: 0 }), 250);
    return () => window.clearTimeout(timer);
  }, [search]);

  useEffect(() => {
    if (!data) return;
    setMetadata({ status_counts: data.status_counts });
    const lastOffset = Math.max(0, Math.ceil(data.total / pageSize) - 1) * pageSize;
    if (filters.offset > lastOffset) setFilters((current) => ({ ...current, offset: lastOffset }));
  }, [data, filters.offset]);

  const counts = (data ?? metadata)?.status_counts;
  const unlocked = study.segments.filter((s) => s.seq <= study.current_segment_seq);
  const canEditStatus = study.status === 'active' && study.phases.some((p) =>
    p.phase_kind === 'factor_mining' && p.segment_seq === study.current_segment_seq);
  const isCrypto = study.market === 'crypto';
  const compare = filters.segment_seq === undefined;
  const visibleColumns: typeof columns = compare ? [columns[0], columns[1], columns[2], columns[3],
    ...unlocked.flatMap((s) => isCrypto
      ? [{ label: s.name + ' 净夏普', numeric: true }, { label: s.name + ' 年化净收益', numeric: true }]
      : [{ label: s.name + ' IR', numeric: true }, { label: s.name + ' 年化超额', numeric: true }]),
  ] : (isCrypto ? cryptoColumns : columns);
  const items = data?.items ?? [];
  function changePage(next: number) {
    setFilters((current) => ({ ...current, offset: next * pageSize }));
  }

  return (
    <section className="view" aria-label="因子库">
      <div className="toolbar">
        <div className="filter-list" role="group" aria-label="因子状态筛选">
          {statusFilters.map((key) => {
            const status = key === 'total' ? undefined : key;
            const label = status ? factorStatuses[status].label : '全部';
            return (
              <button type="button" key={key} className={`filter ${filters.status === status ? 'selected' : ''}`}
                aria-pressed={filters.status === status} onClick={() => onStatusTabChange(status)}>
                {label}<span className="mono muted">{counts?.[key] ?? '—'}</span>
              </button>
            );
          })}
        </div>
        <div className="toolbar-actions">
          <span className="muted" aria-live="polite">符合条件 <span className="mono">{data?.total ?? '—'}</span> 项</span>
          {onSeed && (
            <button type="button" className="button primary" onClick={onSeed}>同步全局因子</button>
          )}
        </div>
      </div>

      <div className="surface factor-filters">
        <div className="factor-search">
          <input aria-label="搜索因子" placeholder="搜索 ID、名称、描述、模型或表达式" value={search}
            onChange={(event) => setSearch(event.target.value)} />
          {search && <button type="button" className="icon-button" aria-label="清除搜索" title="清除搜索"
            onClick={() => { setSearch(''); changeFilters({ q: undefined }); }}>×</button>}
        </div>
        <select aria-label="因子类型" value={filters.kind ?? ''} onChange={event =>
          changeFilters({ kind: (event.target.value as FactorQuery['kind']) || undefined })}>
          <option value="">全部类型</option><option value="expr">公式 EXPR</option><option value="gru">神经 GRU</option>
        </select>
        <select aria-label="样本段" value={filters.segment_seq ?? 'compare'}
          onChange={(event) => changeFilters({ segment_seq: event.target.value === 'compare' ? undefined : Number(event.target.value) })}>
          {unlocked.map((s) => <option key={s.seq} value={s.seq}>{s.name}</option>)}
          {unlocked.length > 1 && <option value="compare">跨段对比</option>}
        </select>
        <select aria-label="来源" value={filters.source ?? ''} onChange={(event) =>
          changeFilters({ source: (event.target.value as FactorQuery['source']) || undefined })}>
          <option value="">全部来源</option><option value="llm">LLM 挖掘</option><option value="gru">GRU 挖掘</option><option value="manual">人工</option>
        </select>
      </div>

      <ErrorText message={error && `因子列表 · ${error}`} retry={retry} />
      <div className="surface table-scroll" aria-busy={loading}>
        <table className="data-table factor-table" aria-label="因子列表">
          <thead><tr>{visibleColumns.map((col, index) => {
            const active = col.sort === filters.sort;
            const ariaSort = col.sort
              ? (active ? (filters.order === 'asc' ? 'ascending' : 'descending') : 'none')
              : undefined;
            return (
              <th key={index} scope="col" className={col.numeric ? 'numeric' : undefined} aria-sort={ariaSort}>
                {col.sort ? (
                  <button type="button" className={`sort-header ${active ? 'active' : ''}`}
                    onClick={() => toggleSort(col.sort!, col.defaultOrder ?? 'desc')}>
                    <span>{col.label}</span>
                    <span className="sort-indicator mono" aria-hidden="true">
                      {active ? (filters.order === 'asc' ? '↑' : '↓') : '↕'}
                    </span>
                  </button>
                ) : col.label}
              </th>
            );
          })}</tr></thead>
          <tbody>
            {!items.length && <tr><td colSpan={visibleColumns.length}><Empty>
              {loading ? '正在加载因子…' : error ? '因子列表暂不可用' : '暂无匹配的因子'}
            </Empty></td></tr>}
            {items.map(({ factor, eval: evaluation, segment_evals }) => (
              <tr key={factor.id} className={`clickable-row ${selected === factor.id ? 'factor-row-selected' : ''}`}
                onClick={() => setSelected(factor.id)}>
                <td className="numeric mono muted">#{factor.id}</td>
                <td className="factor-name">
                  <button type="button" className="text-button mono" aria-label={`查看因子 #${factor.id} ${factorName(factor.name)}`}
                    onClick={(event) => { event.stopPropagation(); setSelected(factor.id); }}>{factorName(factor.name)}</button>
                  {factor.description && <div className="muted truncate" title={factor.description}>{factor.description}</div>}
                </td>
                <td><FactorKindPill kind={factor.kind} /></td>
                <td><FactorState status={factor.status} /></td>
                {compare ? unlocked.flatMap((s) => {
                  const result = segment_evals?.find((entry) => entry.segment_seq === s.seq)?.eval;
                  return [
                    <td key={s.seq + '-ir'} className={'numeric mono ' + irTone(result?.ir)}>{metric(result?.ir)}</td>,
                    <td key={s.seq + '-return'} className={'numeric mono ' + returnTone(result?.ann_excess_return)}>
                      {percent(result?.ann_excess_return)}
                    </td>,
                  ];
                }) : isCrypto ? (() => {
                  const ts = parseTsEval(evaluation)?.metrics;
                  return <>
                    <td className={`numeric mono ${irTone(ts?.net_sharpe ?? evaluation?.ir)}`}>{metric(ts?.net_sharpe ?? evaluation?.ir)}</td>
                    <td className="numeric mono">{metric(ts?.net_sortino)}</td>
                    <td className="numeric mono">{metric(ts?.profit_factor)}</td>
                    <td className={`numeric mono ${evaluation?.max_drawdown != null ? 'red' : 'muted'}`}>{percent(ts?.max_drawdown ?? evaluation?.max_drawdown)}</td>
                    <td className="numeric mono">{percent(ts?.daily_turnover ?? evaluation?.one_sided_turnover)}</td>
                    <td className="numeric mono">{metric(ts?.net_bps_per_turnover ?? evaluation?.margin_bps, 1)}</td>
                    <td className="numeric mono">{percent(ts?.positive_subperiod_ratio ?? evaluation?.win_days_ratio)}</td>
                    {factor.source === 'llm' && factor.source_model
                      ? <td className="mono muted nowrap" title={`LLM 挖掘 · ${factor.source_model}`}>{factor.source_model}</td>
                      : <td className="muted nowrap">{factorSources[factor.source]}</td>}
                    <td className="mono muted nowrap"><time dateTime={factor.updated_at} title={factor.updated_at}>
                      {dateLabel(factor.updated_at)}
                    </time></td>
                  </>;
                })() : <>
                  <td className="mono nowrap">{evaluation?.universe ?? '—'}</td>
                  <td className={`numeric mono ${irTone(evaluation?.ir)}`}>{metric(evaluation?.ir)}</td>
                  <td className="numeric mono">{metric(evaluation?.fitness)}</td>
                  <td className="numeric mono">{metric(evaluation?.rank_ic_ir)}</td>
                  <td className={`numeric mono ${returnTone(evaluation?.ann_excess_return)}`}>{percent(evaluation?.ann_excess_return)}</td>
                  <td className={`numeric mono ${evaluation?.max_drawdown != null ? 'red' : 'muted'}`}>{percent(evaluation?.max_drawdown)}</td>
                  <td className="numeric mono">{percent(evaluation?.two_sided_turnover)}</td>
                  {factor.source === 'llm' && factor.source_model
                    ? <td className="mono muted nowrap" title={`LLM 挖掘 · ${factor.source_model}`}>{factor.source_model}</td>
                    : <td className="muted nowrap">{factorSources[factor.source]}</td>}
                  <td className="mono muted nowrap"><time dateTime={factor.updated_at} title={factor.updated_at}>
                    {dateLabel(factor.updated_at)}
                  </time></td>
                </>}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {data && <div className="toolbar">
        <span className="muted mono">
          {items.length ? `${filters.offset + 1}–${filters.offset + items.length} / ` : ''}共 {data.total} 项
        </span>
        <Pagination page={page} hasNext={filters.offset + pageSize < data.total}
          onChange={changePage} />
      </div>}
      {selected !== undefined && <FactorDrawer studyId={study.id} canEditStatus={canEditStatus} id={selected} notify={notify} onNavigate={setSelected}
        onClose={() => setSelected(undefined)} onUpdated={() => { setRevision((value) => value + 1); onMutated?.(); }} />}
    </section>
  );
}
