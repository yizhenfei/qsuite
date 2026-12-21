import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { FactorSortOrder, MarketDomain, StudyPage, StudyRecord, StudySortField } from '../api/types';
import type { StudyFilter } from '../routes';
import { dateLabel, Empty, ErrorText, Pagination, useQuery } from './ui';
import { currentStepParts } from './study';
import { barIntervalLabel, cryptoInstrumentLabel } from './crypto';
import { useStudyLabels } from './studyLabels';
import NewStudyModal from './NewStudyModal';

const labels = { active: '进行中', completed: '已完成', voided: '已作废', all: '全部' };
const tones = { active: 'blue', completed: 'green', voided: 'muted' };
const pageSize = 50;

function SortHeader({ label, field, sort, order, onSort }: {
  label: string;
  field: StudySortField;
  sort: StudySortField;
  order: FactorSortOrder;
  onSort: (field: StudySortField) => void;
}) {
  const active = sort === field;
  const indicator = active ? (order === 'desc' ? '↓' : '↑') : '↕';
  return (
    <button
      type="button"
      className={active ? 'sort-header active' : 'sort-header'}
      onClick={() => onSort(field)}
    >
      {label}<span className="sort-indicator" aria-hidden="true">{indicator}</span>
    </button>
  );
}

export default function StudiesView({ market, status, onStatusChange, onOpen }: {
  market: MarketDomain;
  status: StudyFilter;
  onStatusChange: (status: StudyFilter) => void;
  onOpen: (id: number) => void;
}) {
  const isCrypto = market === 'crypto';
  const showStatusCol = status === 'all';
  const studyLabels = useStudyLabels();
  const [creating, setCreating] = useState(false);
  const [search, setSearch] = useState('');
  const [q, setQuery] = useState('');
  const [universe, setUniverse] = useState('');
  const [sort, setSort] = useState<StudySortField>('updated_at');
  const [order, setOrder] = useState<FactorSortOrder>('desc');
  const [page, setPage] = useState(0);
  const [metadata, setMetadata] = useState<Pick<StudyPage, 'status_counts' | 'universes'>>();
  useEffect(() => {
    const timer = window.setTimeout(() => {
      setQuery(search.trim());
      setPage(0);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [search]);
  useEffect(() => { setPage(0); setUniverse(''); }, [status, market]);
  const offset = page * pageSize;
  const read = useCallback((signal: AbortSignal) => api.studies({
    market,
    status: status === 'all' ? undefined : status,
    q: q || undefined,
    universe: universe || undefined,
    sort,
    order,
    limit: pageSize,
    offset,
  }, signal), [market, status, q, universe, sort, order, offset]);
  const { data, error, retry, loading } = useQuery(read);
  useEffect(() => {
    if (!data) return;
    setMetadata({ status_counts: data.status_counts, universes: data.universes });
    if (page && offset >= data.total) setPage(Math.max(0, Math.ceil(data.total / pageSize) - 1));
  }, [data, page, offset]);
  const counts = (data ?? metadata)?.status_counts;
  const hasFilters = Boolean(q || universe);
  const colSpan = (isCrypto ? 8 : 6) + (showStatusCol ? 1 : 0);

  function toggleSort(field: StudySortField) {
    if (sort === field) {
      setOrder((current) => (current === 'desc' ? 'asc' : 'desc'));
    } else {
      setSort(field);
      setOrder('desc');
    }
    setPage(0);
  }

  function clearFilters() {
    setSearch('');
    setQuery('');
    setUniverse('');
    setPage(0);
  }

  function studySubtitle(study: StudyRecord) {
    const desc = study.description.trim();
    if (desc) return desc;
    if (isCrypto) return `成交价 ${studyLabels.exec_price(study.exec_price)}`;
    return `基准 ${studyLabels.benchmark(study.benchmark)} · ${studyLabels.neutralize(study.neutralize)} · ${studyLabels.exec_price(study.exec_price)}`;
  }

  return <section className="view" aria-label="研究课题">
    <div className="toolbar">
      <div className="filter-list" role="group" aria-label="课题状态">
        {(Object.keys(labels) as StudyFilter[]).map((key) =>
          <button key={key} className={status === key ? 'filter selected' : 'filter'} aria-pressed={status === key}
            onClick={() => onStatusChange(key)}>
            {labels[key]}<span className="mono muted">{counts?.[key === 'all' ? 'total' : key] ?? '—'}</span>
          </button>)}
      </div>
      <div className="toolbar-actions study-tools">
        <div className="study-search">
          <input
            id="study-search"
            name="q"
            type="search"
            autoComplete="off"
            aria-label="搜索课题名称、说明或 ID"
            placeholder="搜索名称、说明或 ID"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          {search && (
            <button
              type="button"
              className="icon-button"
              aria-label="清空搜索"
              onClick={() => { setSearch(''); setQuery(''); setPage(0); }}
            >
              ×
            </button>
          )}
        </div>
        <select
          id="study-universe"
          name="universe"
          aria-label={isCrypto ? '交易标的' : '股票池'}
          value={universe}
          onChange={(e) => { setUniverse(e.target.value); setPage(0); }}
        >
          <option value="">{isCrypto ? '全部标的' : '全部股票池'}</option>
          {(data ?? metadata)?.universes.map((u) => (
            <option key={u} value={u}>{isCrypto ? cryptoInstrumentLabel(u) : studyLabels.universe(u)}</option>
          ))}
        </select>
        <button className="button primary" onClick={() => setCreating(true)}>新建课题</button>
      </div>
    </div>
    <ErrorText message={error} retry={retry} />
    <div className="surface table-scroll" aria-busy={loading}>
      <table className="data-table study-table">
        <thead>
          <tr>
            <th className="study-col-id"><SortHeader label="ID" field="id" sort={sort} order={order} onSort={toggleSort} /></th>
            <th className="study-col-name">课题名称</th>
            {isCrypto ? <>
              <th>交易标的</th>
              <th>K 线周期</th>
              <th>手续费率</th>
            </> : <th>股票池</th>}
            {showStatusCol && <th>状态</th>}
            <th>当前步骤</th>
            <th className="numeric"><SortHeader label="因子 (采纳/评测)" field="factors" sort={sort} order={order} onSort={toggleSort} /></th>
            <th className="numeric"><SortHeader label="更新时间" field="updated_at" sort={sort} order={order} onSort={toggleSort} /></th>
          </tr>
        </thead>
        <tbody>
          {!data?.items.length && <tr><td colSpan={colSpan}><Empty>
            {loading ? '正在加载课题…' : error ? '课题列表暂不可用' : hasFilters ? (
              <div className="study-empty">
                <span>暂无匹配的课题</span>
                <button type="button" className="button" onClick={clearFilters}>清空筛选条件</button>
              </div>
            ) : (
              <div className="study-empty">
                <span>暂无{status === 'all' ? '' : labels[status] + '的'}课题</span>
                {(status === 'active' || status === 'all') && (
                  <button type="button" className="button primary" onClick={() => setCreating(true)}>新建课题</button>
                )}
              </div>
            )}
          </Empty></td></tr>}
          {data?.items.map(({ study, evaluated_expr_count, accepted_expr_count }) => {
            const sub = studySubtitle(study);
            const step = currentStepParts(study);
            const isZeroFactors = accepted_expr_count === 0 && evaluated_expr_count === 0;
            return (
              <tr key={study.id} className="clickable-row" onClick={() => onOpen(study.id)}>
                <td className="mono muted">#{study.id}</td>
                <td className="study-col-name">
                  <div className="study-name-cell">
                    <div className="study-title-row">
                      <button type="button" className="text-button study-title" title={study.name}>{study.name}</button>
                      {study.is_default && <span className="study-default-label" title="当前市场默认课题">默认</span>}
                    </div>
                    <div className="study-sub" title={sub}>{sub}</div>
                  </div>
                </td>
                {isCrypto ? <>
                  <td className="nowrap" title={study.universe}>{cryptoInstrumentLabel(study.universe)}</td>
                  <td className="nowrap">{barIntervalLabel(study.bar_interval)}</td>
                  <td className="mono nowrap">{study.fee_bps ?? 5} bps</td>
                </> : <td className="nowrap" title={study.universe}>{studyLabels.universe(study.universe)}</td>}
                {showStatusCol && <td><span className="icon-label nowrap"><span className={'dot ' + tones[study.status]} />{labels[study.status]}</span></td>}
                <td className="nowrap">
                  {step.closed ? <span className="muted">{step.closed}</span> : <>
                    <span>{step.segment}</span>
                    {step.phases && <span className="study-step-phases"> · {step.phases}</span>}
                  </>}
                </td>
                <td className="numeric mono" title={`已采纳 ${accepted_expr_count} · 已评测 ${evaluated_expr_count}`}>
                  <span className={isZeroFactors ? 'study-factor-ratio zero' : 'study-factor-ratio'}>
                    <span className="accepted">{accepted_expr_count}</span>
                    <span className="sep">/</span>
                    <span className="total">{evaluated_expr_count}</span>
                  </span>
                </td>
                <td className="numeric mono muted nowrap">{dateLabel(study.updated_at)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
    {data && <div className="toolbar">
      <span className="mono muted">{data.items.length ? `${offset + 1}–${offset + data.items.length} / ` : ''}共 {data.total} 项</span>
      <Pagination page={page} hasNext={offset + pageSize < data.total} onChange={setPage} />
    </div>}
    {creating && <NewStudyModal market={market} onClose={() => setCreating(false)} onCreated={onOpen} />}
  </section>;
}
