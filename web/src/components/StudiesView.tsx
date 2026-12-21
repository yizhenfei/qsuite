import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { MarketDomain, StudyPage } from '../api/types';
import type { StudyFilter } from '../routes';
import { dateLabel, Empty, ErrorText, Pagination, useQuery } from './ui';
import { currentStep } from './study';
import { barIntervalLabel, cryptoInstrumentLabel } from './crypto';
import NewStudyModal from './NewStudyModal';

const labels = { active: '进行中', completed: '已完成', voided: '已作废', all: '全部' };
const tones = { active: 'blue', completed: 'green', voided: 'muted' };
const pageSize = 50;

export default function StudiesView({ market, status, onStatusChange, onOpen }: {
  market: MarketDomain;
  status: StudyFilter;
  onStatusChange: (status: StudyFilter) => void;
  onOpen: (id: number) => void;
}) {
  const isCrypto = market === 'crypto';
  const [creating, setCreating] = useState(false);
  const [search, setSearch] = useState('');
  const [q, setQuery] = useState('');
  const [universe, setUniverse] = useState('');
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
    status: status === 'all' ? undefined : status, q: q || undefined,
    universe: universe || undefined, limit: pageSize, offset,
  }, signal), [market, status, q, universe, offset]);
  const { data, error, retry, loading } = useQuery(read);
  useEffect(() => {
    if (!data) return;
    setMetadata({ status_counts: data.status_counts, universes: data.universes });
    if (page && offset >= data.total) setPage(Math.max(0, Math.ceil(data.total / pageSize) - 1));
  }, [data, page, offset]);
  const counts = (data ?? metadata)?.status_counts;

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
        <input aria-label="搜索课题名称或 ID" placeholder="搜索课题名称或 ID" value={search} onChange={(e) => setSearch(e.target.value)} />
        <select aria-label={isCrypto ? '交易标的' : '股票池'} value={universe} onChange={(e) => { setUniverse(e.target.value); setPage(0); }}>
          <option value="">{isCrypto ? '全部标的' : '全部股票池'}</option>
          {(data ?? metadata)?.universes.map((u) => <option key={u} value={u}>{isCrypto ? cryptoInstrumentLabel(u) : u}</option>)}
        </select>
        <button className="button primary" onClick={() => setCreating(true)}>新建课题</button>
      </div>
    </div>
    <ErrorText message={error} retry={retry} />
    <div className="surface table-scroll" aria-busy={loading}>
      <table className="data-table study-table">
        {isCrypto ? <thead><tr><th>ID</th><th>课题名称</th><th>交易标的</th><th>K 线周期</th><th>手续费率</th><th>状态</th><th>当前步骤</th>
          <th className="numeric">已采纳因子</th><th>更新时间</th></tr></thead>
          : <thead><tr><th>ID</th><th>课题名称</th><th>股票池</th><th>状态</th><th>当前步骤</th>
          <th className="numeric">公式因子</th><th>更新时间</th></tr></thead>}
        <tbody>
          {!data?.items.length && <tr><td colSpan={isCrypto ? 9 : 7}><Empty>
            {loading ? '正在加载课题…' : error ? '课题列表暂不可用' : '暂无匹配的课题'}
          </Empty></td></tr>}
          {data?.items.map(({ study, evaluated_expr_count, accepted_expr_count }) =>
            <tr key={study.id} className="clickable-row" onClick={() => onOpen(study.id)}>
              <td className="mono muted">#{study.id}</td>
              <td><button className="text-button truncate" title={study.name}>{study.name}</button></td>
              {isCrypto ? <>
                <td className="nowrap">{cryptoInstrumentLabel(study.universe)}</td>
                <td className="nowrap">{barIntervalLabel(study.bar_interval)}</td>
                <td className="mono nowrap">{study.fee_bps ?? 5} bps</td>
              </> : <td className="mono">{study.universe}</td>}
              <td><span className="icon-label nowrap"><span className={'dot ' + tones[study.status]} />{labels[study.status]}</span></td>
              <td>{currentStep(study)}</td>
              <td className="numeric mono" title={`已评测 ${evaluated_expr_count} · 已采纳 ${accepted_expr_count}`}>{isCrypto ? accepted_expr_count : evaluated_expr_count}</td>
              <td className="mono muted nowrap">{dateLabel(study.updated_at)}</td>
            </tr>)}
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
