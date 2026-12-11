import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { FactorPage, FactorQuery, FactorStatus } from '../api/types';
import FactorDrawer, { FactorKindPill, FactorState, factorName, factorSources, factorStatuses,
  irTone, metric, percent, returnTone } from './FactorDrawer';
import { Empty, ErrorText, Pagination, dateLabel, useQuery } from './ui';
import type { Notify } from './ui';

const pageSize = 50;
const statusFilters: (FactorStatus | 'total')[] = ['total', 'accepted', 'evaluated', 'draft', 'rejected'];
const headings = ['ID', '因子名称 / 描述', '类型', '状态', '股票池', 'IR', 'Fitness', 'RankIC IR',
  '年化超额', '最大回撤', '双边换手', '来源', '更新时间'];

export default function FactorsView({ notify }: { notify: Notify }) {
  const [filters, setFilters] = useState<FactorQuery & { offset: number }>({ sort: 'fitness', offset: 0 });
  const [search, setSearch] = useState('');
  const [selected, setSelected] = useState<number>();
  const [revision, setRevision] = useState(0);
  const [metadata, setMetadata] = useState<Pick<FactorPage, 'status_counts' | 'universes'>>();
  const readFactors = useCallback((signal: AbortSignal) =>
    api.factors({ ...filters, limit: pageSize }, signal), [filters]);
  const { data, error, loading, retry } = useQuery(readFactors, { refresh: revision });

  function changeFilters(changes: FactorQuery) {
    setFilters((current) => ({ ...current, ...changes, offset: 0 }));
  }

  useEffect(() => {
    const q = search.trim() || undefined;
    const timer = window.setTimeout(() => setFilters((current) =>
      current.q === q ? current : { ...current, q, offset: 0 }), 250);
    return () => window.clearTimeout(timer);
  }, [search]);

  useEffect(() => {
    if (!data) return;
    setMetadata({ status_counts: data.status_counts, universes: data.universes });
    const lastOffset = Math.max(0, Math.ceil(data.total / pageSize) - 1) * pageSize;
    if (filters.offset > lastOffset) setFilters((current) => ({ ...current, offset: lastOffset }));
  }, [data, filters.offset]);

  const counts = (data ?? metadata)?.status_counts;
  const universes = (data ?? metadata)?.universes ?? [];
  const items = data?.items ?? [];
  const page = filters.offset / pageSize;

  return (
    <section className="view" aria-label="因子库">
      <div className="toolbar">
        <div className="filter-list" role="group" aria-label="因子状态筛选">
          {statusFilters.map((key) => {
            const status = key === 'total' ? undefined : key;
            const label = status ? factorStatuses[status].label : '全部';
            return (
              <button type="button" key={key} className={`filter ${filters.status === status ? 'selected' : ''}`}
                aria-pressed={filters.status === status} onClick={() => changeFilters({ status })}>
                {label}<span className="mono muted">{counts?.[key] ?? '—'}</span>
              </button>
            );
          })}
        </div>
        <span className="muted" aria-live="polite">符合条件 <span className="mono">{data?.total ?? '—'}</span> 项</span>
      </div>

      <div className="surface factor-filters">
        <div className="factor-search">
          <input aria-label="搜索因子" placeholder="搜索 ID、名称、描述或表达式" value={search}
            onChange={(event) => setSearch(event.target.value)} />
          {search && <button type="button" className="icon-button" aria-label="清除搜索" title="清除搜索"
            onClick={() => { setSearch(''); changeFilters({ q: undefined }); }}>×</button>}
        </div>
        <select aria-label="因子类型" value={filters.kind ?? ''} onChange={(event) =>
          changeFilters({ kind: (event.target.value as FactorQuery['kind']) || undefined })}>
          <option value="">全部类型</option><option value="expr">公式因子</option><option value="lgbm">LGBM 合成</option>
        </select>
        <select aria-label="来源" value={filters.source ?? ''} onChange={(event) =>
          changeFilters({ source: (event.target.value as FactorQuery['source']) || undefined })}>
          <option value="">全部来源</option><option value="llm">LLM 挖掘</option><option value="manual">人工</option>
        </select>
        <select aria-label="股票池" value={filters.universe ?? ''}
          onChange={(event) => changeFilters({ universe: event.target.value || undefined })}>
          <option value="">全部股票池</option>
          {universes.map((universe) => <option key={universe} value={universe}>{universe}</option>)}
        </select>
        <select aria-label="排序" value={filters.sort}
          onChange={(event) => changeFilters({ sort: event.target.value as FactorQuery['sort'] })}>
          <option value="fitness">按 Fitness</option><option value="ir">按 IR</option>
          <option value="rank_ic_ir">按 RankIC IR</option><option value="updated_at">按更新时间</option>
          <option value="created_at">按创建时间</option><option value="id">按 ID</option>
        </select>
      </div>

      <ErrorText message={error && `因子列表 · ${error}`} retry={retry} />
      <div className="surface table-scroll" aria-busy={loading}>
        <table className="data-table factor-table" aria-label="因子列表">
          <thead><tr>{headings.map((label, index) => <th key={label} scope="col"
            className={index === 0 || (index >= 5 && index <= 10) ? 'numeric' : undefined}>{label}</th>)}</tr></thead>
          <tbody>
            {!items.length && <tr><td colSpan={headings.length}><Empty>
              {loading ? '正在加载因子…' : error ? '因子列表暂不可用' : '暂无匹配的因子'}
            </Empty></td></tr>}
            {items.map(({ factor, eval: evaluation }) => (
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
                <td className="mono nowrap">{evaluation?.universe ?? '—'}</td>
                <td className={`numeric mono ${irTone(evaluation?.ir)}`}>{metric(evaluation?.ir)}</td>
                <td className="numeric mono">{metric(evaluation?.fitness)}</td>
                <td className="numeric mono">{metric(evaluation?.rank_ic_ir)}</td>
                <td className={`numeric mono ${returnTone(evaluation?.ann_excess_return)}`}>{percent(evaluation?.ann_excess_return)}</td>
                <td className={`numeric mono ${evaluation?.max_drawdown != null ? 'red' : 'muted'}`}>{percent(evaluation?.max_drawdown)}</td>
                <td className="numeric mono">{percent(evaluation?.two_sided_turnover)}</td>
                <td className="muted nowrap">{factorSources[factor.source]}</td>
                <td className="mono muted nowrap"><time dateTime={factor.updated_at} title={factor.updated_at}>
                  {dateLabel(factor.updated_at)}
                </time></td>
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
          onChange={(next) => setFilters((current) => ({ ...current, offset: next * pageSize }))} />
      </div>}
      {selected !== undefined && <FactorDrawer id={selected} notify={notify} onNavigate={setSelected}
        onClose={() => setSelected(undefined)} onUpdated={() => setRevision((value) => value + 1)} />}
    </section>
  );
}
