import { useCallback, useEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import type { FactorPage, FactorQuery, FactorSort, FactorStatus } from '../api/types';
import FactorDrawer, { FactorKindPill, FactorState, factorName, factorStatuses, irTone, metric, percent, returnTone } from './FactorDrawer';
import { Empty, ErrorText, Pagination, dateLabel, useQuery } from './ui';
import { phaseSeq } from './study';
import type { CombineViewProps } from './combine';

const statuses: (FactorStatus | 'total')[] = ['total', 'accepted', 'evaluated', 'draft', 'rejected'];
const metrics: [FactorSort, string][] = [
  ['ir', 'IR'], ['fitness', 'Fitness'], ['rank_ic_ir', 'RankIC IR'], ['ann_excess_return', '年化超额'],
  ['max_drawdown', '最大回撤'], ['two_sided_turnover', '双边换手'], ['updated_at', '更新时间'],
];

async function combineModels(filters: FactorQuery, studyId: number, signal: AbortSignal): Promise<FactorPage> {
  const [lgbm, linear, gru] = await Promise.all([
    api.factors({ ...filters, study_id: studyId, kind: 'lgbm', limit: 50 }, signal),
    api.factors({ ...filters, study_id: studyId, kind: 'linear', limit: 50 }, signal),
    api.factors({ ...filters, study_id: studyId, kind: 'gru', limit: 50 }, signal),
  ]);
  // Study-combine GRU models live in combine_models alongside LightGBM/Linear; pure-market GRU has no factor_set_id.
  // Backend returns study-scoped GRU records in this study; include those with source_model != null or parent_ids.length > 0 (factor_set inputs).
  const gruCombined = gru.items.filter((item) => item.factor.parent_ids.length > 0 || item.factor.source !== 'gru');
  const merged = [...lgbm.items, ...linear.items, ...gruCombined].sort((a, b) => {
    const sort = filters.sort ?? 'ir';
    const order = filters.order === 'asc' ? 1 : -1;
    const x = sort === 'id' || sort === 'created_at' || sort === 'updated_at' ? a.factor[sort] : a.eval?.[sort];
    const y = sort === 'id' || sort === 'created_at' || sort === 'updated_at' ? b.factor[sort] : b.eval?.[sort];
    if (x == null || y == null) return Number(x == null) - Number(y == null) || a.factor.id - b.factor.id;
    if (x === y) return a.factor.id - b.factor.id;
    return (x < y ? -1 : 1) * order;
  }).slice(0, 50);
  const status_counts = { ...lgbm.status_counts };
  for (const status of ['total', 'draft', 'evaluated', 'accepted', 'rejected'] as const) {
    status_counts[status] += linear.status_counts[status];
  }
  for (const item of gruCombined) {
    status_counts.total += 1;
    status_counts[item.factor.status] += 1;
  }
  return {
    ...lgbm,
    items: merged,
    total: lgbm.total + linear.total + gruCombined.length,
    status_counts,
  };
}

export default function CombineModelsView({ study, canCombine, onCreate, onMutated, notify, targetModelId, onImportance }:
  CombineViewProps & { targetModelId?: number; onImportance: (id: number) => void }) {
  const [selected, setSelected] = useState(targetModelId);
  const [filters, setFilters] = useState<FactorQuery>({
    segment_seq: study.current_segment_seq, sort: 'ir', order: 'desc', offset: 0,
  });
  const [search, setSearch] = useState('');
  const { segment_seq: segment, offset = 0 } = filters;
  const compare = segment === undefined;
  const unlocked = study.segments.filter((s) => s.seq <= study.current_segment_seq);
  const checkEvals = !canCombine && study.current_segment_seq > (phaseSeq(study, 'factor_combine') ?? 1);
  const attempts = useRef(0);
  const interval = useCallback((page: FactorPage) => {
    if (checkEvals && attempts.current < 6 && page.items.some(({ factor, segment_evals }) =>
      factor.status === 'accepted' && !segment_evals?.some((entry) => entry.segment_seq === study.current_segment_seq))) {
      attempts.current++;
      return 2500;
    }
  }, [checkEvals, study.current_segment_seq]);
  const list = useQuery(
    useCallback((signal: AbortSignal) => combineModels(filters, study.id, signal), [filters, study.id]),
    { interval },
  );
  const benchmark = useQuery(useCallback((signal: AbortSignal) =>
    api.singleFactorBenchmark(study.id, segment, signal), [study.id, segment]));
  const best = benchmark.data;
  const counts = list.data?.status_counts;
  const items = list.data?.items ?? [];

  useEffect(() => {
    const timer = window.setTimeout(() => {
      const q = search.trim() || undefined;
      setFilters((prev) => (prev.q === q ? prev : { ...prev, q, offset: 0 }));
    }, 250);
    return () => window.clearTimeout(timer);
  }, [search]);
  useEffect(() => {
    if (!list.data) return;
    if (filters.status === 'draft' && !list.data.status_counts.draft) {
      setFilters((prev) => ({ ...prev, status: undefined, offset: 0 }));
    } else if (offset && offset >= list.data.total) {
      const last = Math.max(0, Math.ceil(list.data.total / 50) - 1);
      setFilters((prev) => ({ ...prev, offset: last * 50 }));
    }
  }, [list.data, offset, filters.status]);

  function change(patch: FactorQuery) {
    setFilters({ ...filters, offset: 0, ...patch });
  }

  function header(sort: FactorSort, label: string) {
    const current = filters.sort === sort;
    const asc = current && filters.order === 'asc';
    return (
      <th key={sort} className="numeric" aria-sort={current ? (asc ? 'ascending' : 'descending') : 'none'}>
        <button className={`sort-header ${current ? 'active' : ''}`}
          onClick={() => change({ sort, order: current && !asc ? 'asc' : 'desc' })}>
          {label}<span className="sort-indicator">{current ? (asc ? '↑' : '↓') : '↕'}</span>
        </button>
      </th>
    );
  }

  return (
    <section className="view combine-view" aria-label="组合模型">
      <div className="toolbar">
        <div className="filter-list">
          {statuses.filter((key) => key !== 'draft' || counts?.draft).map((key) => {
            const status = key === 'total' ? undefined : key;
            return (
              <button key={key} className={`filter ${filters.status === status ? 'selected' : ''}`}
                aria-pressed={filters.status === status} onClick={() => change({ status })}>
                {status ? factorStatuses[status].label : '全部'}<span className="mono muted">{counts?.[key] ?? '—'}</span>
              </button>
            );
          })}
        </div>
        <div className="toolbar-actions">
          {best && (
            <>
              <span className="muted" title={best.name ?? undefined}>池内最优单因子 #{best.factor_id}</span>
              <span className="mono">IR {metric(best.ir)}</span>
              <span>年化超额 {metric(best.ann_excess_return * 100, 1)}%</span>
            </>
          )}
          {canCombine && <button className="button primary" onClick={() => onCreate({})}>新建合成任务</button>}
        </div>
      </div>
      <div className="surface factor-filters combine-filters">
        <input type="search" aria-label="搜索模型" placeholder="搜索 ID、模型名称或描述" value={search}
          onChange={(e) => setSearch(e.target.value)} />
        <select aria-label="样本段" value={segment ?? ''} onChange={(e) => change({ segment_seq: Number(e.target.value) || undefined })}>
          {unlocked.map((s) => <option key={s.seq} value={s.seq}>{s.name}</option>)}
          {unlocked.length > 1 && <option value="">跨段对比</option>}
        </select>
      </div>
      <ErrorText message={list.error} retry={list.retry} />
      <ErrorText message={benchmark.error} retry={benchmark.retry} />
      <div className="surface table-scroll">
        <table className="data-table compact factor-table">
          <thead>
            <tr>
              {header('id', 'ID')}
              <th>模型名称 / 描述</th>
              <th>引擎</th>
              <th>状态</th>
              <th className="numeric">特征数</th>
              {compare
                ? unlocked.flatMap((s) => [
                    <th className="numeric" key={s.seq}>{s.name} IR</th>,
                    <th className="numeric" key={'return' + s.seq}>{s.name} 年化超额</th>,
                  ])
                : metrics.map(([key, label]) => header(key, label))}
            </tr>
          </thead>
          <tbody>
            {items.map(({ factor: f, eval: ev, segment_evals }) => {
              const delta = best?.ir != null && ev?.ir != null ? ev.ir - best.ir : null;
              return (
                <tr className={`clickable-row ${selected === f.id ? 'factor-row-selected' : ''}`} key={f.id} onClick={() => setSelected(f.id)}>
                  <td className="numeric mono muted">#{f.id}</td>
                  <td className="factor-name">
                    <button className="text-button mono">{factorName(f.name)}</button>
                    {f.description && <div className="muted truncate" title={f.description}>{f.description}</div>}
                  </td>
                  <td><FactorKindPill kind={f.kind} /></td>
                  <td><FactorState status={f.status} /></td>
                  <td className="numeric mono">{f.parent_ids.length}</td>
                  {compare
                    ? unlocked.flatMap((s) => {
                        const result = segment_evals?.find((entry) => entry.segment_seq === s.seq)?.eval;
                        return [
                          <td className="numeric mono" key={s.seq}>{metric(result?.ir)}</td>,
                          <td className="numeric mono" key={'return' + s.seq}>{percent(result?.ann_excess_return)}</td>,
                        ];
                      })
                    : (
                      <>
                        <td className={`numeric mono ${irTone(ev?.ir)}`}>
                          {metric(ev?.ir)}
                          {delta != null && <span className={delta > 0 ? 'green' : 'muted'}> ({delta >= 0 ? '+' : ''}{metric(delta)})</span>}
                        </td>
                        <td className="numeric mono">{metric(ev?.fitness)}</td>
                        <td className="numeric mono">{metric(ev?.rank_ic_ir)}</td>
                        <td className={`numeric mono ${returnTone(ev?.ann_excess_return)}`}>{percent(ev?.ann_excess_return)}</td>
                        <td className="numeric mono red">{percent(ev?.max_drawdown)}</td>
                        <td className="numeric mono">{percent(ev?.two_sided_turnover)}</td>
                        <td className="numeric mono muted">{dateLabel(f.updated_at)}</td>
                      </>
                    )}
                </tr>
              );
            })}
          </tbody>
        </table>
        {!items.length && <Empty>{list.loading ? '正在加载模型…' : '暂无匹配的组合模型'}</Empty>}
      </div>
      <Pagination page={offset / 50} hasNext={offset + 50 < (list.data?.total ?? 0)} onChange={(page) => change({ offset: page * 50 })} />
      {selected != null && (
        <FactorDrawer
          studyId={study.id}
          id={selected}
          notify={notify}
          canEditStatus={canCombine}
          onNavigate={setSelected}
          onClose={() => setSelected(undefined)}
          onUpdated={() => { list.retry(); onMutated(); }}
          onOpenImportance={onImportance}
          onDeriveCombine={canCombine ? ({ factor, lgbm_spec }) => {
            if (!lgbm_spec) return;
            setSelected(undefined);
            const ids = lgbm_spec.input_factors.flatMap((input) => input.id ?? []);
            onCreate({
              factorSetId: lgbm_spec.factor_set_id,
              baseFactorId: factor.id,
              initialFeatureIds: ids,
              baseFactorFeatureIds: ids,
              initialConfig: lgbm_spec.combine_config,
            });
          } : undefined}
        />
      )}
    </section>
  );
}
