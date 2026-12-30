import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { FactorSortOrder, MarketDomain, StudyPage, StudyRecord, StudySortField } from '../api/types';
import type { StudiesRoute, StudyFilter } from '../routes';
import { routePath } from '../routes';
import { AppLink } from './AppLink';
import { dateLabel, Empty, ErrorText, Pagination, useQuery } from './ui';
import { currentStepParts } from './study';
import { barIntervalLabel, cryptoInstrumentLabel } from './crypto';
import { formatStudyFeeBps } from './studyFee';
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

export default function StudiesView({ market, route, authRole, onRouteChange, onOpen }: {
  market: MarketDomain;
  route: StudiesRoute;
  authRole?: 'admin' | 'research' | 'readonly' | null;
  onRouteChange: (next: StudiesRoute, options?: { replace?: boolean }) => void;
  onOpen: (id: number) => void;
}) {
  const isCrypto = market === 'crypto';
  const status = route.status;
  const q = route.q ?? '';
  const universe = route.universe ?? '';
  const sort: StudySortField = route.sort ?? 'updated_at';
  const order: FactorSortOrder = route.order ?? 'desc';
  const page = Math.max(0, (route.page ?? 1) - 1);
  const offset = page * pageSize;
  const showStatusCol = status === 'all';
  const canCreate = authRole === 'admin' || authRole === 'research';
  const studyLabels = useStudyLabels();

  const [creating, setCreating] = useState(false);
  const [cloneSource, setCloneSource] = useState<StudyRecord>();
  const [search, setSearch] = useState(q);
  const [cache, setCache] = useState<{
    market: MarketDomain;
    metadata: Pick<StudyPage, 'status_counts' | 'universes'>;
    lastData: StudyPage;
  }>();

  // Keep input synced with URL (e.g. browser back/forward).
  useEffect(() => {
    setSearch(q);
  }, [q]);

  // Debounce search text -> URL query param.
  useEffect(() => {
    const trimmed = search.trim();
    if (trimmed === q) return;
    const timer = window.setTimeout(() => {
      onRouteChange({ ...route, q: trimmed || undefined, page: undefined }, { replace: true });
    }, 250);
    return () => window.clearTimeout(timer);
  }, [search, q, route, onRouteChange]);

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

  const intervalFn = useCallback(
    (result: StudyPage) => (result.items.some((item) => (item.active_task_count ?? 0) > 0) ? 5000 : undefined),
    [],
  );
  const { data, error, retry, loading } = useQuery(read, { interval: intervalFn });

  useEffect(() => {
    if (!data) return;
    setCache({
      market,
      metadata: { status_counts: data.status_counts, universes: data.universes },
      lastData: data,
    });
    if (page && offset >= data.total) {
      const clamped = Math.max(0, Math.ceil(data.total / pageSize) - 1);
      onRouteChange({ ...route, page: clamped > 0 ? clamped + 1 : undefined }, { replace: true });
    }
  }, [data, market, page, offset, route, onRouteChange]);

  const marketCache = cache?.market === market ? cache : undefined;
  const visibleData = data ?? marketCache?.lastData;
  const counts = (data ?? marketCache?.metadata)?.status_counts;
  const universeList = (data ?? marketCache?.metadata)?.universes ?? [];
  const hasFilters = Boolean(q || universe);
  const colSpan = (isCrypto ? 10 : 8) + (showStatusCol ? 1 : 0);
  const showFooter = Boolean(visibleData && (hasFilters || visibleData.total > pageSize));

  function updateRoute(patch: Partial<StudiesRoute>, replace = false) {
    onRouteChange({ ...route, ...patch }, { replace });
  }

  function toggleSort(field: StudySortField) {
    if (sort === field) {
      updateRoute({ sort: field, order: order === 'desc' ? 'asc' : 'desc', page: undefined });
    } else {
      updateRoute({ sort: field, order: 'desc', page: undefined });
    }
  }

  function clearFilters() {
    setSearch('');
    updateRoute({ q: undefined, universe: undefined, page: undefined }, true);
  }

  function cnAContractLine(study: StudyRecord) {
    const parts: string[] = [];
    if (study.benchmark !== study.universe) {
      parts.push(`基准 ${studyLabels.benchmark(study.benchmark)}`);
    }
    parts.push(studyLabels.neutralize(study.neutralize));
    parts.push(studyLabels.exec_price(study.exec_price, 'cn_a'));
    if ((study.fee_bps ?? 0) > 0) {
      parts.push(formatStudyFeeBps(study.fee_bps, 'cn_a'));
    }
    return parts.join(' · ');
  }

  return <section className="view" aria-label="研究课题">
    <div className="toolbar">
      <div className="filter-list" role="group" aria-label="课题状态">
        {(Object.keys(labels) as StudyFilter[]).map((key) =>
          <button key={key} className={status === key ? 'filter selected' : 'filter'} aria-pressed={status === key}
            onClick={() => updateRoute({ status: key, page: undefined })}>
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
              onClick={() => {
                setSearch('');
                if (q) updateRoute({ q: undefined, page: undefined }, true);
              }}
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
          onChange={(e) => updateRoute({ universe: e.target.value || undefined, page: undefined })}
        >
          <option value="">{isCrypto ? '全部标的' : '全部股票池'}</option>
          {universeList.map((u) => (
            <option key={u} value={u}>{isCrypto ? cryptoInstrumentLabel(u) : studyLabels.universe(u)}</option>
          ))}
        </select>
        {canCreate && (
          <button className="button primary" onClick={() => { setCloneSource(undefined); setCreating(true); }}>
            新建课题
          </button>
        )}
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
              <th>手续费</th>
            </> : <th>股票池</th>}
            {showStatusCol && <th>状态</th>}
            <th>当前阶段</th>
            <th className="numeric"><SortHeader label="因子 (采纳/评测)" field="factors" sort={sort} order={order} onSort={toggleSort} /></th>
            <th className="numeric">模型</th>
            <th className="numeric">回测</th>
            <th className="numeric"><SortHeader label="更新时间" field="updated_at" sort={sort} order={order} onSort={toggleSort} /></th>
          </tr>
        </thead>
        <tbody>
          {!visibleData?.items.length && <tr><td colSpan={colSpan}><Empty>
            {loading ? '正在加载课题…' : error ? '课题列表暂不可用' : hasFilters ? (
              <div className="study-empty">
                <span>暂无匹配的课题</span>
                <button type="button" className="button" onClick={clearFilters}>清空筛选条件</button>
              </div>
            ) : (
              <div className="study-empty">
                <span>暂无{status === 'all' ? '' : labels[status] + '的'}课题</span>
                {canCreate && (status === 'active' || status === 'all') && (
                  <button type="button" className="button primary" onClick={() => { setCloneSource(undefined); setCreating(true); }}>
                    新建课题
                  </button>
                )}
              </div>
            )}
          </Empty></td></tr>}
          {visibleData?.items.map((item) => {
            const { study, evaluated_expr_count, accepted_expr_count } = item;
            const desc = study.description.trim();
            const step = currentStepParts(study);
            const isZeroFactors = accepted_expr_count === 0 && evaluated_expr_count === 0;
            const activeTasks = item.active_task_count ?? 0;
            const comboCount = item.accepted_combo_count ?? 0;
            const backtestCount = item.backtest_run_count ?? 0;
            const studyHref = routePath({ view: 'study', studyId: study.id, jobTab: 'running', factorTab: 'all' });
            const cnAContract = !isCrypto ? cnAContractLine(study) : '';
            const cryptoExec = isCrypto ? studyLabels.exec_price(study.exec_price, 'crypto') : '';
            return (
              <tr
                key={study.id}
                className="clickable-row"
                onClick={(event) => {
                  if (event.defaultPrevented || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                  const target = event.target as HTMLElement;
                  if (target.closest('a, button, input, select')) return;
                  if (window.getSelection()?.toString()) return;
                  onOpen(study.id);
                }}
              >
                <td className="mono muted">
                  <AppLink href={studyHref} className="mono muted" stopPropagation>#{study.id}</AppLink>
                </td>
                <td className="study-col-name">
                  <div className="study-name-cell">
                    <div className="study-title-row">
                      <AppLink href={studyHref} className="text-button study-title" title={study.name} stopPropagation>
                        {study.name}
                      </AppLink>
                      {canCreate && (
                        <span className="study-row-actions">
                          <button
                            type="button"
                            className="text-button muted"
                            onClick={(e) => {
                              e.stopPropagation();
                              setCloneSource(study);
                              setCreating(true);
                            }}
                          >
                            复制
                          </button>
                        </span>
                      )}
                    </div>
                    {desc && <div className="study-sub" title={desc}>{desc}</div>}
                  </div>
                </td>
                {isCrypto ? <>
                  <td className="nowrap" title={study.universe}>{cryptoInstrumentLabel(study.universe)}</td>
                  <td className="nowrap">{barIntervalLabel(study.bar_interval)}</td>
                  <td className="mono nowrap" title={`成交价：${cryptoExec}`}>{formatStudyFeeBps(study.fee_bps, 'crypto')}</td>
                </> : (
                  <td className="nowrap" title={`${studyLabels.universe(study.universe)} · ${cnAContract}`}>{studyLabels.universe(study.universe)}</td>
                )}
                {showStatusCol && <td><span className="icon-label nowrap"><span className={'dot ' + tones[study.status]} />{labels[study.status]}</span></td>}
                <td className="nowrap">
                  <div className="study-step-cell">
                    {step.closed ? <span className="muted">{step.closed}</span> : (
                      <span title={step.phases ? `${step.segment} · ${step.phases}` : step.segment}>
                        {step.segment}
                      </span>
                    )}
                    {activeTasks > 0 && (
                      <span className="study-active-tasks mono" title={`当前课题有 ${activeTasks} 个运行或排队中的任务`}>
                        <span className="dot green live" aria-hidden="true" />{activeTasks} 运行
                      </span>
                    )}
                  </div>
                </td>
                <td className="numeric mono nowrap" title={`已采纳 ${accepted_expr_count} · 已评测 ${evaluated_expr_count}`}>
                  <span className={isZeroFactors ? 'study-factor-ratio zero' : 'study-factor-ratio'}>
                    <span className="accepted">{accepted_expr_count}</span>
                    <span className="sep">/</span>
                    <span className="total">{evaluated_expr_count}</span>
                  </span>
                </td>
                <td className="numeric mono nowrap" title={`已采纳组合模型 ${comboCount}`}>
                  {comboCount > 0 ? comboCount : <span className="muted">—</span>}
                </td>
                <td className="numeric mono nowrap" title={`回测记录 ${backtestCount}`}>
                  {backtestCount > 0 ? backtestCount : <span className="muted">—</span>}
                </td>
                <td className="numeric mono muted nowrap">{dateLabel(study.updated_at)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
    {showFooter && visibleData && <div className="toolbar">
      <span className="mono muted">{visibleData.items.length ? `${offset + 1}–${offset + visibleData.items.length} / ` : ''}共 {visibleData.total} 项</span>
      <Pagination
        page={page}
        hasNext={offset + pageSize < visibleData.total}
        onChange={(nextPage) => updateRoute({ page: nextPage > 0 ? nextPage + 1 : undefined })}
      />
    </div>}
    {creating && (
      <NewStudyModal
        market={market}
        initialStudy={cloneSource}
        onClose={() => { setCreating(false); setCloneSource(undefined); }}
        onCreated={onOpen}
      />
    )}
  </section>;
}
