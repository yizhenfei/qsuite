import { useCallback, useState } from 'react';
import { api } from '../api/client';
import type { BacktestRunSort, BacktestRunSummary, StudyRecord } from '../api/types';
import { Empty, ErrorText, Pagination, dateLabel, useQuery } from './ui';
import type { Notify } from './ui';
import { phaseSeq } from './study';
import { usePageSearch } from './usePageSearch';
import {
  backtestMetricTone,
  fmtInt,
  runColumnsForMarket,
  runSubtitle,
  runTooltip,
  segmentName,
  toggleId,
} from './backtest';
import NewBacktestModal from './NewBacktestModal';
import BacktestDrawer from './BacktestDrawer';
import BacktestCompareDrawer from './BacktestCompareDrawer';

const pageSize = 50;

export default function StudyBacktestsView({
  study,
  compareIds,
  onCompareIdsChange,
  openLibrary,
  onSubmittedTask,
  notify,
}: {
  study: StudyRecord;
  compareIds?: number[];
  onCompareIdsChange?: (ids?: number[]) => void;
  openLibrary: () => void;
  onSubmittedTask?: () => void;
  notify?: Notify;
}) {
  const { id, current_segment_seq: current } = study;
  const canSubmit = study.status === 'active' && current >= (phaseSeq(study, 'strategy_backtest') ?? Infinity);
  const [segment, setSegment] = useState<number | undefined>(current);
  const [strategyId, setStrategyId] = useState<number>();
  const [sort, setSort] = useState<BacktestRunSort>('created_at');
  const [order, setOrder] = useState<'asc' | 'desc'>('desc');
  const [selected, setSelected] = useState<number[]>(() => compareIds ?? []);
  const [comparing, setComparing] = useState<number[] | undefined>(() =>
    compareIds && compareIds.length >= 2 && compareIds.length <= 4 ? compareIds : undefined,
  );
  const [run, setRun] = useState<number>();
  const [cloneSource, setCloneSource] = useState<BacktestRunSummary>();
  const { q, search, setSearch, page, offset, setPage } = usePageSearch(pageSize);

  const runs = useQuery(
    useCallback(
      (signal: AbortSignal) => api.studyBacktests(id, {
        q,
        segment_seq: segment,
        strategy_id: strategyId,
        sort,
        order,
        offset,
        limit: pageSize,
      }, signal),
      [id, segment, strategyId, sort, order, q, offset],
    ),
  );

  const columns = runColumnsForMarket(study.market);
  const unlocked = study.segments.filter(s => s.seq <= current);
  const activeSegment = unlocked.find(s => s.seq === segment);
  const showSegCol = segment === undefined;
  const strategies = runs.data?.strategies ?? [];
  const items = runs.data?.items ?? [];
  const hasFilters = Boolean(q || strategyId != null || segment !== current);

  function toggleSort(key: BacktestRunSort) {
    setPage(0);
    if (sort === key) {
      setOrder(order === 'desc' ? 'asc' : 'desc');
    } else {
      setSort(key);
      setOrder(key === 'id' ? 'asc' : 'desc');
    }
  }

  function sortHeader(key: BacktestRunSort, label: string, alignRight = true) {
    const active = sort === key;
    const asc = active && order === 'asc';
    return (
      <th
        key={key}
        className={alignRight ? 'numeric' : undefined}
        aria-sort={active ? (asc ? 'ascending' : 'descending') : 'none'}
      >
        <button
          type="button"
          className={`sort-header ${active ? 'active' : ''}`}
          onClick={() => toggleSort(key)}
        >
          {label}
          <span className="sort-indicator">{active ? (asc ? '↑' : '↓') : '↕'}</span>
        </button>
      </th>
    );
  }

  function resetFilters() {
    setSegment(current);
    setStrategyId(undefined);
    setSearch('');
    setPage(0);
  }

  return (
    <section className="view" aria-label="回测记录">
      <div className="toolbar">
        <div className="toolbar-actions study-tools">
          <select
            id="bt-runs-segment"
            name="segment_seq"
            className="work-select"
            aria-label="样本段"
            value={segment ?? ''}
            onChange={e => { setSegment(+e.target.value || undefined); setStrategyId(undefined); setPage(0); }}
          >
            {unlocked.slice().reverse().map(s => (
              <option key={s.seq} value={s.seq}>{s.name}</option>
            ))}
            {unlocked.length > 1 && <option value="">全部已解锁阶段</option>}
          </select>
          {activeSegment && (
            <span className="muted mono nowrap bt-date-hint">
              {activeSegment.start_date} ~ {activeSegment.end_date ?? '最新'}
            </span>
          )}
          {strategies.length > 0 && (
            <select
              id="bt-runs-strategy"
              name="strategy_id"
              className="work-select bt-strategy-select"
              aria-label="策略筛选"
              value={strategyId ?? ''}
              onChange={e => { setStrategyId(+e.target.value || undefined); setPage(0); }}
            >
              <option value="">全部策略</option>
              {strategies.map(s => (
                <option key={s.id} value={s.id}>{s.name}</option>
              ))}
            </select>
          )}
          <div className="backtest-search">
            <input
              id="bt-runs-search"
              name="q"
              type="search"
              aria-label="搜索回测名称、策略或因子"
              placeholder="搜索名称 / 策略 / 因子"
              value={search}
              onChange={e => setSearch(e.target.value)}
            />
            {search && (
              <button type="button" className="icon-button" aria-label="清空搜索" onClick={() => setSearch('')}>×</button>
            )}
          </div>
        </div>
        <div className="toolbar-actions">
          {runs.data && (
            <span className="muted mono nowrap">共 {fmtInt.format(runs.data.total)} 条</span>
          )}
          {selected.length > 0 && (
            <button type="button" className="text-button muted" onClick={() => setSelected([])}>清空所选</button>
          )}
          <button
            type="button"
            className="button"
            disabled={selected.length < 2 || selected.length > 4}
            title="勾选 2~4 条回测记录后可并排对比"
            onClick={() => {
              const ids = [...selected];
              setComparing(ids);
              onCompareIdsChange?.(ids);
            }}
          >
            对比所选 ({selected.length})
          </button>
        </div>
      </div>

      <ErrorText message={runs.error} retry={runs.retry} />

      <div className="surface table-scroll">
        <table className="data-table compact backtest-runs-table">
          <thead>
            <tr>
              <th className="bt-check-col" />
              {sortHeader('id', 'ID', false)}
              <th>回测名称</th>
              {showSegCol && <th>样本段</th>}
              {columns.map(col => (
                col.sort
                  ? sortHeader(col.sort, col.label, true)
                  : <th className="numeric" key={col.key}>{col.label}</th>
              ))}
              {sortHeader('created_at', '创建时间', true)}
            </tr>
          </thead>
          <tbody>
            {items.map(r => {
              const isSelected = selected.includes(r.id);
              const disableCheck = selected.length >= 4 && !isSelected;
              const title = r.name || r.strategy_name || `回测 #${r.id}`;
              const sub = runSubtitle(r);
              return (
                <tr
                  key={r.id}
                  className={`clickable-row${isSelected ? ' factor-row-selected' : ''}`}
                  onClick={() => setRun(r.id)}
                >
                  <td className="bt-check-col" onClick={e => e.stopPropagation()}>
                    <input
                      type="checkbox"
                      aria-label={'选择回测 #' + r.id}
                      title={disableCheck ? '最多同时对比 4 条回测' : undefined}
                      checked={isSelected}
                      disabled={disableCheck}
                      onChange={() => setSelected(toggleId(selected, r.id))}
                    />
                  </td>
                  <td className="mono muted nowrap">#{r.id}</td>
                  <td className="backtest-name" title={runTooltip(r)}>
                    <div className="strong truncate">{title}</div>
                    {sub && <div className="muted backtest-sub truncate">{sub}</div>}
                  </td>
                  {showSegCol && <td className="muted nowrap">{segmentName(study, r)}</td>}
                  {columns.map(col => (
                    <td
                      className={`numeric mono ${backtestMetricTone(col.tone, col.value?.(r))}`}
                      key={col.key}
                    >
                      {col.render(r)}
                    </td>
                  ))}
                  <td className="numeric mono muted nowrap">{dateLabel(r.created_at)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {!items.length && (
          <Empty>
            {runs.loading ? '正在加载回测记录…' : hasFilters ? (
              <>
                没有匹配的回测记录{'　'}
                <button type="button" className="text-button blue" onClick={resetFilters}>清空筛选条件</button>
              </>
            ) : '当前阶段暂无回测记录'}
          </Empty>
        )}
      </div>

      {runs.data && (
        <Pagination page={page} onChange={setPage} hasNext={offset + pageSize < runs.data.total} />
      )}

      {run != null && (
        <BacktestDrawer
          studyId={id}
          run={run}
          close={() => setRun(undefined)}
          canSubmit={canSubmit}
          selected={selected.includes(run)}
          onToggleCompare={(runId) => setSelected(prev => toggleId(prev, runId))}
          onClone={(summary) => { setRun(undefined); setCloneSource(summary); }}
        />
      )}
      {comparing && comparing.length >= 2 && (
        <BacktestCompareDrawer
          study={study}
          ids={comparing}
          onRemove={(removeId) => {
            const next = comparing.filter(i => i !== removeId);
            setSelected(prev => prev.filter(i => i !== removeId));
            if (next.length >= 2) {
              setComparing(next);
              onCompareIdsChange?.(next);
            } else {
              setComparing(undefined);
              onCompareIdsChange?.(undefined);
            }
          }}
          onClose={() => {
            setComparing(undefined);
            onCompareIdsChange?.(undefined);
          }}
        />
      )}
      {cloneSource && canSubmit && (
        <NewBacktestModal
          study={study}
          initialRun={cloneSource}
          openLibrary={openLibrary}
          onClose={() => setCloneSource(undefined)}
          onSubmitted={() => {
            setCloneSource(undefined);
            notify?.('已提交回测任务，可在「回测任务」查看进度', 'green');
            onSubmittedTask?.();
          }}
        />
      )}
    </section>
  );
}
