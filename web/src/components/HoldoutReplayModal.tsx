import { useCallback, useState } from 'react';
import { api } from '../api/client';
import type {
  BacktestRunSort,
  BacktestSortOrder,
  HoldoutBacktestCandidateItem,
  MarketDomain,
  StudyRecord,
  StudySegment,
} from '../api/types';
import { formatNum, formatPct, strategyLabel } from './backtest';
import { Dialog, Empty, ErrorText, Pagination, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { usePageSearch } from './usePageSearch';

const pageSize = 20;

function retTone(market: MarketDomain | undefined, value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return 'muted';
  if (market === 'crypto') return value > 0 ? 'green' : value < 0 ? 'red' : '';
  return value > 0 ? 'red' : value < 0 ? 'green' : '';
}

function sharpeTone(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return 'muted';
  return value >= 1.5 ? 'blue strong' : '';
}

function formatSignedPct(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  const s = `${(value * 100).toFixed(2)}%`;
  return value > 0 ? `+${s}` : s;
}

export default function HoldoutReplayModal({
  study,
  btSegment,
  holdoutSegment,
  onClose,
  onSubmitted,
  notify,
}: {
  study: StudyRecord;
  btSegment: StudySegment;
  holdoutSegment: StudySegment;
  onClose: () => void;
  onSubmitted: (count: number) => void;
  notify: Notify;
}) {
  const { q, search, setSearch, page, offset, setPage } = usePageSearch(pageSize);
  const [strategyId, setStrategyId] = useState<number>();
  const [sort, setSort] = useState<BacktestRunSort>('sharpe_ratio');
  const [order, setOrder] = useState<BacktestSortOrder>('desc');
  const [selectedIds, setSelectedIds] = useState<number[]>([]);
  const [focused, setFocused] = useState<HoldoutBacktestCandidateItem>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  const candidates = useQuery(
    useCallback(
      (signal: AbortSignal) => api.studyHoldoutBacktestCandidates(study.id, {
        q,
        strategy_id: strategyId,
        sort,
        order,
        limit: pageSize,
        offset,
      }, signal),
      [study.id, q, strategyId, sort, order, offset],
    ),
  );

  const items = candidates.data?.items ?? [];
  const strategies = candidates.data?.strategies ?? [];
  const isCrypto = study.market === 'crypto';
  const preview = focused
    ?? items.find((item) => selectedIds.includes(item.upstream.id))
    ?? items.find((item) => item.holdout_run_id == null && item.active_task_id == null);

  function toggleSelect(item: HoldoutBacktestCandidateItem) {
    if (item.holdout_run_id != null || item.active_task_id != null) return;
    const id = item.upstream.id;
    setFocused(item);
    setSelectedIds((prev) => (
      prev.includes(id)
        ? prev.filter((x) => x !== id)
        : prev.length < 20
          ? [...prev, id]
          : prev
    ));
  }

  function toggleSort(next: BacktestRunSort) {
    setPage(0);
    if (sort === next) {
      setOrder(order === 'desc' ? 'asc' : 'desc');
    } else {
      setSort(next);
      setOrder(next === 'id' || next === 'max_drawdown' ? 'asc' : 'desc');
    }
  }

  function sortHeader(key: BacktestRunSort, label: string, numeric = true) {
    const active = sort === key;
    const asc = active && order === 'asc';
    return (
      <th key={key} className={numeric ? 'numeric' : undefined} aria-sort={active ? (asc ? 'ascending' : 'descending') : 'none'}>
        <button type="button" className={`sort-header ${active ? 'active' : ''}`} onClick={() => toggleSort(key)}>
          {label}
          <span className="sort-indicator">{active ? (asc ? '↑' : '↓') : '↕'}</span>
        </button>
      </th>
    );
  }

  async function submit() {
    if (!selectedIds.length || busy) return;
    setBusy(true);
    setError(undefined);
    try {
      const res = await api.submitStudyHoldoutBacktests(study.id, selectedIds);
      notify(`已提交 ${res.tasks.length} 组样本外零调优回测任务`, 'green');
      onSubmitted(res.tasks.length);
    } catch (cause) {
      setError(errorMessage(cause));
      setBusy(false);
    }
  }

  return (
    <Dialog wide title="选择定版回测发起样本外验收" busy={busy} onClose={onClose}>
      <div className="dialog-body form-stack">
        <div className="muted">
          从「{btSegment.name}」已完成的回测中选择方案，锁定原策略构建、因子槽位、参数与交易成本在「{holdoutSegment.name}」（
          <span className="mono">{holdoutSegment.start_date} ~ {holdoutSegment.end_date ?? '最新'}</span>）原样冷启动重放。
        </div>

        <div className="toolbar">
          <div className="toolbar-actions study-tools">
            {strategies.length > 1 && (
              <select
                className="work-select"
                aria-label="策略筛选"
                value={strategyId ?? ''}
                onChange={(e) => { setStrategyId(+e.target.value || undefined); setPage(0); }}
              >
                <option value="">全部策略</option>
                {strategies.map((s) => <option key={s.id} value={s.id}>{s.name}</option>)}
              </select>
            )}
            <input
              type="search"
              placeholder="搜索回测 ID、名称、策略或挂载因子"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </div>
          {candidates.data && <span className="mono muted">候选 {candidates.data.total} 条</span>}
        </div>

        <ErrorText message={candidates.error} retry={candidates.retry} />

        <div className="surface table-scroll">
          <table className="data-table compact">
            <thead>
              <tr>
                <th />
                {sortHeader('id', '验证 ID', false)}
                <th>回测方案 / 策略构建</th>
                {isCrypto
                  ? sortHeader('annualized_return', '验证段年化')
                  : sortHeader('annualized_excess_return', '验证段超额')}
                {sortHeader('sharpe_ratio', '验证段夏普')}
                {sortHeader('max_drawdown', '最大回撤')}
                <th className="numeric">状态</th>
              </tr>
            </thead>
            <tbody>
              {items.map((item) => {
                const u = item.upstream;
                const locked = item.holdout_run_id != null || item.active_task_id != null;
                const checked = selectedIds.includes(u.id);
                const maxReached = selectedIds.length >= 20 && !checked;
                const paramSummary = Object.entries(u.params ?? {}).slice(0, 3).map(([k, v]) => `${k}=${v}`).join(' · ');
                return (
                  <tr
                    key={u.id}
                    className={locked ? 'muted' : `clickable-row${checked ? ' factor-row-selected' : ''}`}
                    onClick={() => !locked && !maxReached && toggleSelect(item)}
                  >
                    <td onClick={(e) => e.stopPropagation()}>
                      <input
                        type="checkbox"
                        aria-label={`选择定版回测 #${u.id}`}
                        checked={checked}
                        disabled={locked || maxReached || busy}
                        onChange={() => toggleSelect(item)}
                      />
                    </td>
                    <td className="mono muted nowrap">#{u.id}</td>
                    <td>
                      <div className="strong">{u.name || strategyLabel(u, item.build_seq)}</div>
                      <div className="muted mono">
                        {strategyLabel(u, item.build_seq)}
                        {paramSummary ? ` · ${paramSummary}` : ''}
                      </div>
                      <div>
                        {u.factor_bindings.map((b) => (
                          <span key={b.slot} className="work-pill mono">{b.slot}→#{b.factor_id}</span>
                        ))}
                      </div>
                    </td>
                    <td className={`numeric mono ${retTone(study.market, isCrypto ? u.metrics.annualized_return : u.metrics.annualized_excess_return)}`}>
                      {formatSignedPct(isCrypto ? u.metrics.annualized_return : u.metrics.annualized_excess_return)}
                    </td>
                    <td className={`numeric mono ${sharpeTone(u.metrics.sharpe_ratio)}`}>
                      {formatNum(u.metrics.sharpe_ratio)}
                    </td>
                    <td className={`numeric mono ${isCrypto ? 'red' : 'green'}`}>
                      {formatPct(u.metrics.max_drawdown)}
                    </td>
                    <td className="numeric nowrap">
                      {item.holdout_run_id != null ? (
                        <span className="muted mono">已验收 (#{item.holdout_run_id})</span>
                      ) : item.active_task_id != null ? (
                        <span className="blue">验收中</span>
                      ) : (
                        <span className="blue">可重放</span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
          {candidates.data && !items.length && (
            <Empty>{q || strategyId ? '暂无匹配的上游回测记录' : `「${btSegment.name}」暂无可重放的已完成回测`}</Empty>
          )}
        </div>

        {candidates.data && (
          <Pagination
            page={page}
            hasNext={offset + pageSize < candidates.data.total}
            onChange={setPage}
          />
        )}

        {preview && (
          <div className="holdout-contract">
            <div className="toolbar">
              <strong>只读锁定契约预览（#{preview.upstream.id} {preview.upstream.name || preview.upstream.strategy_name}）</strong>
              <span className="mono muted">
                执行区间：{holdoutSegment.start_date} ~ {holdoutSegment.end_date ?? '最新'}
              </span>
            </div>
            <div className="holdout-contract-grid muted">
              <div>
                策略构建：<span className="mono">{strategyLabel(preview.upstream, preview.build_seq)}</span>
              </div>
              <div>
                挂载槽位：
                <span className="mono">
                  {preview.upstream.factor_bindings.map((b) => `${b.slot}→#${b.factor_id}`).join('、') || '无'}
                </span>
              </div>
              <div>
                锁定参数：
                <span className="mono">
                  {Object.entries(preview.upstream.params ?? {}).map(([k, v]) => `${k}=${v}`).join(' · ') || '默认参数'}
                </span>
              </div>
              <div>
                初始资金与滑点：
                <span className="mono">
                  {preview.upstream.initial_cash} · 滑点 {String(preview.upstream.config?.slippage_bps ?? '0')} bps
                </span>
              </div>
            </div>
          </div>
        )}

        <ErrorText message={error} />
      </div>

      <footer className="dialog-footer study-footer">
        <span className="muted">
          已选 <span className="mono">{selectedIds.length}</span> 条定版方案（参数与槽位锁定不可修改）
        </span>
        <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
        <button
          type="button"
          className="button primary"
          disabled={busy || selectedIds.length === 0}
          onClick={() => void submit()}
        >
          {busy ? '提交中…' : `提交样本外验收 (${selectedIds.length})`}
        </button>
      </footer>
    </Dialog>
  );
}
