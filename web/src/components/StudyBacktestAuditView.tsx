import { useCallback, useEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import type {
  BacktestRunSort,
  BacktestSortOrder,
  BacktestTaskRecord,
  MarketDomain,
  StudyRecord,
} from '../api/types';
import { AppLink } from './AppLink';
import { formatNum, formatPct, strategyLabel } from './backtest';
import HoldoutBacktestDrawer from './HoldoutBacktestDrawer';
import HoldoutReplayModal from './HoldoutReplayModal';
import { phaseSeq } from './study';
import { statuses } from './taskLabels';
import { Dialog, Empty, ErrorText, Pagination, dateLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { usePageSearch } from './usePageSearch';

const pageSize = 50;
const isActive = (t: BacktestTaskRecord) => t.status === 'queued' || t.status === 'running';

function LogsDrawer({ studyId, taskId, live, onClose }: {
  studyId: number;
  taskId: number;
  live: boolean;
  onClose: () => void;
}) {
  const [content, setContent] = useState('');
  const [error, setError] = useState('');
  const offset = useRef(0);
  const panel = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;
    async function read() {
      try {
        const chunk = await api.studyBacktestTaskLogs(studyId, taskId, offset.current, controller.signal);
        if (controller.signal.aborted) return;
        setError('');
        setContent((old) => (chunk.offset ? old : '') + chunk.content);
        offset.current = chunk.next_offset;
        if (live || !chunk.eof) timer = window.setTimeout(read, chunk.eof ? 1500 : 100);
      } catch (cause) {
        if (controller.signal.aborted) return;
        setError(errorMessage(cause));
        if (live) timer = window.setTimeout(read, 2500);
      }
    }
    void read();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [studyId, taskId, live]);

  useEffect(() => {
    if (panel.current) panel.current.scrollTop = panel.current.scrollHeight;
  }, [content]);

  return (
    <Dialog title={`样本外回测日志 #${taskId}`} drawer onClose={onClose}>
      <ErrorText message={error} />
      <div className="log-panel" ref={panel}><pre className="mono">{content || '暂无日志'}</pre></div>
    </Dialog>
  );
}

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
  const body = `${(value * 100).toFixed(2)}%`;
  return value > 0 ? `+${body}` : body;
}

export default function StudyBacktestAuditView({
  study,
  notify,
  onMutated,
}: {
  study: StudyRecord;
  notify: Notify;
  onMutated: () => void;
}) {
  const btSeq = phaseSeq(study, 'strategy_backtest') ?? 1;
  const holdoutSeq = phaseSeq(study, 'holdout_audit') ?? study.current_segment_seq;
  const btSegment = study.segments.find((s) => s.seq === btSeq) ?? study.segments[0];
  const holdoutSegment = study.segments.find((s) => s.seq === holdoutSeq) ?? study.segments[study.segments.length - 1];
  const canSubmit = study.status === 'active' && study.current_segment_seq === holdoutSeq;
  const isCrypto = study.market === 'crypto';

  const { q, search, setSearch, page, offset, setPage } = usePageSearch(pageSize);
  const [strategyId, setStrategyId] = useState<number>();
  const [sort, setSort] = useState<BacktestRunSort>('sharpe_ratio');
  const [order, setOrder] = useState<BacktestSortOrder>('desc');
  const [picking, setPicking] = useState(false);
  const [openRunId, setOpenRunId] = useState<number>();
  const [logTaskId, setLogTaskId] = useState<number>();
  const [pollTasks, setPollTasks] = useState(false);
  const [refreshPairs, setRefreshPairs] = useState(0);
  const [actionError, setActionError] = useState('');

  const tasks = useQuery(
    useCallback(
      (signal: AbortSignal) => api.studyBacktestTasks(study.id, { segment_seq: holdoutSeq, limit: 30 }, signal),
      [study.id, holdoutSeq],
    ),
    { interval: pollTasks ? 2500 : undefined },
  );

  const pairs = useQuery(
    useCallback(
      (signal: AbortSignal) => api.studyHoldoutBacktests(study.id, {
        q,
        strategy_id: strategyId,
        sort,
        order,
        limit: pageSize,
        offset,
      }, signal),
      [study.id, q, strategyId, sort, order, offset],
    ),
    { refresh: refreshPairs },
  );

  const prevTasks = useRef<BacktestTaskRecord[]>();
  useEffect(() => {
    const list = tasks.data;
    if (!list) return;
    setPollTasks(list.some(isActive));
    const old = prevTasks.current;
    if (
      old
      && list.some((t) => t.status === 'completed' && !old.some((p) => p.id === t.id && p.status === 'completed'))
    ) {
      setRefreshPairs((n) => n + 1);
      onMutated();
    }
    prevTasks.current = list;
  }, [tasks.data, onMutated]);

  const replayTasks = (tasks.data ?? []).filter((t) => t.segment_seq === holdoutSeq);
  const strip = [
    ...replayTasks.filter(isActive),
    ...replayTasks.filter((t) => t.status === 'failed' || t.status === 'cancelled').slice(0, 2),
  ];

  const items = pairs.data?.items ?? [];
  const strategies = pairs.data?.strategies ?? [];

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

  return (
    <section className="view" aria-label="策略验收">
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
            placeholder="搜索回测名称 / 策略 / 因子"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          <span className="muted">
            对照：{btSegment.name} (<span className="mono">{btSegment.start_date} ~ {btSegment.end_date ?? '最新'}</span>)
            {' → '}
            {holdoutSegment.name} (<span className="mono">{holdoutSegment.start_date} ~ {holdoutSegment.end_date ?? '最新'}</span>)
          </span>
        </div>

        <div className="toolbar-actions">
          {pairs.data && <span className="mono muted nowrap">共 {pairs.data.total} 组验收</span>}
          {canSubmit && (
            <button type="button" className="button primary" onClick={() => setPicking(true)}>
              选择定版回测发起验收
            </button>
          )}
        </div>
      </div>

      <ErrorText message={tasks.error} retry={tasks.retry} />
      <ErrorText message={actionError} />

      {!!strip.length && (
        <div className="surface factor-card view">
          {strip.map((t) => (
            <div className="toolbar" key={t.id}>
              <span className="truncate" title={t.error_message ?? undefined}>
                <AppLink className="text-button" stopPropagation href={`/tasks/${t.id}`}>#{t.id}</AppLink>
                {'　'}
                {t.name || t.strategy_name}
                {t.source_run_id ? <span className="muted mono"> (源自 #{t.source_run_id})</span> : null}
                {'　'}
                {statuses[t.status]}
                {t.progress_total ? <span className="muted mono">　{t.progress_done ?? 0}/{t.progress_total} 交易日</span> : null}
                {t.error_message ? <span className="red">　{t.error_message}</span> : null}
              </span>
              <div className="toolbar-actions">
                <button type="button" className="text-button" onClick={() => setLogTaskId(t.id)}>查看日志</button>
                {isActive(t) && (
                  <button
                    type="button"
                    className="text-button muted"
                    onClick={async () => {
                      setActionError('');
                      try {
                        await api.cancelStudyBacktestTask(study.id, t.id);
                        tasks.retry();
                        notify(`已发送取消请求 #${t.id}`);
                      } catch (cause) {
                        setActionError(errorMessage(cause));
                      }
                    }}
                  >
                    取消
                  </button>
                )}
              </div>
            </div>
          ))}
        </div>
      )}

      <ErrorText message={pairs.error} retry={pairs.retry} />

      <div className="surface table-scroll">
        <table className="data-table compact">
          <thead>
            <tr>
              {sortHeader('id', '验收 ID / 来源', false)}
              <th>方案名称 / 锁定策略与槽位</th>
              {isCrypto ? (
                <>
                  {sortHeader('annualized_return', '年化收益 (验证 → 样本外)')}
                  {sortHeader('sharpe_ratio', '夏普 (验证 → 样本外)')}
                  {sortHeader('max_drawdown', '最大回撤 (验证 → 样本外)')}
                  {sortHeader('total_funding_pnl', '样本外累计资金费')}
                  <th className="numeric">杠杆 / 强平</th>
                </>
              ) : (
                <>
                  {sortHeader('annualized_excess_return', '年化超额 (验证 → 样本外)')}
                  {sortHeader('sharpe_ratio', '夏普 (验证 → 样本外)')}
                  {sortHeader('max_drawdown', '最大回撤 (验证 → 样本外)')}
                  {sortHeader('annualized_return', '样本外年化收益')}
                  {sortHeader('annualized_turnover', '样本外年化换手')}
                </>
              )}
              {sortHeader('created_at', '验收时间')}
            </tr>
          </thead>
          <tbody>
            {items.map(({ holdout: h, upstream: u, build_seq }) => {
              const title = u.name || h.name || strategyLabel(h, build_seq);
              const paramSummary = Object.entries(h.params ?? {}).slice(0, 2).map(([k, v]) => `${k}=${v}`).join(' · ');
              return (
                <tr key={h.id} className="clickable-row" onClick={() => setOpenRunId(h.id)}>
                  <td className="mono nowrap">
                    <div>#{h.id}</div>
                    <div className="muted holdout-cell-sub">源自 #{u.id}</div>
                  </td>
                  <td>
                    <button type="button" className="text-button strong">{title}</button>
                    <div className="muted mono">
                      {strategyLabel(h, build_seq)}
                      {paramSummary ? ` · ${paramSummary}` : ''}
                    </div>
                    <div>
                      {h.factor_bindings.map((b) => (
                        <span key={b.slot} className="work-pill mono">{b.slot}→#{b.factor_id}</span>
                      ))}
                    </div>
                  </td>
                  {isCrypto ? (
                    <>
                      <td className="numeric mono">
                        <div className={retTone('crypto', h.metrics.annualized_return)}>
                          {formatSignedPct(h.metrics.annualized_return)}
                        </div>
                        <div className="muted holdout-cell-sub">
                          {btSegment.name} {formatSignedPct(u.metrics.annualized_return)}
                        </div>
                      </td>
                      <td className="numeric mono">
                        <div className={sharpeTone(h.metrics.sharpe_ratio)}>{formatNum(h.metrics.sharpe_ratio)}</div>
                        <div className="muted holdout-cell-sub">{btSegment.name} {formatNum(u.metrics.sharpe_ratio)}</div>
                      </td>
                      <td className="numeric mono">
                        <div className="red">{formatPct(h.metrics.max_drawdown)}</div>
                        <div className="muted holdout-cell-sub">{btSegment.name} {formatPct(u.metrics.max_drawdown)}</div>
                      </td>
                      <td className="numeric mono">{h.total_funding_pnl ?? '0'}</td>
                      <td className="numeric mono muted">{`${h.max_leverage ?? '1'}x / ${h.liquidation_count ?? 0}`}</td>
                    </>
                  ) : (
                    <>
                      <td className="numeric mono">
                        <div className={retTone('cn_a', h.metrics.annualized_excess_return)}>
                          {formatSignedPct(h.metrics.annualized_excess_return)}
                        </div>
                        <div className="muted holdout-cell-sub">
                          {btSegment.name} {formatSignedPct(u.metrics.annualized_excess_return)}
                        </div>
                      </td>
                      <td className="numeric mono">
                        <div className={sharpeTone(h.metrics.sharpe_ratio)}>{formatNum(h.metrics.sharpe_ratio)}</div>
                        <div className="muted holdout-cell-sub">{btSegment.name} {formatNum(u.metrics.sharpe_ratio)}</div>
                      </td>
                      <td className="numeric mono">
                        <div className="green">{formatPct(h.metrics.max_drawdown)}</div>
                        <div className="muted holdout-cell-sub">{btSegment.name} {formatPct(u.metrics.max_drawdown)}</div>
                      </td>
                      <td className={`numeric mono ${retTone('cn_a', h.metrics.annualized_return)}`}>
                        {formatSignedPct(h.metrics.annualized_return)}
                      </td>
                      <td className="numeric mono muted">
                        <div>{formatPct(h.metrics.annualized_turnover)}</div>
                        <div className="holdout-cell-sub">{h.metrics.total_fills} 笔</div>
                      </td>
                    </>
                  )}
                  <td className="numeric mono muted nowrap">{dateLabel(h.created_at)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>

        {pairs.data && !items.length && (
          <Empty>
            {q || strategyId ? (
              '没有匹配当前筛选条件的样本外验收记录'
            ) : (
              <div className="view">
                <div>当前尚未在「{holdoutSegment.name}」执行定版策略回测验收</div>
                {canSubmit && (
                  <div>
                    <button type="button" className="button primary" onClick={() => setPicking(true)}>
                      从「{btSegment.name}」选择定版回测原样重放
                    </button>
                  </div>
                )}
              </div>
            )}
          </Empty>
        )}
      </div>

      {pairs.data && (
        <Pagination
          page={page}
          hasNext={offset + pageSize < pairs.data.total}
          onChange={setPage}
        />
      )}

      {picking && canSubmit && (
        <HoldoutReplayModal
          study={study}
          btSegment={btSegment}
          holdoutSegment={holdoutSegment}
          notify={notify}
          onClose={() => setPicking(false)}
          onSubmitted={() => {
            setPicking(false);
            setPage(0);
            tasks.retry();
            pairs.retry();
            onMutated();
          }}
        />
      )}

      {openRunId != null && (
        <HoldoutBacktestDrawer
          study={study}
          valSegmentName={btSegment.name}
          holdoutSegmentName={holdoutSegment.name}
          holdoutRunId={openRunId}
          onClose={() => setOpenRunId(undefined)}
        />
      )}

      {logTaskId != null && (
        <LogsDrawer
          studyId={study.id}
          taskId={logTaskId}
          live={replayTasks.some((t) => t.id === logTaskId && isActive(t))}
          onClose={() => setLogTaskId(undefined)}
        />
      )}
    </section>
  );
}
