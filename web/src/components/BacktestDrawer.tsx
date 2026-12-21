import { useCallback, useState } from 'react';
import { api } from '../api/client';
import type { BacktestMetrics, BacktestRunDetail, BacktestRunSummary } from '../api/types';
import { Dialog, Empty, ErrorText, Pagination, useQuery } from './ui';
import { usePageSearch } from './usePageSearch';
import { backtestMetricTone, formatInt, formatMoney, formatNum, formatPct, strategyLabel, totalFeesValue } from './backtest';
import { barIntervalLabel, liquidityRoleLabel } from './crypto';
import BacktestChart from './BacktestChart';

type KpiCard = {
  label: string;
  value: string;
  sub?: string;
  tone?: string;
  span?: boolean;
};

function Performance({ detail }: { detail: BacktestRunDetail }) {
  const r = detail.summary;
  const m = r.metrics;
  const ddDates = m.max_drawdown_peak_date && m.max_drawdown_trough_date
    ? `${m.max_drawdown_peak_date.slice(2)} → ${m.max_drawdown_trough_date.slice(2)} · ${m.max_drawdown_recovery_date ? `修复 ${m.max_drawdown_recovery_date.slice(2)}` : '未修复'}`
    : '—';

  const cards: KpiCard[] = r.market === 'crypto' ? [
    { label: '年化收益', value: formatPct(m.annualized_return), sub: `累计 ${formatPct(m.total_return)}`, tone: backtestMetricTone('ret', m.annualized_return) },
    { label: '夏普比率', value: formatNum(m.sharpe_ratio), sub: `索提诺 ${formatNum(m.sortino_ratio)} · 卡玛 ${formatNum(m.calmar_ratio)}`, tone: backtestMetricTone('sharpe', m.sharpe_ratio) },
    { label: '胜率 / 盈亏比', value: `${formatPct(m.trade_win_rate)} / ${formatNum(m.profit_loss_ratio)}`, sub: `${r.quote_currency ?? 'USDT'} · ${barIntervalLabel(r.bar_interval)}` },
    { label: '最大回撤', value: formatPct(m.max_drawdown), sub: ddDates, tone: backtestMetricTone('dd', m.max_drawdown) },
    { label: '累计资金费 (USDT)', value: formatMoney(r.total_funding_pnl ?? '0'), sub: `杠杆 ${r.max_leverage ?? '1'}x · 强平 ${r.liquidation_count ?? 0} 次`, tone: backtestMetricTone('ret', Number(r.total_funding_pnl ?? 0)) },
    { label: '手续费 / 滑点 (USDT)', value: formatMoney(m.total_commission), sub: `滑点 ${formatMoney(m.total_slippage_cost)} · 成交 ${formatInt(m.total_fills)} 笔` },
  ] : [
    { label: '年化收益', value: formatPct(m.annualized_return), sub: `累计 ${formatPct(m.total_return)}`, tone: backtestMetricTone('ret', m.annualized_return) },
    { label: '年化超额', value: formatPct(m.annualized_excess_return), sub: `基准 ${formatPct(m.benchmark_annualized_return)}`, tone: backtestMetricTone('ret', m.annualized_excess_return) },
    { label: '夏普比率', value: formatNum(m.sharpe_ratio), sub: `索提诺 ${formatNum(m.sortino_ratio)} · 信息 ${formatNum(m.information_ratio)}`, tone: backtestMetricTone('sharpe', m.sharpe_ratio) },
    { label: '最大回撤', value: formatPct(m.max_drawdown), sub: ddDates, tone: backtestMetricTone('dd', m.max_drawdown) },
    { label: '年化换手', value: m.annualized_turnover == null ? '—' : `${(m.annualized_turnover * 100).toFixed(0)}%`, sub: `成交 ${formatInt(m.total_fills)} 笔 · 日胜率 ${formatPct(m.daily_win_rate)}` },
    { label: '总交易税费', value: formatMoney(totalFeesValue(m)), sub: `拒单 ${formatInt(m.reject_stats.total_rejected)} 笔 · 卡玛 ${formatNum(m.calmar_ratio)}` },
  ];

  return <>
    <div className="backtest-kpi-grid">
      {cards.map((c) => (
        <dl key={c.label} className={`surface factor-card${c.span ? ' kpi-span-2' : ''}`}>
          <dt className="muted">{c.label}</dt>
          <dd className={`mono kpi-value ${c.tone ?? ''}`}>{c.value}</dd>
          {c.sub && <div className="muted metric-sub truncate" title={c.sub}>{c.sub}</div>}
        </dl>
      ))}
    </div>
    <BacktestChart items={[detail]} />
  </>;
}

function Years({ yearly }: Pick<BacktestMetrics, 'yearly'>) {
  return <div className="surface table-scroll">
    <table className="data-table compact">
      <thead><tr>{['年份', '交易日', '策略收益', '基准收益', '超额收益', '最大回撤', '夏普', '成交笔数'].map(label =>
        <th key={label} className="numeric">{label}</th>)}</tr></thead>
      <tbody>{yearly.map(y => <tr key={y.year} className="mono">
        <td className="numeric">{y.year}</td>
        <td className="numeric muted">{y.trading_days}</td>
        <td className={`numeric ${backtestMetricTone('ret', y.total_return)}`}>{formatPct(y.total_return)}</td>
        <td className="numeric muted">{formatPct(y.benchmark_total_return)}</td>
        <td className={`numeric ${backtestMetricTone('ret', y.excess_return)}`}>{formatPct(y.excess_return)}</td>
        <td className={`numeric ${backtestMetricTone('dd', y.max_drawdown)}`}>{formatPct(y.max_drawdown)}</td>
        <td className={`numeric ${backtestMetricTone('sharpe', y.sharpe_ratio)}`}>{formatNum(y.sharpe_ratio)}</td>
        <td className="numeric muted">{formatInt(y.total_fills)}</td>
      </tr>)}</tbody>
    </table>
    {!yearly.length && <Empty>暂无年度数据</Empty>}
  </div>;
}

function Trades({ studyId, run, isCrypto }: { studyId: number; run: number; isCrypto: boolean }) {
  const [side, setSide] = useState('');
  const { search, setSearch, q, offset, page, setPage } = usePageSearch();
  const { data, error, retry } = useQuery(useCallback((signal: AbortSignal) =>
    api.studyBacktestTrades(studyId, run, { q, side: side || undefined, limit: 50, offset }, signal),
  [studyId, run, side, q, offset]));
  return <>
    <div className="toolbar">
      <input className="work-select" placeholder={isCrypto ? '标的，如 BTCUSDT-PERP.BINANCE' : '证券代码，如 600000.SH'} value={search} onChange={e => setSearch(e.target.value)} />
      <div className="filter-list">{['', 'buy', 'sell'].map((s, i) =>
        <button type="button" className={side === s ? 'filter selected' : 'filter'} key={s}
          onClick={() => { setSide(s); setPage(0); }}>{['全部', '买入', '卖出'][i]}</button>)}</div>
    </div>
    <ErrorText message={error} retry={retry} />
    <div className="surface table-scroll">
      <table className="data-table compact">
        {isCrypto ? <>
          <thead><tr>{['成交日期', '交易标的', '方向', '成交数量', '成交均价', '成交金额', '手续费', '滑点成本', '流动性角色', '已实现盈亏'].map((h, i) =>
            <th key={h} className={i > 2 && i < 8 || i === 9 ? 'numeric' : ''}>{h}</th>)}</tr></thead>
          <tbody>{data?.items.map((t, i) => <tr key={`${t.order_id}-${i}`} className="mono">
            <td>{t.trade_date}</td>
            <td>{t.security_id}</td>
            <td>{t.side.toLowerCase() === 'buy' ? '买入' : '卖出'}</td>
            <td className="numeric">{t.qty}</td>
            <td className="numeric">{t.price}</td>
            <td className="numeric">{t.amount}</td>
            <td className="numeric">{t.commission}</td>
            <td className="numeric">{t.slippage_cost}</td>
            <td>{liquidityRoleLabel(t.liquidity_role)}</td>
            <td className="numeric">{t.realized_pnl ?? '—'}</td>
          </tr>)}</tbody>
        </> : <>
          <thead><tr>{['成交日期', '证券代码', '方向', '成交数量', '成交均价', '成交金额', '佣金', '印花税', '过户费', '滑点成本'].map((h, i) =>
            <th key={h} className={i > 2 ? 'numeric' : ''}>{h}</th>)}</tr></thead>
          <tbody>{data?.items.map((t, i) => <tr key={`${t.order_id}-${i}`} className="mono">
            <td>{t.trade_date}</td>
            <td>{t.security_id}</td>
            <td>{t.side.toLowerCase() === 'buy' ? '买入' : '卖出'}</td>
            <td className="numeric">{t.qty}</td>
            <td className="numeric">{t.price}</td>
            <td className="numeric">{t.amount}</td>
            <td className="numeric">{t.commission}</td>
            <td className="numeric">{t.stamp_duty}</td>
            <td className="numeric">{t.transfer_fee}</td>
            <td className="numeric">{t.slippage_cost}</td>
          </tr>)}</tbody>
        </>}
      </table>
      {data && !data.total && <Empty>暂无成交</Empty>}
    </div>
    {data && <Pagination page={page} onChange={setPage} hasNext={offset + 50 < data.total} />}
  </>;
}

export default function BacktestDrawer({
  studyId,
  run,
  close,
  canSubmit = false,
  onClone,
  selected = false,
  onToggleCompare,
}: {
  studyId: number;
  run: number;
  close: () => void;
  canSubmit?: boolean;
  onClone?: (summary: BacktestRunSummary) => void;
  selected?: boolean;
  onToggleCompare?: (id: number) => void;
}) {
  const [tab, setTab] = useState(0);
  const { data: detail, error, retry } = useQuery(useCallback((signal: AbortSignal) =>
    api.studyBacktest(studyId, run, signal), [studyId, run]));
  const r = detail?.summary;
  return <Dialog drawer title={'回测 #' + run + '　' + (r?.name || (r ? strategyLabel(r, detail?.build_seq) : ''))} onClose={close}>
    <ErrorText message={error} retry={retry} />
    {detail && r && <>
      <div className="drawer-toolbar">
        <div className="drawer-tabs work-tabs">
          {['绩效与净值', '年度表现', '成交明细 (' + formatInt(detail.trade_count) + ')', '策略源码与配置'].map((label, i) =>
            <button type="button" key={label} aria-pressed={tab === i} onClick={() => setTab(i)}>{label}</button>)}
        </div>
        {(canSubmit && onClone) || onToggleCompare ? (
          <div className="drawer-head-actions">
            {canSubmit && onClone && (
              <button type="button" className="button" onClick={() => onClone(r)}>复用配置重跑</button>
            )}
            {onToggleCompare && (
              <button type="button" className="button" onClick={() => onToggleCompare(r.id)}>
                {selected ? '移出对比' : '加入对比'}
              </button>
            )}
          </div>
        ) : null}
      </div>
      <div className="drawer-body factor-drawer">
        {tab === 0 && <Performance detail={detail} />}
        {tab === 1 && <Years yearly={r.metrics.yearly} />}
        {tab === 2 && <Trades studyId={studyId} run={run} isCrypto={r.market === 'crypto'} />}
        {tab === 3 && <>
          <div>挂载因子　{r.factor_bindings.map(b => `${b.slot} → #${b.factor_id}${b.factor_name ? ' ' + b.factor_name : ''}`).join('、') || '无'}</div>
          <strong>生效参数</strong>
          <div className="surface log-panel"><pre className="mono">{JSON.stringify(r.params, null, 2)}</pre></div>
          <strong>交易配置</strong>
          <div className="surface log-panel"><pre className="mono">{JSON.stringify(r.config, null, 2)}</pre></div>
          <strong>策略源码 {detail.build_seq ? `· 构建 v${detail.build_seq}` : ''}</strong>
          <div className="surface log-panel"><pre className="mono">{detail.frozen_source_code ?? '暂无源码'}</pre></div>
        </>}
      </div>
    </>}
  </Dialog>;
}
