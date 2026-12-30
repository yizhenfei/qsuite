import { useCallback, useState } from 'react';
import { api } from '../api/client';
import type { BacktestMetrics, BacktestRunDetail } from '../api/types';
import { Dialog, Empty, ErrorText, Pagination, useQuery } from './ui';
import { usePageSearch } from './usePageSearch';
import { display, formatNum, formatPct, metrics, strategyLabel, totalFeesValue } from './backtest';
import { barIntervalLabel, liquidityRoleLabel } from './crypto';
import BacktestChart from './BacktestChart';
import BacktestCne5 from './BacktestCne5';

function namedMetric(label: string) {
  return metrics.find(m => m.label === label)!;
}

function Performance({ detail }: { detail: BacktestRunDetail }) {
  const r = detail.summary;
  const m = r.metrics;
  const metric = (label: string) => display(m, namedMetric(label));
  const cards: [string, ...string[]][] = r.market === 'crypto' ? [
    ['总收益 / 年化收益', metric('总收益'), metric('年化收益')],
    ['夏普 / 索提诺', metric('夏普比率'), formatNum(m.sortino)],
    ['卡玛 / 最大回撤', metric('卡玛比率'), metric('最大回撤')],
    ['计价币种 / 周期', r.quote_currency ?? 'USDT', barIntervalLabel(r.bar_interval)],
    ['最大杠杆 / 强平次数', `${r.max_leverage ?? '1'}x`, String(r.liquidation_count ?? 0)],
    ['累计资金费 (USDT)', r.total_funding_pnl ?? '0'],
    ['手续费 / 滑点 (USDT)', m.total_commission, m.total_slippage_cost],
    ['成交笔数 / 拒单笔数', String(m.total_fills), String(m.reject_stats.total_rejected)],
    ['胜率 / 盈亏比', formatPct(m.trade_win_rate), formatNum(m.profit_loss_ratio)],
  ] : [
    ['总收益 / 年化收益', metric('总收益'), metric('年化收益')],
    ['基准总收益 / 年化', formatPct(m.benchmark_total_return), formatPct(m.benchmark_annualized_return)],
    ['累计超额 / 年化超额', formatPct(m.excess_return), metric('年化超额')],
    ['夏普 / 信息比率', metric('夏普比率'), metric('信息比率')],
    ['索提诺 / 卡玛', formatNum(m.sortino), metric('卡玛比率')],
    ['日胜率 / 盈亏比', metric('日胜率'), formatNum(m.profit_loss_ratio)],
    ['年化双边换手 / 成交笔数', metric('年化双边换手'), String(m.total_fills)],
    ['总交易税费 / 拒单笔数', totalFeesValue(m).toFixed(2), String(m.reject_stats.total_rejected)],
    ['最大回撤', metric('最大回撤')],
    ['回撤峰值日', m.max_drawdown_peak_date ?? '—'],
    ['回撤谷值日', m.max_drawdown_trough_date ?? '—'],
    ['回撤修复日', m.max_drawdown_recovery_date ?? '未修复'],
  ];
  return <>
    <div className="factor-grid">{cards.map(([label, ...values]) =>
      <dl key={label} className="surface factor-card"><dt className="muted">{label}</dt>
        <dd className="mono">{values.join(' / ')}</dd></dl>)}</div>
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
        <td className="numeric">{y.trading_days}</td>
        <td className="numeric">{formatPct(y.total_return)}</td>
        <td className="numeric">{formatPct(y.benchmark_total_return)}</td>
        <td className="numeric">{formatPct(y.excess_return)}</td>
        <td className="numeric">{formatPct(y.max_drawdown)}</td>
        <td className="numeric">{formatNum(y.sharpe)}</td>
        <td className="numeric">{y.total_fills}</td>
      </tr>)}</tbody>
    </table>
    {!yearly.length && <Empty>暂无年度数据</Empty>}
  </div>;
}

function pnlTone(isCrypto: boolean, raw: string | null | undefined): string {
  if (raw == null) return 'muted';
  const n = Number(raw);
  if (!Number.isFinite(n) || n === 0) return '';
  if (isCrypto) return n > 0 ? 'green' : 'red';
  return n > 0 ? 'red' : 'green';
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
            <td className={`numeric ${pnlTone(true, t.realized_pnl)}`}>{t.realized_pnl ?? '—'}</td>
          </tr>)}</tbody>
        </> : <>
          <thead><tr>{['成交日期', '证券代码', '方向', '成交数量', '成交均价', '成交金额', '佣金', '印花税', '过户费', '滑点成本', '已实现盈亏'].map((h, i) =>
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
            <td className={`numeric ${pnlTone(false, t.realized_pnl)}`}>{t.realized_pnl ?? '—'}</td>
          </tr>)}</tbody>
        </>}
      </table>
      {data && !data.total && <Empty>暂无成交</Empty>}
    </div>
    {data && <Pagination page={page} onChange={setPage} hasNext={offset + 50 < data.total} />}
  </>;
}

export default function BacktestDrawer({ studyId, run, close }: { studyId: number; run: number; close: () => void }) {
  const [tab, setTab] = useState(0);
  const { data: detail, error, retry } = useQuery(useCallback((signal: AbortSignal) =>
    api.studyBacktest(studyId, run, signal), [studyId, run]));
  const r = detail?.summary;
  return <Dialog drawer title={'回测 #' + run + '　' + (r?.name || (r ? strategyLabel(r, detail?.build_seq) : ''))} onClose={close}>
    <ErrorText message={error} retry={retry} />
    {detail && r && <>
      <div className="drawer-toolbar"><div className="drawer-tabs work-tabs">
        {['绩效与净值', '年度表现', '成交明细 (' + detail.trade_count + ')', '策略源码与配置',
          ...(r.market === 'cn_a' ? ['CNE5 归因'] : [])].map((label, i) =>
          <button type="button" key={label} aria-pressed={tab === i} onClick={() => setTab(i)}>{label}</button>)}
      </div></div>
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
        {tab === 4 && r.market === 'cn_a' && <BacktestCne5 studyId={studyId} run={run} summary={r} />}
      </div>
    </>}
  </Dialog>;
}
