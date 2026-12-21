import type { BacktestRunSort, BacktestRunSummary, DailyEquityRow, MarketDomain, PeriodMetrics, StudyRecord } from '../api/types';

export const fmtInt = new Intl.NumberFormat('zh-CN');
export const fmtMoney = new Intl.NumberFormat('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 });

export function toggleId(ids: number[], id: number) {
  return ids.includes(id) ? ids.filter(n => n !== id) : ids.length < 4 ? [...ids, id] : ids;
}

export function segmentName(study: StudyRecord, r: Pick<BacktestRunSummary, 'segment_seq'>) {
  return study.segments.find(s => s.seq === r.segment_seq)?.name ?? '—';
}

export function strategyLabel(r: BacktestRunSummary, seq?: number | null) {
  const base = r.strategy_name || (r.strategy_id ? `策略 #${r.strategy_id}` : '策略');
  if (seq) return `${base} v${seq}`;
  return r.strategy_version ? `${base} (${r.strategy_version})` : base;
}

export function equityPoint(row: DailyEquityRow) {
  return {
    date: row.trade_date,
    nav: Number(row.total_equity),
    drawdown: row.drawdown,
    benchmark: row.benchmark_nav ?? 0,
  };
}

export function totalFeesValue(m: PeriodMetrics): number {
  return (
    Number(m.total_commission || 0) +
    Number(m.total_stamp_duty || 0) +
    Number(m.total_transfer_fee || 0) +
    Number(m.total_dividend_tax || 0)
  );
}

export function formatPct(v: number | null | undefined): string {
  return v === null || v === undefined || !Number.isFinite(v) ? '—' : `${(v * 100).toFixed(2)}%`;
}

export function formatNum(v: number | null | undefined, digits = 2): string {
  return v === null || v === undefined || !Number.isFinite(v) ? '—' : v.toFixed(digits);
}

export function formatInt(v: number | null | undefined): string {
  return v === null || v === undefined || !Number.isFinite(v) ? '—' : fmtInt.format(Math.round(v));
}

export function formatMoney(v: string | number | null | undefined): string {
  const n = typeof v === 'string' ? Number(v) : v;
  return n === null || n === undefined || !Number.isFinite(n) ? '—' : fmtMoney.format(n);
}

export type MetricTone = 'ret' | 'sharpe' | 'dd' | 'liq' | 'muted' | 'none';

export type MetricSpec = {
  label: string;
  short?: string;
  read: (m: PeriodMetrics) => number | null;
  format?: (v: number) => string;
  lower?: boolean;
};

export const metrics: MetricSpec[] = [
  { label: '总收益', read: m => m.total_return, format: v => `${(v * 100).toFixed(2)}%` },
  { label: '年化收益', read: m => m.annualized_return, format: v => `${(v * 100).toFixed(2)}%` },
  { label: '年化超额', read: m => m.annualized_excess_return, format: v => `${(v * 100).toFixed(2)}%` },
  { label: '年化波动', read: m => m.annualized_volatility, format: v => `${(v * 100).toFixed(2)}%`, lower: true },
  { label: '夏普比率', short: '夏普', read: m => m.sharpe_ratio },
  { label: '信息比率', read: m => m.information_ratio },
  { label: '最大回撤', read: m => m.max_drawdown, format: v => `${(v * 100).toFixed(2)}%`, lower: true },
  { label: '卡玛比率', short: '卡玛', read: m => m.calmar_ratio },
  { label: '日胜率', read: m => m.daily_win_rate, format: v => `${(v * 100).toFixed(2)}%` },
  { label: '年化双边换手', short: '年化换手', read: m => m.annualized_turnover, format: v => `${(v * 100).toFixed(0)}%`, lower: true },
  { label: '总成交笔数', short: '成交笔数', read: m => m.total_fills, format: v => fmtInt.format(Math.round(v)) },
  { label: '总交易税费', read: totalFeesValue, format: v => fmtMoney.format(v), lower: true },
];

export type RunTableColumn = {
  key: string;
  label: string;
  sort?: BacktestRunSort;
  tone: MetricTone;
  render: (r: BacktestRunSummary) => string;
  value?: (r: BacktestRunSummary) => number | null | undefined;
};

export const cnARunColumns: RunTableColumn[] = [
  { key: 'ann_ret', label: '年化收益', sort: 'annualized_return', tone: 'ret', value: r => r.metrics.annualized_return, render: r => formatPct(r.metrics.annualized_return) },
  { key: 'ann_excess', label: '年化超额', sort: 'annualized_excess_return', tone: 'ret', value: r => r.metrics.annualized_excess_return, render: r => formatPct(r.metrics.annualized_excess_return) },
  { key: 'sharpe', label: '夏普', sort: 'sharpe_ratio', tone: 'sharpe', value: r => r.metrics.sharpe_ratio, render: r => formatNum(r.metrics.sharpe_ratio) },
  { key: 'max_dd', label: '最大回撤', sort: 'max_drawdown', tone: 'dd', value: r => r.metrics.max_drawdown, render: r => formatPct(r.metrics.max_drawdown) },
  { key: 'calmar', label: '卡玛', sort: 'calmar_ratio', tone: 'none', value: r => r.metrics.calmar_ratio, render: r => formatNum(r.metrics.calmar_ratio) },
  { key: 'turnover', label: '年化换手', sort: 'annualized_turnover', tone: 'muted', value: r => r.metrics.annualized_turnover, render: r => r.metrics.annualized_turnover == null ? '—' : `${(r.metrics.annualized_turnover * 100).toFixed(0)}%` },
  { key: 'fills', label: '成交笔数', sort: 'total_fills', tone: 'muted', value: r => r.metrics.total_fills, render: r => formatInt(r.metrics.total_fills) },
];

export const cryptoRunColumns: RunTableColumn[] = [
  { key: 'ann_ret', label: '年化收益', sort: 'annualized_return', tone: 'ret', value: r => r.metrics.annualized_return, render: r => formatPct(r.metrics.annualized_return) },
  { key: 'sharpe', label: '夏普', sort: 'sharpe_ratio', tone: 'sharpe', value: r => r.metrics.sharpe_ratio, render: r => formatNum(r.metrics.sharpe_ratio) },
  { key: 'sortino', label: '索提诺', sort: 'sortino_ratio', tone: 'none', value: r => r.metrics.sortino_ratio, render: r => formatNum(r.metrics.sortino_ratio) },
  { key: 'max_dd', label: '最大回撤', sort: 'max_drawdown', tone: 'dd', value: r => r.metrics.max_drawdown, render: r => formatPct(r.metrics.max_drawdown) },
  { key: 'win_pl', label: '胜率 / 盈亏比', tone: 'none', render: r => `${r.metrics.trade_win_rate == null ? '—' : `${(r.metrics.trade_win_rate * 100).toFixed(1)}%`} / ${formatNum(r.metrics.profit_loss_ratio)}` },
  { key: 'funding', label: '累计资金费', sort: 'total_funding_pnl', tone: 'ret', value: r => Number(r.total_funding_pnl ?? 0), render: r => {
    const n = Number(r.total_funding_pnl ?? 0);
    return Number.isFinite(n) ? `${n > 0 ? '+' : ''}${fmtMoney.format(n)}` : '—';
  } },
  { key: 'lev_liq', label: '杠杆 / 强平', tone: 'liq', value: r => r.liquidation_count ?? 0, render: r => `${r.max_leverage ?? '1'}x / ${r.liquidation_count ?? 0}` },
];

export function runColumnsForMarket(market?: MarketDomain): RunTableColumn[] {
  return market === 'crypto' ? cryptoRunColumns : cnARunColumns;
}

/** A-share convention: red positive, green negative/drawdown, blue quality highlight (>= 1.5 Sharpe). */
export function backtestMetricTone(tone: MetricTone, value: number | null | undefined): string {
  if (tone === 'muted') return 'muted';
  if (tone === 'none') return '';
  if (value === null || value === undefined || !Number.isFinite(value)) return 'muted';
  if (tone === 'ret') return value > 0 ? 'red' : value < 0 ? 'green' : '';
  if (tone === 'sharpe') return value >= 1.5 ? 'blue strong' : value < 0 ? 'green' : '';
  if (tone === 'dd') return value <= -0.2 ? 'green strong' : 'green';
  if (tone === 'liq') return value > 0 ? 'amber strong' : 'muted';
  return '';
}

export function runSubtitle(r: BacktestRunSummary): string {
  const parts: string[] = [];
  const hasCustomName = Boolean(r.name && r.name !== r.strategy_name);
  if (hasCustomName) parts.push(r.strategy_name || `策略 #${r.strategy_id ?? '—'}`);
  if (r.factor_bindings?.length) {
    const first = r.factor_bindings[0];
    const firstLabel = first.factor_name || `#${first.factor_id}`;
    parts.push(r.factor_bindings.length > 1 ? `${firstLabel} 等${r.factor_bindings.length}因子` : firstLabel);
  }
  if (!hasCustomName && r.params) {
    const entries = Object.entries(r.params).slice(0, 2);
    if (entries.length) parts.push(entries.map(([k, v]) => `${k}=${v}`).join(' · '));
  }
  return parts.join(' · ');
}

export function runTooltip(r: BacktestRunSummary): string {
  const lines = [
    r.name || strategyLabel(r),
    `策略：${strategyLabel(r)}`,
    `区间：${r.start_date} ~ ${r.end_date}`,
  ];
  if (r.factor_bindings?.length) {
    lines.push('因子：' + r.factor_bindings.map(b => `${b.slot}=${b.factor_name || '#' + b.factor_id}`).join('、'));
  }
  const params = Object.entries(r.params ?? {});
  if (params.length) {
    lines.push('参数：' + params.map(([k, v]) => `${k}=${v}`).join(' · '));
  }
  return lines.join('\n');
}

export function display(m: PeriodMetrics, spec: MetricSpec): string {
  const value = spec.read(m);
  if (value === null || !Number.isFinite(value)) return '—';
  return spec.format ? spec.format(value) : value.toFixed(2);
}
