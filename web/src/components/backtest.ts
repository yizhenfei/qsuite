import type { BacktestRunSummary, DailyEquityRow, PeriodMetrics, StudyRecord } from '../api/types';

export function toggleId(ids: number[], id: number) {
  return ids.includes(id) ? ids.filter(n => n !== id) : ids.length < 4 ? [...ids, id] : ids;
}

export function segmentName(study: StudyRecord, r: BacktestRunSummary) {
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
  { label: '年化双边换手', short: '年化换手', read: m => m.annualized_turnover, format: v => `${(v * 100).toFixed(2)}%`, lower: true },
  { label: '总成交笔数', short: '成交笔数', read: m => m.total_fills, format: v => String(Math.round(v)) },
  { label: '总交易税费', read: totalFeesValue, format: v => v.toFixed(2), lower: true },
];

export function display(m: PeriodMetrics, spec: MetricSpec): string {
  const value = spec.read(m);
  if (value === null || !Number.isFinite(value)) return '—';
  return spec.format ? spec.format(value) : value.toFixed(2);
}
