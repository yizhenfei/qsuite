import type {
  FactorEvalSummary, MarketDomain, TimeSeriesEvalMetrics, TimeSeriesEvalReport, TimeSeriesSubperiodMetric,
} from '../api/types';

export const marketLabels: Record<MarketDomain, string> = {
  cn_a: '沪深 A 股',
  crypto: '加密货币',
};

export const cryptoInstrumentOptions = [
  { id: 'BTCUSDT-PERP.BINANCE', label: 'BTCUSDT U本位永续' },
  { id: 'BTCUSDT.BINANCE', label: 'BTCUSDT 现货' },
] as const;

export const cryptoIntervalOptions = [
  { value: '15m', label: '15 分钟' },
  { value: '1h', label: '1 小时' },
  { value: '4h', label: '4 小时' },
  { value: '1d', label: '日线' },
] as const;

export function cryptoInstrumentLabel(id: string): string {
  return cryptoInstrumentOptions.find((o) => o.id === id)?.label ?? id;
}

export function barIntervalLabel(interval?: string): string {
  return cryptoIntervalOptions.find((o) => o.value === interval)?.label ?? interval ?? '1d';
}

// 只在读取历史 JSON 时兼容旧版分段字段。
type LegacySubperiod = Omit<TimeSeriesSubperiodMetric, 'index' | 'net_return'> & {
  label: string;
  total_net_return: number;
};
type StoredReport = Omit<TimeSeriesEvalReport, 'subperiods'> & {
  subperiods: ((TimeSeriesSubperiodMetric | LegacySubperiod) & { daily_turnover?: number | null })[];
};

export function parseTsEval(summary?: FactorEvalSummary | null): StoredReport | null {
  if (!summary?.ts_metrics_json) return null;
  try {
    return JSON.parse(summary.ts_metrics_json) as StoredReport;
  } catch {
    return null;
  }
}

export function cryptoNetSharpe(metrics: TimeSeriesEvalMetrics | undefined, legacyIr: number | null | undefined) {
  // 摘要 ir 会把无法计算的净夏普记为 0，报告中显式的 null 要保留。
  return metrics?.net_sharpe === undefined ? legacyIr : metrics.net_sharpe;
}

export function factorSharpeOrIr(market: MarketDomain, evaluation?: FactorEvalSummary | null) {
  return market === 'crypto' ? cryptoNetSharpe(parseTsEval(evaluation)?.metrics, evaluation?.ir) : evaluation?.ir;
}

export function formatUtcMs(ms: number | null | undefined): string {
  if (ms == null) return '—';
  return new Date(ms).toISOString().slice(0, 16).replace('T', ' ') + ' UTC';
}

export function liquidityRoleLabel(role?: string): string {
  switch (role) {
    case 'maker': return 'Maker';
    case 'liquidation': return '强平';
    default: return 'Taker';
  }
}
