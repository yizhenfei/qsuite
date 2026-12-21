import type { FactorEvalSummary, MarketDomain, TimeSeriesEvalReport } from '../api/types';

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

export function parseTsEval(summary?: FactorEvalSummary | null): TimeSeriesEvalReport | null {
  if (!summary?.ts_metrics_json) return null;
  try {
    return JSON.parse(summary.ts_metrics_json) as TimeSeriesEvalReport;
  } catch {
    return null;
  }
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
