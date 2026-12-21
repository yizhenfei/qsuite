import { api } from '../api/client';
import type { MiningBenchmark, MiningUniverse } from '../api/types';
import {
  isStockOnlyNeutralize,
  neutralizeLabel,
  neutralizeLabels,
  neutralizeOptions,
} from '../neutralize';
import { useQuery } from './ui';

const names: Record<string, string> = {
  'all-stock': '全市场 A 股', 'all-etf': '场内 ETF', '000300.SH': '沪深300',
  '000905.SH': '中证500', '000852.SH': '中证1000', '000016.SH': '上证50',
  ...neutralizeLabels,
  open: '次日开盘价', vwap: '日内均价',
};

export { isStockOnlyNeutralize, neutralizeLabel, neutralizeOptions };

export const universeLabel = (id: string, list?: MiningUniverse[]) =>
  list?.find((entry) => entry.id === id)?.name || names[id] || id;
export const benchmarkLabel = (id: string, list?: MiningBenchmark[]) =>
  list?.find((entry) => entry.id === id)?.name || names[id] || id;
export const execPriceLabel = (id: string) => names[id] ?? id;

export function useStudyLabels() {
  const universes = useQuery(api.miningUniverses);
  const benchmarks = useQuery(api.miningBenchmarks);
  return {
    universe: (id: string) => universeLabel(id, universes.data),
    benchmark: (id: string) => benchmarkLabel(id, benchmarks.data),
    neutralize: neutralizeLabel,
    exec_price: execPriceLabel,
  };
}
