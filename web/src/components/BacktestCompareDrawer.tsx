import { useCallback } from 'react';
import { api } from '../api/client';
import type { BacktestCompareItem, BacktestRunSummary, StudyRecord } from '../api/types';
import {
  formatInt,
  formatMoney,
  formatNum,
  formatPct,
  segmentName,
  strategyLabel,
  totalFeesValue,
} from './backtest';
import { Dialog, Empty, ErrorText, useQuery } from './ui';
import BacktestChart from './BacktestChart';

type CompareMetric = {
  label: string;
  read: (r: BacktestRunSummary) => number | null;
  format: (v: number) => string;
  lower?: boolean;
};

const cnAMetrics: CompareMetric[] = [
  { label: '总收益', read: r => r.metrics.total_return, format: formatPct },
  { label: '年化收益', read: r => r.metrics.annualized_return, format: formatPct },
  { label: '年化超额', read: r => r.metrics.annualized_excess_return, format: formatPct },
  { label: '夏普比率', read: r => r.metrics.sharpe_ratio, format: v => formatNum(v) },
  { label: '信息比率', read: r => r.metrics.information_ratio, format: v => formatNum(v) },
  { label: '最大回撤', read: r => r.metrics.max_drawdown, format: formatPct, lower: true },
  { label: '卡玛比率', read: r => r.metrics.calmar_ratio, format: v => formatNum(v) },
  { label: '日胜率', read: r => r.metrics.daily_win_rate, format: formatPct },
  { label: '年化双边换手', read: r => r.metrics.annualized_turnover, format: v => `${(v * 100).toFixed(0)}%`, lower: true },
  { label: '总成交笔数', read: r => r.metrics.total_fills, format: formatInt },
  { label: '总交易税费', read: r => totalFeesValue(r.metrics), format: formatMoney, lower: true },
];

const cryptoMetrics: CompareMetric[] = [
  { label: '总收益', read: r => r.metrics.total_return, format: formatPct },
  { label: '年化收益', read: r => r.metrics.annualized_return, format: formatPct },
  { label: '夏普比率', read: r => r.metrics.sharpe_ratio, format: v => formatNum(v) },
  { label: '索提诺比率', read: r => r.metrics.sortino_ratio, format: v => formatNum(v) },
  { label: '最大回撤', read: r => r.metrics.max_drawdown, format: formatPct, lower: true },
  { label: '卡玛比率', read: r => r.metrics.calmar_ratio, format: v => formatNum(v) },
  { label: '交易胜率', read: r => r.metrics.trade_win_rate, format: formatPct },
  { label: '盈亏比', read: r => r.metrics.profit_loss_ratio, format: v => formatNum(v) },
  { label: '累计资金费', read: r => Number(r.total_funding_pnl ?? 0), format: formatMoney },
  { label: '最大杠杆', read: r => Number(r.max_leverage ?? 1), format: v => `${v}x`, lower: true },
  { label: '强平次数', read: r => r.liquidation_count ?? 0, format: formatInt, lower: true },
  { label: '总成交笔数', read: r => r.metrics.total_fills, format: formatInt },
];

function configValue(value: unknown): string {
  if (value === null || value === undefined) return '—';
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

function bindingLabel(r: BacktestRunSummary): string {
  if (!r.factor_bindings?.length) return '无';
  return r.factor_bindings
    .map(b => `${b.slot}=${b.factor_name || '#' + b.factor_id}`)
    .sort()
    .join('、');
}

function ComparisonContent({ study, items }: { study: StudyRecord; items: BacktestCompareItem[] }) {
  const runs = items.map(i => i.summary);
  const segments = runs.map(r => segmentName(study, r));
  const ranges = runs.map(r => `${r.start_date} ~ ${r.end_date}`);
  const strategies = items.map(i => strategyLabel(i.summary, i.build_seq ?? undefined));
  const bindings = runs.map(bindingLabel);

  const infoRows: { name: string; values: string[]; diff: boolean }[] = [
    { name: '样本段', values: segments, diff: new Set(segments).size > 1 },
    { name: '回测区间', values: ranges, diff: new Set(ranges).size > 1 },
    { name: '策略与版本', values: strategies, diff: new Set(strategies).size > 1 },
    { name: '挂载因子', values: bindings, diff: new Set(bindings).size > 1 },
  ];

  const paramKeys = Array.from(new Set(runs.flatMap(r => Object.keys(r.params ?? {})))).sort();
  for (const key of paramKeys) {
    const values = runs.map(r => r.params?.[key] ?? '—');
    if (new Set(values).size > 1) {
      infoRows.push({ name: `参数 · ${key}`, values, diff: true });
    }
  }

  const configKeys = Array.from(new Set(runs.flatMap(r => Object.keys(r.config ?? {})))).sort();
  for (const key of configKeys) {
    const values = runs.map(r => configValue(r.config?.[key]));
    if (new Set(values).size > 1) {
      infoRows.push({ name: `配置 · ${key}`, values, diff: true });
    }
  }

  const compareMetrics = study.market === 'crypto' ? cryptoMetrics : cnAMetrics;

  return (
    <>
      <BacktestChart items={items} />
      <div className="surface table-scroll">
        <table className="data-table compact work-compare">
          <thead>
            <tr>
              <th>指标 / 配置</th>
              {runs.map(r => (
                <th key={r.id}>
                  <div>#{r.id} {r.name || r.strategy_name}</div>
                  {r.name && r.name !== r.strategy_name && (
                    <div className="muted backtest-sub">{r.strategy_name}</div>
                  )}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {infoRows.map(row => (
              <tr key={row.name} className={row.diff ? 'work-diff' : ''}>
                <th>{row.name}</th>
                {row.values.map((value, i) => <td key={i} className="mono">{value}</td>)}
              </tr>
            ))}
            {compareMetrics.map(m => {
              const values = runs.map(m.read);
              const scores = values.map(v => v === null || !Number.isFinite(v) ? NaN : (m.lower ? -Math.abs(v) : v));
              const finite = scores.filter(Number.isFinite);
              const hasDiff = new Set(finite).size > 1;
              const best = hasDiff ? Math.max(...finite) : NaN;
              return (
                <tr key={m.label}>
                  <th>{m.label}</th>
                  {values.map((v, i) => (
                    <td
                      key={runs[i].id}
                      className={`mono${hasDiff && scores[i] === best ? ' blue strong' : ''}`}
                    >
                      {v === null || !Number.isFinite(v) ? '—' : m.format(v)}
                    </td>
                  ))}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </>
  );
}

export default function BacktestCompareDrawer({
  study,
  ids,
  onRemove,
  onClose,
}: {
  study: StudyRecord;
  ids: number[];
  onRemove: (id: number) => void;
  onClose: () => void;
}) {
  const { data, error, loading, retry } = useQuery(
    useCallback((signal: AbortSignal) => api.compareStudyBacktests(study.id, ids, signal), [study.id, ids]),
    { enabled: ids.length >= 2 && ids.length <= 4 },
  );
  const ordered = data ? ids.flatMap(n => data.filter(item => item.summary.id === n)) : [];

  return (
    <Dialog drawer wide title={`回测对比（${ids.length} 条）`} onClose={onClose}>
      <div className="drawer-toolbar">
        <div className="compare-chips">
          {ids.map(n => {
            const matched = data?.find(item => item.summary.id === n)?.summary;
            const title = matched ? (matched.name || matched.strategy_name) : '';
            return (
              <button
                type="button"
                key={n}
                className="filter selected"
                disabled={ids.length <= 2}
                title={ids.length <= 2 ? '至少保留 2 条回测进行对比' : `移出回测 #${n}`}
                onClick={() => onRemove(n)}
              >
                <span className="mono">#{n}</span>
                {title && <span className="truncate compare-chip-name">{title}</span>}
                {ids.length > 2 && <span aria-hidden="true">×</span>}
              </button>
            );
          })}
        </div>
      </div>
      <div className="drawer-body factor-drawer">
        <ErrorText message={error} retry={retry} />
        {ordered.length >= 2 ? (
          <ComparisonContent study={study} items={ordered} />
        ) : loading ? (
          <Empty>正在加载对比数据…</Empty>
        ) : null}
      </div>
    </Dialog>
  );
}
