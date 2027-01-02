import { useCallback, useState } from 'react';
import type { FormEvent, ReactNode } from 'react';
import { api } from '../api/client';
import { supportsCne5 } from './cne5Filters';
import type {
  CurationAssetScope, CurationOverride, CurationVerdict, FactorCurationRecord,
  FactorEvalWithDetail, FactorFullDetail, FactorKind, FactorArenaMembership, FactorRecord,
  FactorStatus, GruFactorSpec, LgbmFactorSpec, MarketDomain, MiningArenaFactorStatus, QuantileSummary,
  RelatedFactorSummary, ScopeCoverage, StudyRecord, UpdateFactor,
} from '../api/types';
import { miningArenaFactorOriginLabels, miningArenaFactorStatusLabels } from './ConsoleUI';
import { Dialog, Empty, ErrorText, Pagination, dateLabel, errorMessage, useQuery } from './ui';
import { ModelScopeSummary } from './ScopeFields';
import CombineDiffCard from './CombineDiffCard';
import FactorCne5 from './FactorCne5';
import { features, losses } from './gru';
import { preprocessing, targets, windows } from './combine';
import { factorSources } from './rollingFactorSet';
export { factorSources };
import { useStudyLabels, universeLabel, neutralizeLabel, execPriceLabel } from './studyLabels';
import { barIntervalLabel, cryptoNetSharpe, formatUtcMs, parseTsEval } from './crypto';
import { formatEvalHorizonTag, selectDefaultFactorEval } from './arenaJobConfig';
import type { Notify } from './ui';

export const factorStatuses = {
  accepted: { label: '已采纳', tone: 'green' },
  evaluated: { label: '已评测', tone: 'blue' },
  draft: { label: '草稿', tone: 'amber' },
  rejected: { label: '已拒绝', tone: 'red' },
} satisfies Record<FactorStatus, { label: string; tone: string }>;

const curationScopes: Record<CurationAssetScope, string> = {
  universal: '通用量价',
  stock_only: '股票专属',
  etf_only: 'ETF 专属',
  mixed_invalid: '跨池混用异常',
};

const curationVerdicts: Record<CurationVerdict, { label: string; tone: string }> = {
  keep: { label: '全局代表', tone: 'green' },
  dup_algebraic: { label: '代数等价重复', tone: 'muted' },
  dup_near_identical: { label: '截面极高相关重复', tone: 'muted' },
  low_coverage: { label: '有效覆盖率过低', tone: 'amber' },
  degenerate_ties: { label: '截面退化扎堆', tone: 'amber' },
  mixed_invalid: { label: '字段跨资产混用', tone: 'red' },
};
export const factorName = (name: string | null) => name || '(未命名)';
export const metric = (value: number | null | undefined, digits = 2) => value == null ? '—' : value.toFixed(digits);
export const percent = (value: number | null | undefined) => value == null ? '—' : `${metric(value * 100)}%`;
export const irTone = (value: number | null | undefined) => value == null ? 'muted' : value >= 1.5 ? 'green' : '';
export const returnTone = (value: number | null | undefined) => value == null ? 'muted' : value > 0 ? 'green' : '';

const countLabel = new Intl.NumberFormat('zh-CN');
const dateRange = (start: string | null, end: string | null) => start && end ? `${start} – ${end}` : '—';

export function FactorKindPill({ kind }: { kind: FactorKind }) {
  return <span className={`factor-kind mono ${kind === 'gru' ? 'cyan' : kind === 'lgbm' ? 'blue' : kind === 'linear' ? 'green' : 'muted'}`}>
    {kind.toUpperCase()}
  </span>;
}

export function FactorState({ status }: { status: FactorStatus }) {
  const { label, tone } = factorStatuses[status];
  return <span className={`job-state ${tone}`}><span className="dot" aria-hidden="true" />{label}</span>;
}

function FactGrid({ items }: { items: [string, ReactNode][] }) {
  return <dl className="factor-grid">{items.map(([label, value]) => (
    <div className="surface factor-card" key={label}><dt className="muted">{label}</dt><dd>{value}</dd></div>
  ))}</dl>;
}

function RelatedFactors({ title, items, navigate, busy }: {
  title: string;
  items: RelatedFactorSummary[];
  navigate: (id: number) => void;
  busy: boolean;
}) {
  return (
    <section className="surface factor-card">
      <h3>{title} <span className="mono muted">{items.length}</span></h3>
      {!items.length && <p className="muted">无</p>}
      <ul className="factor-related">
        {items.map((item) => <li key={item.id}>
          <button type="button" className="text-button mono" disabled={busy} onClick={() => navigate(item.id)}>
            <span className="muted">#{item.id}</span> {factorName(item.name)}
          </button>
          <FactorKindPill kind={item.kind} /><FactorState status={item.status} />
          <span className="mono muted">{item.universe ? universeLabel(item.universe) : '—'}　IR {metric(item.ir)}　Fitness {metric(item.fitness)}</span>
        </li>)}
      </ul>
    </section>
  );
}

async function copySource(value: string, button: HTMLButtonElement) {
  if (navigator.clipboard) {
    await navigator.clipboard.writeText(value);
    return;
  }
  const dialog = button.closest('dialog');
  if (!dialog) throw new Error('无法访问剪贴板');
  const input = document.createElement('textarea');
  input.value = value;
  input.className = 'factor-copy-buffer';
  dialog.append(input);
  try {
    input.select();
    if (!document.execCommand('copy')) throw new Error('无法访问剪贴板');
  } finally {
    input.remove();
    button.focus();
  }
}

function CurationCard({ curation, navigate, busy, setOverride }: {
  curation: FactorCurationRecord | null | undefined;
  navigate: (id: number) => void;
  busy: boolean;
  setOverride: (value: CurationOverride | null) => void;
}) {
  const override = curation?.manual_override ?? null;
  const verdict = curation && curation.curation_version > 0 ? curationVerdicts[curation.verdict] : null;
  const options: [CurationOverride | null, string][] = [
    [null, '自动'],
    ['force_keep', '强制保留'],
    ['force_skip', '强制跳过'],
  ];

  return (
    <section className="surface factor-card">
      <div className="section-heading">
        <h3>全局治理</h3>
        <div className="mode-switch" role="group" aria-label="人工治理干预">
          {options.map(([value, label]) => (
            <button type="button" key={label} disabled={busy}
              className={override === value ? 'active' : ''}
              aria-pressed={override === value}
              onClick={() => { if (override !== value) setOverride(value); }}>
              {label}
            </button>
          ))}
        </div>
      </div>
      {!curation || curation.curation_version === 0 ? (
        <p className="muted">待离线治理{override === 'force_keep' ? '（已标记强制保留）' : override === 'force_skip' ? '（已标记强制跳过）' : ''}</p>
      ) : (
        <div className="factor-times">
          {verdict && (
            <span className={`job-state ${verdict.tone}`}>
              <span className="dot" aria-hidden="true" />{verdict.label}
            </span>
          )}
          <span className="factor-kind mono muted">{curationScopes[curation.asset_scope]}</span>
          {curation.verdict === 'keep' && curation.folded_dup_count > 0 && (
            <span className="muted">已折叠 <span className="mono">{curation.folded_dup_count}</span> 个等价/近邻变体</span>
          )}
          {curation.canonical_factor_id != null && (
            <span className="muted">
              代表因子{' '}
              <button type="button" className="text-button mono" disabled={busy}
                onClick={() => navigate(curation.canonical_factor_id!)}>
                #{curation.canonical_factor_id}
              </button>
              {curation.canonical_corr != null && (
                <>（corr <span className="mono">{metric(curation.canonical_corr, 3)}</span>）</>
              )}
            </span>
          )}
          {curation.coverage_ratio != null && (
            <span className="muted">
              覆盖率 <span className="mono">{percent(curation.coverage_ratio)}</span>
              {'　'}同值率 <span className="mono">{percent(curation.max_tie_ratio)}</span>
              {'　'}日秩自相关 <span className="mono">{metric(curation.rank_autocorr_1d, 3)}</span>
            </span>
          )}
        </div>
      )}
    </section>
  );
}

function RangeMembershipsCard({
  memberships,
  busy,
  onToggle,
}: {
  memberships: FactorArenaMembership[];
  busy: boolean;
  onToggle: (arenaId: number, next: MiningArenaFactorStatus) => void;
}) {
  if (!memberships.length) return null;
  return (
    <section className="surface factor-card" aria-label="所属挖掘靶场">
      <h3>所属挖掘靶场（排斥圈）</h3>
      <div style={{ display: 'grid', gap: 8 }}>
        {memberships.map((m) => {
          const next: MiningArenaFactorStatus = m.status === 'accepted' ? 'rejected' : 'accepted';
          return (
            <div key={m.arena_id} className="toolbar" style={{ padding: 0 }}>
              <span>
                <strong className="mono">{m.arena_name}</strong>
                <span className="muted mono"> ({m.start_date} ~ {m.end_date})</span>
                <span className="muted"> · {miningArenaFactorOriginLabels[m.origin]} · </span>
                <span className={m.status === 'accepted' ? 'green' : 'muted'}>
                  {miningArenaFactorStatusLabels[m.status]}
                </span>
              </span>
              <button
                type="button"
                className="button"
                disabled={busy}
                onClick={() => onToggle(m.arena_id, next)}
              >
                {m.status === 'accepted' ? '移出排斥圈' : '纳入排斥圈'}
              </button>
            </div>
          );
        })}
      </div>
    </section>
  );
}

function Overview({
  detail,
  navigate,
  busy,
  setOverride,
  onToggleRange,
}: {
  detail: FactorFullDetail;
  navigate: (id: number) => void;
  busy: boolean;
  setOverride: (value: CurationOverride | null) => void;
  onToggleRange: (arenaId: number, next: MiningArenaFactorStatus) => void;
}) {
  const { factor, parents, children, evals } = detail;
  const [copyFeedback, setCopyFeedback] = useState('');
  return (
    <>
      <section className="surface factor-card">
        <h3>状态备注</h3>
        <p className="factor-note muted">{factor.status_note || '暂无备注'}</p>
      </section>
      {factor.kind === 'expr' && (
        <CurationCard curation={detail.curation} navigate={navigate} busy={busy} setOverride={setOverride} />
      )}
      <RangeMembershipsCard
        memberships={detail.arena_memberships ?? []}
        busy={busy}
        onToggle={onToggleRange}
      />
      <FactGrid items={[
        ['来源', factor.source_model
          ? <>{factorSources[factor.source]}　<span className="mono">{factor.source_model}</span></>
          : factorSources[factor.source]],
        ['发现截止水印', <span className="mono">{factor.discovery_end_date || '免检'}</span>],
        [factor.kind === 'gru' ? '配置哈希' : '表达式哈希', <span className="mono">{factor.expr_hash || '—'}</span>],
        ['历史评估数', <span className="mono">{evals.length}</span>],
        ['血缘统计', `${parents.length} 个父因子 / ${children.length} 个子因子`],
      ]} />
      {factor.kind !== 'gru' && <section className="surface log-panel">
        <div className="panel-heading bordered">
          <h3 className="strong">表达式源码</h3>
          <div className="row-buttons">
            <span className="muted" role="status">{copyFeedback}</span>
            <button type="button" className="button" disabled={!factor.expr_toml} onClick={(event) => {
              if (!factor.expr_toml) return;
              void copySource(factor.expr_toml, event.currentTarget).then(
                () => setCopyFeedback('已复制'), () => setCopyFeedback('复制失败，可手动复制'),
              );
            }}>复制</button>
          </div>
        </div>
        <pre className="mono">{factor.expr_toml || '—'}</pre>
      </section>}
      <RelatedFactors title="父因子" items={parents} navigate={navigate} busy={busy} />
      <RelatedFactors title="衍生子因子" items={children} navigate={navigate} busy={busy} />
    </>
  );
}

function FactorBar({ share, tone }: { share: number; tone: 'blue' | 'green' | 'red' }) {
  return <span className="factor-bar" aria-hidden="true">
    <span className={tone} style={{ width: `${Math.min(100, Math.max(0, share * 100))}%` }} />
  </span>;
}

function Quantiles({ data }: { data: QuantileSummary | null }) {
  const max = Math.max(0, ...(data?.buckets.map((bucket) => Math.abs(bucket.ann_excess_return ?? 0)) ?? []));
  return (
    <section className="surface factor-card">
      <h3>五分位收益</h3>
      {!data ? <p className="muted">暂无分位数据</p> : <>
        <ul className="factor-bars">
          {data.buckets.map((bucket) => <li key={bucket.label}>
            <span className="mono">{bucket.label}</span>
            <FactorBar share={max ? Math.abs(bucket.ann_excess_return ?? 0) / max : 0}
              tone={bucket.ann_excess_return < 0 ? 'red' : 'green'} />
            <span className={`mono numeric ${bucket.ann_excess_return < 0 ? 'red' : returnTone(bucket.ann_excess_return)}`}>
              {percent(bucket.ann_excess_return)}
            </span>
            <span className={`mono numeric ${irTone(bucket.ir)}`}>IR {metric(bucket.ir)}</span>
          </li>)}
        </ul>
        <p className="muted">首尾年化收益差 <span className="mono">{percent(data.top_bottom_spread_ann)}</span>
          {'　'}单调性 <span className="mono">{metric(data.monotonicity)}</span></p>
      </>}
    </section>
  );
}

function TsEquityCurve({ rows }: { rows: { day_utc_ms: number; equity: number; benchmark_equity: number }[] }) {
  if (rows.length < 2) return null;
  const w = 640;
  const h = 180;
  const pad = 12;
  const all = rows.flatMap((r) => [r.equity, r.benchmark_equity]);
  const lo = Math.min(...all);
  const hi = Math.max(...all);
  const span = Math.max(hi - lo, 1e-6);
  const x = (i: number) => pad + (i / (rows.length - 1)) * (w - pad * 2);
  const y = (v: number) => h - pad - ((v - lo) / span) * (h - pad * 2);
  const eqPath = rows.map((r, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${y(r.equity).toFixed(1)}`).join('');
  const bmPath = rows.map((r, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)},${y(r.benchmark_equity).toFixed(1)}`).join('');
  return (
    <section className="surface factor-card">
      <div className="section-heading">
        <h3>净值曲线 vs BTC 买入持有</h3>
        <span className="muted">蓝线策略净值 · 灰线基准净值</span>
      </div>
      <svg className="cta-curve" viewBox={`0 0 ${w} ${h}`} role="img" aria-label="策略与基准净值曲线">
        <path d={bmPath} fill="none" stroke="var(--muted)" strokeWidth="1.5" strokeDasharray="4 3" />
        <path d={eqPath} fill="none" stroke="var(--blue, #3b82f6)" strokeWidth="2" />
      </svg>
    </section>
  );
}

function Evaluations({
  items,
  preferredEvalId,
  preferredIcHorizon,
}: {
  items: FactorEvalWithDetail[];
  preferredEvalId?: number;
  preferredIcHorizon?: number;
}) {
  const labels = useStudyLabels();
  const [selectedId, setSelectedId] = useState<number>();
  const selected =
    items.find((item) => item.id === selectedId)
    ?? selectDefaultFactorEval(items, { preferredEvalId, preferredIcHorizon });
  if (!selected) return <Empty>暂无评估记录</Empty>;
  const ts = parseTsEval(selected);
  const isCrypto = selected.market === 'crypto' || ts != null;
  const history = (
    <div className="factor-eval-options" role="group" aria-label="历史评估">
      {items.map((item) => {
        const report = item === selected ? ts : parseTsEval(item);
        const fee = item.fee_bps ?? report?.fee_bps ?? ts?.fee_bps;
        return <button type="button" key={item.id} aria-pressed={item.id === selected.id}
          className={`filter ${item.id === selected.id ? 'selected' : ''}`} onClick={() => setSelectedId(item.id)}>
          {isCrypto ? <>
            <span className="mono">
              {barIntervalLabel(item.bar_interval ?? report?.interval)}　净夏普 {metric(cryptoNetSharpe(report?.metrics, item.ir))}
              {'　'}回撤 {percent(report?.metrics.max_drawdown ?? item.max_drawdown)}
            </span>
            <span className="muted">{dateRange(item.start_date, item.end_date)}{fee != null && `　费率 ${fee} bps`}</span>
          </> : <>
            <span className="mono">{labels.universe(item.universe)} · {formatEvalHorizonTag(item.ic_horizon)}　IR {metric(item.ir)}　Fitness {metric(item.fitness)}</span>
            <span className="muted">
              {dateRange(item.start_date, item.end_date)}　{neutralizeLabel(item.neutralize)} / {execPriceLabel(item.exec_price)}
              {item.fee_bps != null && item.fee_bps > 0 ? ` / ${item.fee_bps} bps` : ''}
            </span>
          </>}
        </button>;
      })}
    </div>
  );
  if (ts) {
    const m = ts.metrics;
    const showTurnover = ts.subperiods.some((sp) => sp.daily_turnover != null);
    return (
      <>
        {history}
        <FactGrid items={[
          ['扣费净夏普 / 毛夏普', `${metric(m.net_sharpe)} / ${metric(m.gross_sharpe)}`],
          ['索提诺 / 卡玛', `${metric(m.net_sortino)} / ${metric(m.net_calmar)}`],
          ['总净收益 / 年化净收益', `${percent(m.total_net_return)} / ${percent(m.ann_net_return)}`],
          ['最大回撤', percent(m.max_drawdown)],
          ['获利因子', metric(m.profit_factor)],
          ['日均换手 / 边际 (bps)', `${percent(m.daily_turnover)} / ${metric(m.net_bps_per_turnover, 1)}`],
          ['多头净夏普 / 收益', `${metric(m.long_net_sharpe)} / ${percent(m.long_net_return)}`],
          ['空头净夏普 / 收益', `${metric(m.short_net_sharpe)} / ${percent(m.short_net_return)}`],
          ['手续费 / 资金费拖累', `${percent(m.total_fee_drag)} / ${percent(m.total_funding_drag)}`],
          ['相对 HODL 超额', percent(m.excess_vs_hodl)],
          ['跨段正收益比', percent(m.positive_subperiod_ratio)],
          ['有效覆盖率', percent(m.valid_coverage_ratio)],
        ]} />
        <TsEquityCurve rows={ts.daily_curve} />
        {ts.subperiods.length > 0 && (
          <section className="surface factor-card">
            <h3>分时段稳健性</h3>
            <div className="table-scroll"><table className="data-table compact">
              <thead><tr><th>时段</th><th className="numeric">Bar 数</th><th className="numeric">净收益</th>
                <th className="numeric">净夏普</th><th className="numeric">最大回撤</th>
                {showTurnover && <th className="numeric">日均换手</th>}</tr></thead>
              <tbody>{ts.subperiods.map((sp) => (
                <tr key={'index' in sp ? sp.index : `${sp.label}-${sp.start_time_ms}`} className="mono">
                  <td>
                    {'index' in sp ? `第 ${sp.index + 1} 段` : sp.label}
                    <div className="muted">{formatUtcMs(sp.start_time_ms)} – {formatUtcMs(sp.end_time_ms)}</div>
                  </td>
                  <td className="numeric">{sp.bars}</td>
                  <td className="numeric">{percent('net_return' in sp ? sp.net_return : sp.total_net_return)}</td>
                  <td className="numeric">{metric(sp.net_sharpe)}</td>
                  <td className="numeric">{percent(sp.max_drawdown)}</td>
                  {showTurnover && <td className="numeric">{percent(sp.daily_turnover)}</td>}
                </tr>
              ))}</tbody>
            </table></div>
          </section>
        )}
      </>
    );
  }
  const { detail } = selected;
  return (
    <>
      {history}
      <FactGrid items={[
        ['IR', <span className={`mono ${irTone(selected.ir)}`}>{metric(selected.ir)}</span>],
        ['Fitness', <span className="mono">{metric(selected.fitness)}</span>],
        ['RankIC / IR', <span className="mono">{metric(selected.rank_ic_mean, 4)} / {metric(selected.rank_ic_ir)}</span>],
        ['年化超额收益', <span className={`mono ${returnTone(selected.ann_excess_return)}`}>{percent(selected.ann_excess_return)}</span>],
        ['最大回撤', <span className="mono red">{percent(selected.max_drawdown)}</span>],
        ['Calmar', <span className="mono">{metric(selected.calmar)}</span>],
        ['双边换手', <span className="mono">{percent(selected.two_sided_turnover)}</span>],
        ['单调性 / 胜率', <span className="mono">{metric(selected.monotonicity)} / {percent(selected.win_days_ratio)}</span>],
      ]} />
      <dl className="surface factor-config">
        {[
          ['基准', labels.benchmark(selected.benchmark)], ['中性化', neutralizeLabel(selected.neutralize)], ['成交价', execPriceLabel(selected.exec_price)],
          ...(selected.fee_bps != null && selected.fee_bps > 0 ? [['单边手续费率', `${selected.fee_bps} bps`]] : []),
          ['衰减', selected.decay], ['截断', percent(selected.truncation)], ['IC 周期', selected.ic_horizon],
          ['平均持仓 / 股票池', `${metric(selected.avg_long_count, 1)} / ${metric(selected.avg_pool_count, 1)}`],
        ].map(([label, value]) => <div key={label}><dt className="muted">{label}</dt><dd className="mono">{value}</dd></div>)}
      </dl>
      {detail.scope_coverage && <CoverageTable key={selected.id} coverage={detail.scope_coverage} />}
      <Quantiles data={detail.quantiles} />
      <section className="surface">
        <div className="panel-heading bordered"><h3 className="strong">年度明细</h3></div>
        {detail.yearly_breakdown.length ? <div className="table-scroll">
          <table className="data-table compact" aria-label="年度明细">
            <thead><tr>{['年份', '交易日', '年化超额', 'IR', 'Fitness', '最大回撤', '双边换手'].map((title) =>
              <th key={title} scope="col" className="numeric">{title}</th>)}</tr></thead>
            <tbody>{detail.yearly_breakdown.map((row) => <tr key={row.year}>
              <td className="numeric mono">{row.year}</td><td className="numeric mono">{row.trading_days}</td>
              <td className={`numeric mono ${returnTone(row.ann_excess_return)}`}>{percent(row.ann_excess_return)}</td>
              <td className={`numeric mono ${irTone(row.ir)}`}>{metric(row.ir)}</td>
              <td className="numeric mono">{metric(row.fitness)}</td><td className="numeric mono red">{percent(row.max_drawdown)}</td>
              <td className="numeric mono">{percent(row.two_sided_turnover)}</td>
            </tr>)}</tbody>
          </table>
        </div> : <Empty>暂无年度明细</Empty>}
      </section>
    </>
  );
}

function CoverageTable({ coverage }: { coverage: ScopeCoverage }) {
  const [page, setPage] = useState(0);
  const size = 12;
  const { daily, prediction_ratio, universe_ratio } = coverage;
  return <details className="surface factor-card">
    <summary>信号覆盖率 · 预测范围 {percent(prediction_ratio)} · 母池 {percent(universe_ratio)}</summary>
    <div className="table-scroll">
      <table className="data-table compact" aria-label="逐日信号覆盖">
        <thead><tr><th>交易日</th><th className="numeric">母池股票</th>
          <th className="numeric">预测范围</th><th className="numeric">有效信号</th></tr></thead>
        <tbody>{daily.slice(page * size, (page + 1) * size).map(row => <tr className="mono" key={row.date}>
          <td>{row.date}</td><td className="numeric">{row.universe_count}</td>
          <td className="numeric">{row.prediction_count}</td><td className="numeric">{row.signal_count}</td>
        </tr>)}</tbody>
      </table>
    </div>
    <Pagination page={page} hasNext={(page + 1) * size < daily.length} onChange={setPage} />
  </details>;
}

function GruModel({ spec }: { spec: GruFactorSpec }) {
  const c = spec.gru_config;
  const g = c.gru;
  const labels = useStudyLabels();
  return <>
    <ModelScopeSummary config={c} selectionUniverse={spec.selection_universe} />
    <FactGrid items={[
      ['训练股票池 / 基准', labels.universe(spec.train_universe) + ' / ' + labels.benchmark(spec.train_benchmark)],
      ['训练区间', dateRange(spec.train_start_date, spec.train_end_date)],
      ['特征通道', <>{features[c.feature_set]}{spec.factor_set_id && <span>因子集 #{spec.factor_set_id}</span>}
        {spec.extra_factors.length > 0 && <details><summary>附加公式 {spec.extra_factors.length} 个</summary>
          {spec.extra_factors.map(f => <div key={f.expr_hash}>{f.name}</div>)}</details>}</>],
      ['网络结构', <>
        <span>回看 {c.seq_len} 天，隐藏层宽度 {g.hidden_size}，共 {g.num_layers} 层</span>
        <span>丢弃率 {g.dropout}，层归一化{g.layer_norm ? '开启' : '关闭'}</span>
      </>],
      ['训练参数', <>
        <span>{losses[g.loss]}，学习率 {g.learning_rate}</span>
        <span>最多 {g.epochs} 轮，早停耐心 {g.early_stopping_patience} 轮</span>
        <span>随机种子 {g.seeds.join(', ')}</span>
      </>],
      [windows[c.window_mode], <>
        <span>训练 {c.train_window} 天，验证 {c.valid_window} 天</span>
        <span>每 {c.retrain_every} 天重训，隔离 {c.embargo_days ?? c.label_horizon + 1} 天</span>
        <span>预测 {c.label_horizon} 天，{targets[c.label_mode]}，{preprocessing[c.preprocess]}</span>
      </>],
      ['模型归档', <><span className="mono" title={spec.model_blob_sha256}>SHA-256 {spec.model_blob_sha256.slice(0, 12)}</span>
        <span>{spec.folds.length} 折，{spec.folds.reduce((sum, f) => sum + f.seeds.length, 0)} 个种子模型</span></>],
      ['样本外预测单元格', countLabel.format(spec.oos_predicted_cells)],
    ]} />
    <section className="surface factor-card">
      <h3>分折早停明细</h3>
      <div className="table-scroll"><table className="data-table">
        <thead><tr><th>折次</th><th>预测区间</th><th>种子</th><th>最佳轮次 / 训练轮数</th><th>最佳验证损失</th></tr></thead>
        <tbody>{spec.folds.flatMap(f => f.seeds.map(seed =>
          <tr className="mono" key={f.fold_index + '-' + seed.seed}>
            <td>{f.fold_index + 1}</td><td>{dateRange(f.pred_start, f.pred_end)}</td><td>{seed.seed}</td>
            <td>{seed.best_epoch} / {seed.epochs_run}</td><td>{metric(seed.best_valid_loss)}</td>
          </tr>))}</tbody>
      </table></div>
    </section>
  </>;
}

function Combination({ spec, navigate, busy }: { spec: LgbmFactorSpec; navigate: (id: number) => void; busy: boolean }) {
  const config = spec.combine_config;
  const labels = useStudyLabels();
  const [search, setSearch] = useState('');
  const inputs = spec.input_factors.filter((f) =>
    `#${f.id ?? ''} ${f.name} ${f.expr_hash}`.toLowerCase().includes(search.trim().toLowerCase()));
  return (
    <>
      {spec.combine_diff && <CombineDiffCard diff={spec.combine_diff} />}
      <ModelScopeSummary config={config} selectionUniverse={spec.selection_universe} />
      <FactGrid items={[
        ...(spec.factor_set_id ? [['输入因子集', spec.factor_set_name ?? '#' + spec.factor_set_id] as [string, string]] : []),
        ['训练股票池 / 基准', <><span className="mono">{labels.universe(spec.train_universe)} / {labels.benchmark(spec.train_benchmark)}</span>
          <span className="muted">至少上市 {spec.train_min_list_days} 天</span></>],
        ['训练区间', <span className="mono">{dateRange(spec.train_start_date, spec.train_end_date)}</span>],
        ['样本外预测单元格', <span className="mono">{countLabel.format(spec.oos_predicted_cells)}</span>],
        [windows[config.window_mode], <>
          <span>训练 {config.train_window} 天，验证 {config.valid_window} 天</span>
          <span>每 {config.retrain_every} 天重训，隔离 {config.embargo_days ?? config.label_horizon + 1} 天</span>
          <span>预测收益周期（交易日） {config.label_horizon}</span>
          <span>预测目标 {targets[config.label_mode]}</span>
          <span>特征预处理 {preprocessing[config.preprocess]}</span>
        </>],
      ]} />
      <section className="surface factor-card">
        <h3>{config.linear ? '特征权重与稳定性' : '特征重要性'}</h3>
        {!spec.feature_importance.length && <p className="muted">暂无特征重要性数据</p>}
        <ul className="factor-bars factor-importance">
          {(() => {
            const maxGain = Math.max(0.0001, ...spec.feature_importance.map((r) => r.gain_share ?? 0));
            return spec.feature_importance.slice(0, 15).map((row) => <li key={row.expr_hash}>
              <span className="mono" title={row.name}>{row.name}</span>
              <FactorBar share={(row.gain_share ?? 0) / maxGain} tone={config.linear ? 'green' : 'blue'} />
              <span className="mono numeric">{percent(row.gain_share)}</span>
              {config.linear
                ? <span className="mono muted numeric" title={`跨折标准差 ${metric(row.coef_std, 4)}`}>
                    {row.mean_coef != null ? `${row.mean_coef >= 0 ? '+' : ''}${metric(row.mean_coef, 4)} ± ${metric(row.coef_std, 4)}` : '—'}
                  </span>
                : <span className="mono muted numeric">分裂 {metric(row.split, 0)}</span>}
            </li>);
          })()}
        </ul>
      </section>
      <section className="surface">
        <div className="panel-heading bordered">
          <h3 className="strong">逐折训练记录</h3>
          {spec.folds.length > 0 && !config.linear && (() => {
            const iters = spec.folds.map((f) => f.best_iteration).sort((a, b) => a - b);
            const mid = Math.floor(iters.length / 2);
            const median = iters.length % 2 ? iters[mid] : Math.round((iters[mid - 1] + iters[mid]) / 2);
            const maxRound = spec.combine_config.lgbm.num_boost_round;
            const earlyCount = iters.filter((n) => n <= 5).length;
            const cappedCount = iters.filter((n) => n >= maxRound).length;
            return <div className="toolbar-actions mono muted">
              <span>早停中位 {median} 轮 ({iters[0]}~{iters[iters.length - 1]})</span>
              {earlyCount > 0 && <span className="amber">极早停(≤5轮) {earlyCount} 折</span>}
              {cappedCount > 0 && <span className="amber">触顶({maxRound}轮) {cappedCount} 折</span>}
            </div>;
          })()}
        </div>
        {spec.folds.length ? <div className="table-scroll">
          <table className="data-table compact" aria-label="逐折训练记录">
            <thead><tr>
              <th scope="col" className="numeric">折序号</th><th scope="col">训练期</th>
              <th scope="col">验证期</th><th scope="col">预测期</th>
              <th scope="col" className="numeric" title="训练 / 验证 / 预测">样本数</th>
              <th scope="col" className="numeric">{config.linear ? '选中 α / 活跃特征' : '早停轮次'}</th>
              <th scope="col" className="numeric">{config.linear && config.linear.valid_metric === 'rank_ic' ? '验证 −RankIC' : '验证集误差'}</th>
            </tr></thead>
            <tbody>{spec.folds.map((fold) => <tr key={fold.fold_index} className="mono">
              <td className="numeric">{fold.fold_index}</td>
              <td>{dateRange(fold.train_start, fold.train_end)}</td><td>{dateRange(fold.valid_start, fold.valid_end)}</td>
              <td>{dateRange(fold.pred_start, fold.pred_end)}</td>
              <td className="numeric">{[fold.train_samples, fold.valid_samples, fold.pred_samples].map((n) => countLabel.format(n)).join(' / ')}</td>
              {config.linear
                ? <td className="numeric">{fold.selected_alpha != null ? fold.selected_alpha : '—'} / {fold.active_features ?? '—'}</td>
                : <td className="numeric" title={`共运行 ${fold.iterations_run} 轮`}>{fold.best_iteration}</td>}
              <td className="numeric">{metric(fold.best_valid_loss, 6)}</td>
            </tr>)}</tbody>
          </table>
        </div> : <Empty>暂无逐折训练记录</Empty>}
      </section>
      <section className="surface factor-card">
        <h3>输入因子快照</h3>
        {spec.input_factors.length > 10 && <input type="search" aria-label="搜索输入因子快照" placeholder="搜索 ID、名称或哈希值"
          value={search} onChange={(e) => setSearch(e.target.value)} />}
        {!inputs.length && <p className="muted">暂无匹配的输入因子</p>}
        <ul className="factor-related">
          {inputs.map((input) => {
            const { id } = input;
            return <li key={input.expr_hash} className="mono">
              {id != null ? <button type="button" className="text-button" disabled={busy} onClick={() => navigate(id)}>
                <span className="muted">#{id}</span> {input.name}
              </button> : <span>{input.name}</span>}
              <span className="muted nowrap">预热 {input.warmup_days} 天</span>
              <span className="muted">{input.expr_hash}</span>
            </li>;
          })}
        </ul>
      </section>
    </>
  );
}

function MetadataForm({ canEditStatus, factor, busy, error, save, cancel }: {
  canEditStatus: boolean;
  factor: FactorRecord;
  busy: boolean;
  error: string | undefined;
  save: (input: UpdateFactor) => void;
  cancel: () => void;
}) {
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    const status = values.get('status') as FactorStatus;
    const input: UpdateFactor = {};
    if (canEditStatus && status !== factor.status) input.status = status;
    for (const field of ['name', 'description', 'status_note'] as const) {
      if (!values.has(field)) continue;
      const value = String(values.get(field) ?? '').trim() || null;
      if (value !== factor[field]) input[field] = value;
    }
    if (Object.keys(input).length) save(input);
    else cancel();
  }

  return (
    <form className="surface factor-card" onSubmit={submit}>
      <fieldset className="form-stack" disabled={busy}>
        <div className="field-grid two">
          <label>名称<input name="name" className="mono" defaultValue={factor.name ?? ''} /></label>
          {canEditStatus && (
            <label>状态<select name="status" defaultValue={factor.status}>
              {Object.entries(factorStatuses).map(([value, { label }]) => <option key={value} value={value}>{label}</option>)}
            </select></label>
          )}
        </div>
        <label>描述<textarea name="description" rows={2} defaultValue={factor.description ?? ''} /></label>
        {canEditStatus && (
          <label>状态备注<textarea name="status_note" rows={2} defaultValue={factor.status_note ?? ''} /></label>
        )}
        <ErrorText message={error} />
        <div className="row-buttons">
          <button type="submit" className="button primary">{busy ? '保存中…' : '保存'}</button>
          <button type="button" className="button" onClick={cancel}>取消</button>
        </div>
      </fieldset>
    </form>
  );
}

export default function FactorDrawer({
  studyId,
  study,
  market,
  rangeContext,
  canEditStatus = false,
  id,
  notify,
  onClose,
  onNavigate,
  onUpdated,
  initialTab,
  onDeriveCombine,
  onOpenImportance,
}: {
  initialTab?: 'overview' | 'evals' | 'cne5' | 'lgbm' | 'gru';
  onDeriveCombine?: (detail: FactorFullDetail) => void;
  onOpenImportance?: (factorId: number) => void;
  studyId?: number;
  study?: StudyRecord;
  market?: MarketDomain;
  rangeContext?: { arenaId: number; arenaName: string; icHorizon?: number };
  canEditStatus?: boolean;
  id: number;
  notify: Notify;
  onClose: () => void;
  onNavigate: (id: number) => void;
  onUpdated: () => void;
}) {
  const isGlobal = studyId == null;
  const readStudy = useCallback((signal: AbortSignal) => api.study(studyId!, signal), [studyId]);
  const needsStudy = !isGlobal && market !== 'crypto' && study?.id !== studyId;
  const context = useQuery(readStudy, { enabled: needsStudy });
  const current = study?.id === studyId ? study : context.data?.study;
  const stockStudy = current && current.id === studyId && market !== 'crypto' && supportsCne5(current) ? current : undefined;
  const effectiveCanEditStatus = !isGlobal && canEditStatus;
  const readFactor = useCallback((signal: AbortSignal) => api.factor(id, signal, studyId), [id, studyId]);
  const detail = useQuery(readFactor);
  const readRanges = useCallback(
    (signal: AbortSignal) => api.miningArenas({ market: market ?? 'cn_a', status: 'active', limit: 200 }, signal),
    [market],
  );
  const rangesQuery = useQuery(readRanges, { enabled: isGlobal });
  const activeRanges = rangesQuery.data?.items.map((item) => item.arena) ?? [];
  const [evalRangeId, setEvalRangeId] = useState<string>(rangeContext ? String(rangeContext.arenaId) : '');
  const [requestedTab, setTab] = useState(initialTab);
  const [editing, setEditing] = useState(false);
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState<string>();
  const [feedback, setFeedback] = useState('');
  const data = detail.data;
  const factor = data?.factor;
  const spec = factor && (factor.kind === 'lgbm' || factor.kind === 'linear') ? data?.lgbm_spec : null;

  const tab = requestedTab === 'overview' || requestedTab === 'evals' ? requestedTab
    : requestedTab === 'cne5' && stockStudy ? 'cne5'
    : data?.gru_spec ? 'gru' : spec ? 'lgbm' : 'overview';

  function toggleEditor(open: boolean) {
    setEditing(open);
    setActionError(undefined);
    setFeedback('');
  }

  function navigate(nextId: number) {
    if (nextId === id || busy) return;
    toggleEditor(false);
    setTab(undefined);
    onNavigate(nextId);
  }

  async function save(input: UpdateFactor, message: string) {
    if (busy) return;
    setBusy(true);
    setActionError(undefined);
    setFeedback('');
    try {
      const payload = isGlobal ? { name: input.name, description: input.description } : input;
      const updated = await api.updateFactor(id, payload, studyId);
      detail.update(() => updated);
      setEditing(false);
      setFeedback(message);
      onUpdated();
      notify(message);
    } catch (error) {
      setActionError(errorMessage(error));
    } finally {
      setBusy(false);
    }
  }

  async function toggleRangeMembership(arenaId: number, next: MiningArenaFactorStatus) {
    if (busy) return;
    setBusy(true);
    setActionError(undefined);
    setFeedback('');
    try {
      await api.updateMiningArenaFactorStatus(arenaId, id, { status: next });
      detail.retry();
      onUpdated();
      const message = next === 'accepted' ? `已将因子 #${id} 纳入靶场 #${arenaId} 排斥圈` : `已将因子 #${id} 移出靶场 #${arenaId} 排斥圈`;
      setFeedback(message);
      notify(message);
    } catch (error) {
      setActionError(errorMessage(error));
    } finally {
      setBusy(false);
    }
  }

  async function submitRangeEval() {
    const target = evalRangeId || (activeRanges[0] ? String(activeRanges[0].id) : '');
    if (!target || busy) return;
    setBusy(true);
    setActionError(undefined);
    setFeedback('');
    try {
      const job = await api.submitArenaFactorEval(target, {
        factor: String(id),
      });
      const message = `已提交靶场评测任务 #${job.task_id}`;
      setFeedback(message);
      notify(message);
    } catch (error) {
      setActionError(errorMessage(error));
    } finally {
      setBusy(false);
    }
  }

  async function saveOverride(value: CurationOverride | null) {
    if (busy) return;
    setBusy(true);
    setActionError(undefined);
    setFeedback('');
    const label = value === 'force_keep' ? '强制保留' : value === 'force_skip' ? '强制跳过' : '自动治理';
    try {
      const updated = await api.setCurationOverride(id, value);
      detail.update((current) => ({ ...current, curation: updated }));
      const message = `因子 #${id} 已设为${label}`;
      setFeedback(message);
      notify(message);
    } catch (error) {
      setActionError(errorMessage(error));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog drawer busy={busy} onClose={onClose} title={<>
      <span className="drawer-title factor-title">
        <span className="mono muted">#{id}</span>
        {factor && <>
          <span className="truncate" title={factorName(factor.name)}>{factorName(factor.name)}</span>
          <FactorKindPill kind={factor.kind} /><FactorState status={factor.status} />
        </>}
      </span>
      {factor?.description && <span className="factor-description muted">{factor.description}</span>}
    </>}>
      <div className="drawer-body factor-drawer" key={id}>
        <ErrorText message={detail.error && `因子详情　${detail.error}`} retry={detail.retry} />
        {detail.loading && <Empty>正在加载因子…</Empty>}
        {data && <>
          {data.input_issue && <div role="alert" className="surface factor-card red">{data.input_issue.message}</div>}
          <div className="toolbar factor-actions">
            <div className="row-buttons">
              {spec && onDeriveCombine && <button className="button primary" disabled={busy || editing}
                onClick={() => onDeriveCombine(data)}>以此派生任务</button>}
              {spec && onOpenImportance && <button className="button" disabled={busy || editing}
                onClick={() => onOpenImportance(id)}>查看特征重要性 →</button>}
              {effectiveCanEditStatus && <>
                <span title={data.input_issue?.kind === 'mismatch' ? data.input_issue.message : !data.evals.length ? '至少完成一次评估后才能采纳' : undefined}>
                  <button type="button" className="button success" disabled={busy || editing || data.input_issue?.kind === 'mismatch' || data.factor.status === 'accepted' || !data.evals.length}
                    aria-describedby={!data.evals.length ? 'factor-accept-help' : undefined}
                    onClick={() => void save({ status: 'accepted' }, `已采纳因子 #${id}`)}>采纳</button>
                </span>
                {!data.evals.length && <span id="factor-accept-help" className="sr-only">至少完成一次评估后才能采纳</span>}
                <button type="button" className="button danger" disabled={busy || editing || data.factor.status === 'rejected'}
                  onClick={() => void save({ status: 'rejected' }, `已拒绝因子 #${id}`)}>拒绝</button>
              </>}
              <button type="button" className="button" disabled={busy || data.input_issue?.kind === 'mismatch'} aria-expanded={editing}
                onClick={() => toggleEditor(!editing)}>编辑元信息</button>
            </div>
            <div className="factor-times muted">
              <span>创建 <time className="mono" dateTime={data.factor.created_at} title={data.factor.created_at}>{dateLabel(data.factor.created_at)}</time></span>
              <span>更新 <time className="mono" dateTime={data.factor.updated_at} title={data.factor.updated_at}>{dateLabel(data.factor.updated_at)}</time></span>
            </div>
          </div>
          {isGlobal && activeRanges.length > 0 && data.factor.kind !== 'lgbm' && data.factor.kind !== 'linear' && (
            <div className="surface factor-card toolbar" style={{ gap: 8 }}>
              <select
                aria-label="选择评测靶场"
                style={{ maxWidth: 220 }}
                value={evalRangeId || String(activeRanges[0].id)}
                onChange={(e) => setEvalRangeId(e.target.value)}
              >
                {activeRanges.map((r) => (
                  <option key={r.id} value={r.id}>{r.name} ({r.start_date} ~ {r.end_date})</option>
                ))}
              </select>
              <button type="button" className="button primary" disabled={busy} onClick={() => void submitRangeEval()}>
                在靶场中评测
              </button>
            </div>
          )}
          {editing ? <MetadataForm canEditStatus={effectiveCanEditStatus} factor={data.factor} busy={busy} error={actionError}
            save={(input) => void save(input, `已更新因子 #${id}`)} cancel={() => toggleEditor(false)} /> :
            <ErrorText message={actionError} />}
          {feedback && <div className="job-state green" role="status"><span className="dot" aria-hidden="true" />{feedback}</div>}
          {needsStudy && <ErrorText message={context.error} retry={context.retry} />}
          <div className="drawer-toolbar factor-tabs">
            <div className="drawer-tabs" role="group" aria-label="因子详情">
              <button type="button" aria-pressed={tab === 'overview'} onClick={() => setTab('overview')}>{data.gru_spec ? '概览' : '概览与源码'}</button>
              <button type="button" aria-pressed={tab === 'evals'} onClick={() => setTab('evals')}>评估明细 ({data.evals.length})</button>
              {stockStudy && <button type="button" aria-pressed={tab === 'cne5'} onClick={() => setTab('cne5')}>风格与纯 Alpha</button>}
              {data.gru_spec && <button type="button" aria-pressed={tab === 'gru'} onClick={() => setTab('gru')}>GRU 模型</button>}
              {spec && <button type="button" aria-pressed={tab === 'lgbm'} onClick={() => setTab('lgbm')}>因子合成</button>}
            </div>
          </div>
          {tab === 'overview' && <Overview detail={data} navigate={navigate} busy={busy}
            setOverride={(v) => void saveOverride(v)}
            onToggleRange={(rid, next) => void toggleRangeMembership(rid, next)} />}
          {tab === 'cne5' && stockStudy && <FactorCne5 key={stockStudy.id} study={stockStudy} factorId={id} />}
          {tab === 'evals' && (
            <Evaluations
              items={data.evals}
              preferredEvalId={
                rangeContext
                  ? data.arena_memberships?.find((m) => m.arena_id === rangeContext.arenaId)?.eval_id
                  : undefined
              }
              preferredIcHorizon={
                rangeContext
                  ? (rangeContext.icHorizon ?? activeRanges.find((r) => r.id === rangeContext.arenaId)?.ic_horizon)
                  : undefined
              }
            />
          )}
          {tab === 'gru' && data.gru_spec && <GruModel spec={data.gru_spec} />}
          {tab === 'lgbm' && spec && <Combination spec={spec} navigate={navigate} busy={busy} />}
        </>}
      </div>
    </Dialog>
  );
}
