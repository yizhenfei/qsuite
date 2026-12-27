import { useCallback, useMemo, useState } from 'react';
import { api } from '../api/client';
import type {
  BacktestCompareItem,
  BacktestMetrics,
  BacktestRunDetail,
  HoldoutBacktestPairDetail,
  MarketDomain,
  StudyRecord,
} from '../api/types';
import { equityPoint, formatNum, formatPct, strategyLabel, totalFeesValue } from './backtest';
import { barIntervalLabel, liquidityRoleLabel } from './crypto';
import { Dialog, Empty, ErrorText, Pagination, useQuery } from './ui';
import { usePageSearch } from './usePageSearch';

type Point = { x: number; y: number };
type ChartMode = 'stitched' | 'oos';

function samplePoints(points: Point[], preserveIndex?: number): Point[] {
  if (points.length <= 600) return points;
  const result = [points[0]];
  const step = Math.ceil((points.length - 2) / 299);
  for (let i = 1; i < points.length - 1; i += step) {
    let low = points[i], high = points[i];
    let preserved: Point | undefined;
    for (let j = i; j < Math.min(points.length - 1, i + step); j++) {
      if (points[j].y < low.y) low = points[j];
      if (points[j].y > high.y) high = points[j];
      if (preserveIndex !== undefined && points[j].x === preserveIndex) preserved = points[j];
    }
    const bucket = low === high ? [low] : (low.x < high.x ? [low, high] : [high, low]);
    if (preserved && !bucket.some((b) => b.x === preserved!.x)) {
      bucket.push(preserved);
      bucket.sort((a, b) => a.x - b.x);
    }
    result.push(...bucket);
  }
  result.push(points[points.length - 1]);
  return result;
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

function formatDeltaPct(oos: number | null | undefined, val: number | null | undefined): string {
  if (oos == null || val == null || !Number.isFinite(oos) || !Number.isFinite(val)) return '—';
  return formatSignedPct(oos - val);
}

function formatDeltaNum(oos: number | null | undefined, val: number | null | undefined): string {
  if (oos == null || val == null || !Number.isFinite(oos) || !Number.isFinite(val)) return '—';
  const diff = oos - val;
  return `${diff > 0 ? '+' : ''}${diff.toFixed(2)}`;
}

function HoldoutStitchedChart({
  upstream,
  holdout,
  valSegmentName,
  market,
}: {
  upstream: BacktestCompareItem;
  holdout: BacktestRunDetail;
  valSegmentName: string;
  market?: MarketDomain;
}) {
  const [mode, setMode] = useState<ChartMode>('stitched');
  const [showBench, setShowBench] = useState(true);
  const [hoverIdx, setHoverIdx] = useState<number>();

  const computed = useMemo(() => {
    const valPts = upstream.equity_curve.map(equityPoint).filter((p) => p.date && p.nav > 0);
    const oosPts = holdout.equity_curve.map(equityPoint).filter((p) => p.date && p.nav > 0);
    if (!oosPts.length) return null;

    const valBase = Number(upstream.summary.initial_cash) > 0
      ? Number(upstream.summary.initial_cash)
      : (valPts[0]?.nav ?? 1);
    const oosBase = Number(holdout.summary.initial_cash) > 0
      ? Number(holdout.summary.initial_cash)
      : oosPts[0].nav;

    const useStitch = mode === 'stitched' && valPts.length > 0;
    const dates: string[] = [];
    const navs: number[] = [];
    const benches: (number | null)[] = [];

    if (useStitch) {
      for (const p of valPts) {
        dates.push(p.date);
        navs.push(p.nav / valBase);
        benches.push(p.benchmark > 0 ? p.benchmark : null);
      }
      const valEndNav = navs[navs.length - 1];
      const lastBench = [...benches].reverse().find((b) => b != null) ?? null;
      for (const p of oosPts) {
        dates.push(p.date);
        navs.push(valEndNav * (p.nav / oosBase));
        benches.push(lastBench != null && p.benchmark > 0 ? lastBench * p.benchmark : null);
      }
    } else {
      for (const p of oosPts) {
        dates.push(p.date);
        navs.push(p.nav / oosBase);
        benches.push(p.benchmark > 0 ? p.benchmark : null);
      }
    }

    const splitIdx = useStitch ? valPts.length : undefined;
    let peak = 0;
    let minNav = Infinity;
    let maxNav = -Infinity;
    let maxDepth = 0;
    const dd: number[] = [];

    for (let i = 0; i < navs.length; i++) {
      const v = navs[i];
      peak = Math.max(peak, v);
      minNav = Math.min(minNav, v);
      maxNav = Math.max(maxNav, v);
      const b = benches[i];
      if (showBench && b != null) {
        minNav = Math.min(minNav, b);
        maxNav = Math.max(maxNav, b);
      }
      const d = peak > 0 ? v / peak - 1 : 0;
      maxDepth = Math.min(maxDepth, d);
      dd.push(d);
    }

    if (minNav === maxNav) {
      minNav -= 0.01;
      maxNav += 0.01;
    }

    const xOf = (i: number) => 60 + (i / Math.max(1, dates.length - 1)) * 724;
    const yNav = (v: number) => 16 + (172 * (maxNav - v)) / (maxNav - minNav);
    const yDd = (d: number) => 218 + (68 * d) / (maxDepth || -1);

    const toPath = (pts: Point[], yFn: (v: number) => number) =>
      'M' + pts.map((p) => `${xOf(p.x).toFixed(2)},${yFn(p.y).toFixed(2)}`).join(' L');

    const valNavPts = useStitch
      ? samplePoints(navs.slice(0, splitIdx! + 1).map((y, x) => ({ x, y })), splitIdx)
      : [];
    const oosStart = useStitch ? splitIdx! : 0;
    const oosNavPts = samplePoints(
      navs.slice(oosStart).map((y, idx) => ({ x: oosStart + idx, y })),
      splitIdx,
    );
    const benchPts = showBench
      ? samplePoints(
          benches.flatMap((y, x) => (y != null ? [{ x, y }] : [])),
          splitIdx,
        )
      : [];
    const ddPts = samplePoints(dd.map((y, x) => ({ x, y })), splitIdx);

    return {
      dates,
      navs,
      benches,
      dd,
      splitIdx,
      minNav,
      maxNav,
      maxDepth,
      xOf,
      valPath: valNavPts.length ? toPath(valNavPts, yNav) : undefined,
      oosPath: toPath(oosNavPts, yNav),
      benchPath: benchPts.length ? toPath(benchPts, yNav) : undefined,
      ddPath: toPath(ddPts, yDd),
      ddArea: `${toPath(ddPts, yDd)} L${xOf(ddPts[ddPts.length - 1].x).toFixed(2)},218 L${xOf(ddPts[0].x).toFixed(2)},218Z`,
    };
  }, [upstream, holdout, mode, showBench]);

  if (!computed) return <Empty>暂无净值数据</Empty>;
  const at = Math.min(hoverIdx ?? computed.dates.length - 1, computed.dates.length - 1);
  const oosLineColor = market === 'crypto' ? 'var(--green)' : 'var(--red)';
  const ddColor = market === 'crypto' ? 'var(--red)' : 'var(--green)';
  const splitX = computed.splitIdx !== undefined ? computed.xOf(computed.splitIdx) : undefined;

  return (
    <div className="surface factor-card view">
      <div className="toolbar">
        <div className="filter-list">
          <button
            type="button"
            className={`filter ${mode === 'stitched' ? 'selected' : ''}`}
            aria-pressed={mode === 'stitched'}
            onClick={() => setMode('stitched')}
          >
            验证段 → 样本外连续拼接
          </button>
          <button
            type="button"
            className={`filter ${mode === 'oos' ? 'selected' : ''}`}
            aria-pressed={mode === 'oos'}
            onClick={() => setMode('oos')}
          >
            仅样本外独立净值 (1.0 起)
          </button>
        </div>
        <label className="check-label">
          <input type="checkbox" checked={showBench} onChange={() => setShowBench(!showBench)} />
          基准净值
        </label>
      </div>

      <div className="toolbar-actions mono">
        <span>{computed.dates[at]}</span>
        <span style={{ color: oosLineColor }}>策略 {computed.navs[at].toFixed(4)}</span>
        {showBench && computed.benches[at] != null && (
          <span className="muted">基准 {computed.benches[at]!.toFixed(4)}</span>
        )}
        <span style={{ color: ddColor }}>回撤 {(computed.dd[at] * 100).toFixed(2)}%</span>
      </div>

      <svg
        viewBox="0 0 800 316"
        className="work-chart mono"
        onPointerLeave={() => setHoverIdx(undefined)}
        onPointerMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const fraction = (((e.clientX - rect.left) * 800) / rect.width - 60) / 724;
          setHoverIdx(Math.round(Math.min(1, Math.max(0, fraction)) * (computed.dates.length - 1)));
        }}
      >
        {splitX !== undefined && (
          <rect x={splitX} y="14" width={Math.max(0, 784 - splitX)} height="272" fill="var(--blue)" opacity="0.06" />
        )}
        {[0, 1, 2, 3, 4].map((i) => (
          <g key={i} transform={`translate(0 ${16 + (172 * i) / 4})`}>
            <text y="4">{(computed.maxNav - ((computed.maxNav - computed.minNav) * i) / 4).toFixed(4)}</text>
            <path d="M60 0H784" stroke="var(--border)" />
          </g>
        ))}
        <path d="M60 218H784 M60 286H784" stroke="var(--border)" />
        <text y="222">0%</text>
        <text y="290">{(computed.maxDepth * 100).toFixed(1)}%</text>
        <text x="60" y="310">{computed.dates[0]}</text>
        <text x="784" textAnchor="end" y="310">{computed.dates[computed.dates.length - 1]}</text>

        {computed.benchPath && (
          <path d={computed.benchPath} fill="none" stroke="var(--muted)" strokeWidth="1.5" strokeDasharray="5 4" />
        )}
        {computed.valPath && (
          <path d={computed.valPath} fill="none" stroke="var(--blue)" strokeWidth="1.8" strokeLinejoin="round" />
        )}
        <path d={computed.oosPath} fill="none" stroke={oosLineColor} strokeWidth="2.2" strokeLinejoin="round" />

        <path d={computed.ddArea} fill={ddColor} opacity="0.14" />
        <path d={computed.ddPath} fill="none" stroke={ddColor} strokeWidth="1.4" strokeLinejoin="round" />

        {splitX !== undefined && computed.splitIdx !== undefined && (
          <g>
            <line x1={splitX} x2={splitX} y1="14" y2="286" stroke="var(--blue)" strokeWidth="1.5" strokeDasharray="4 3" />
            <text x={Math.min(splitX + 6, 610)} y="28" fill="var(--blue)">
              样本外起点 {computed.dates[computed.splitIdx]}
            </text>
            {splitX > 150 && (
              <text x="66" y="28" fill="var(--muted)">{valSegmentName}</text>
            )}
          </g>
        )}

        {hoverIdx !== undefined && (
          <line x1={computed.xOf(at)} x2={computed.xOf(at)} y1="14" y2="286" stroke="var(--text)" opacity="0.55" />
        )}
      </svg>
    </div>
  );
}

function HoldoutPerformance({
  pair,
  valSegmentName,
}: {
  pair: HoldoutBacktestPairDetail;
  valSegmentName: string;
}) {
  const h = pair.holdout.summary;
  const u = pair.upstream.summary;
  const hm = h.metrics;
  const um = u.metrics;
  const isCrypto = h.market === 'crypto';

  const cards = isCrypto ? [
    {
      label: '样本外年化收益',
      value: formatSignedPct(hm.cagr),
      sub: `较${valSegmentName} ${formatDeltaPct(hm.cagr, um.cagr)} (${valSegmentName} ${formatSignedPct(um.cagr)})`,
      tone: retTone('crypto', hm.cagr),
    },
    {
      label: '样本外夏普比率',
      value: formatNum(hm.sharpe),
      sub: `较${valSegmentName} ${formatDeltaNum(hm.sharpe, um.sharpe)} (${valSegmentName} ${formatNum(um.sharpe)})`,
      tone: sharpeTone(hm.sharpe),
    },
    {
      label: '样本外最大回撤',
      value: formatPct(hm.max_drawdown),
      sub: `${valSegmentName} ${formatPct(um.max_drawdown)} · 卡玛 ${formatNum(hm.calmar)}`,
      tone: 'red',
    },
    {
      label: '胜率 / 盈亏比',
      value: `${formatPct(hm.trade_win_rate)} / ${formatNum(hm.profit_loss_ratio)}`,
      sub: `${h.quote_currency ?? 'USDT'} · ${barIntervalLabel(h.bar_interval)}`,
      tone: '',
    },
    {
      label: '累计资金费 / 强平',
      value: h.total_funding_pnl ?? '0',
      sub: `杠杆 ${h.max_leverage ?? '1'}x · 强平 ${h.liquidation_count ?? 0} 次`,
      tone: '',
    },
    {
      label: '定版配置溯源',
      value: `源自 #${u.id}`,
      sub: `${strategyLabel(h, pair.holdout.build_seq)} · 零参数改动`,
      tone: 'blue',
    },
  ] : [
    {
      label: '样本外年化超额',
      value: formatSignedPct(hm.annualized_excess_return),
      sub: `较${valSegmentName} ${formatDeltaPct(hm.annualized_excess_return, um.annualized_excess_return)} (${valSegmentName} ${formatSignedPct(um.annualized_excess_return)})`,
      tone: retTone('cn_a', hm.annualized_excess_return),
    },
    {
      label: '样本外夏普比率',
      value: formatNum(hm.sharpe),
      sub: `较${valSegmentName} ${formatDeltaNum(hm.sharpe, um.sharpe)} (${valSegmentName} ${formatNum(um.sharpe)})`,
      tone: sharpeTone(hm.sharpe),
    },
    {
      label: '样本外最大回撤',
      value: formatPct(hm.max_drawdown),
      sub: `${valSegmentName} ${formatPct(um.max_drawdown)} · 卡玛 ${formatNum(hm.calmar)}`,
      tone: 'green',
    },
    {
      label: '样本外年化收益',
      value: formatSignedPct(hm.cagr),
      sub: `${valSegmentName} ${formatSignedPct(um.cagr)} · 累计 ${formatSignedPct(hm.total_return)}`,
      tone: retTone('cn_a', hm.cagr),
    },
    {
      label: '年化双边换手',
      value: formatPct(hm.turnover),
      sub: `${valSegmentName} ${formatPct(um.turnover)} · 成交 ${hm.total_fills} 笔`,
      tone: '',
    },
    {
      label: '定版配置溯源',
      value: `源自 #${u.id}`,
      sub: `${strategyLabel(h, pair.holdout.build_seq)} · 税费 ${totalFeesValue(hm).toFixed(2)}`,
      tone: 'blue',
    },
  ];

  return (
    <>
      <div className="holdout-kpi-grid">
        {cards.map((c) => (
          <dl key={c.label} className="surface factor-card">
            <dt className="muted">{c.label}</dt>
            <dd className={`mono holdout-kpi-value ${c.tone}`}>{c.value}</dd>
            <div className="muted holdout-cell-sub truncate" title={c.sub}>{c.sub}</div>
          </dl>
        ))}
      </div>
      <HoldoutStitchedChart
        upstream={pair.upstream}
        holdout={pair.holdout}
        valSegmentName={valSegmentName}
        market={h.market}
      />
    </>
  );
}

function Years({ yearly, market }: Pick<BacktestMetrics, 'yearly'> & { market?: MarketDomain }) {
  return (
    <div className="surface table-scroll">
      <table className="data-table compact">
        <thead>
          <tr>
            {['年份', '交易日', '策略收益', '基准收益', '超额收益', '最大回撤', '夏普', '成交笔数'].map((label) => (
              <th key={label} className="numeric">{label}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {yearly.map((y) => (
            <tr key={y.year} className="mono">
              <td className="numeric">{y.year}</td>
              <td className="numeric muted">{y.trading_days}</td>
              <td className={`numeric ${retTone(market, y.total_return)}`}>{formatSignedPct(y.total_return)}</td>
              <td className="numeric muted">{formatSignedPct(y.benchmark_total_return)}</td>
              <td className={`numeric ${retTone(market, y.excess_return)}`}>{formatSignedPct(y.excess_return)}</td>
              <td className={`numeric ${market === 'crypto' ? 'red' : 'green'}`}>{formatPct(y.max_drawdown)}</td>
              <td className={`numeric ${sharpeTone(y.sharpe)}`}>{formatNum(y.sharpe)}</td>
              <td className="numeric muted">{y.total_fills}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {!yearly.length && <Empty>暂无年度数据</Empty>}
    </div>
  );
}

function Trades({ studyId, run, isCrypto }: { studyId: number; run: number; isCrypto: boolean }) {
  const [side, setSide] = useState('');
  const { search, setSearch, q, offset, page, setPage } = usePageSearch();
  const { data, error, retry } = useQuery(
    useCallback(
      (signal: AbortSignal) => api.studyBacktestTrades(studyId, run, { q, side: side || undefined, limit: 50, offset }, signal),
      [studyId, run, side, q, offset],
    ),
  );
  return (
    <>
      <div className="toolbar">
        <input
          className="work-select"
          placeholder={isCrypto ? '标的，如 BTCUSDT-PERP.BINANCE' : '证券代码，如 600000.SH'}
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
        <div className="filter-list">
          {['', 'buy', 'sell'].map((s, i) => (
            <button
              type="button"
              className={side === s ? 'filter selected' : 'filter'}
              key={s}
              onClick={() => { setSide(s); setPage(0); }}
            >
              {['全部', '买入', '卖出'][i]}
            </button>
          ))}
        </div>
      </div>
      <ErrorText message={error} retry={retry} />
      <div className="surface table-scroll">
        <table className="data-table compact">
          {isCrypto ? (
            <>
              <thead>
                <tr>
                  {['成交日期', '交易标的', '方向', '成交数量', '成交均价', '成交金额', '手续费', '滑点成本', '流动性角色', '已实现盈亏'].map((h, i) => (
                    <th key={h} className={(i > 2 && i < 8) || i === 9 ? 'numeric' : ''}>{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {data?.items.map((t, i) => (
                  <tr key={`${t.order_id}-${i}`} className="mono">
                    <td>{t.trade_date}</td>
                    <td>{t.security_id}</td>
                    <td>{t.side.toLowerCase() === 'buy' ? '买入' : '卖出'}</td>
                    <td className="numeric">{t.qty}</td>
                    <td className="numeric">{t.price}</td>
                    <td className="numeric">{t.amount}</td>
                    <td className="numeric">{t.commission}</td>
                    <td className="numeric">{t.slippage_cost}</td>
                    <td>{liquidityRoleLabel(t.liquidity_role)}</td>
                    <td className={`numeric ${retTone('crypto', t.realized_pnl == null ? null : Number(t.realized_pnl))}`}>
                      {t.realized_pnl ?? '—'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </>
          ) : (
            <>
              <thead>
                <tr>
                  {['成交日期', '证券代码', '方向', '成交数量', '成交均价', '成交金额', '佣金', '印花税', '过户费', '滑点成本', '已实现盈亏'].map((h, i) => (
                    <th key={h} className={i > 2 ? 'numeric' : ''}>{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {data?.items.map((t, i) => (
                  <tr key={`${t.order_id}-${i}`} className="mono">
                    <td>{t.trade_date}</td>
                    <td>{t.security_id}</td>
                    <td className={t.side.toLowerCase() === 'buy' ? 'red' : 'green'}>
                      {t.side.toLowerCase() === 'buy' ? '买入' : '卖出'}
                    </td>
                    <td className="numeric">{t.qty}</td>
                    <td className="numeric">{t.price}</td>
                    <td className="numeric">{t.amount}</td>
                    <td className="numeric">{t.commission}</td>
                    <td className="numeric">{t.stamp_duty}</td>
                    <td className="numeric">{t.transfer_fee}</td>
                    <td className="numeric">{t.slippage_cost}</td>
                    <td className={`numeric ${retTone('cn_a', t.realized_pnl == null ? null : Number(t.realized_pnl))}`}>
                      {t.realized_pnl ?? '—'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </>
          )}
        </table>
        {data && !data.total && <Empty>暂无成交</Empty>}
      </div>
      {data && <Pagination page={page} onChange={setPage} hasNext={offset + 50 < data.total} />}
    </>
  );
}

export default function HoldoutBacktestDrawer({
  study,
  valSegmentName,
  holdoutSegmentName,
  holdoutRunId,
  onClose,
}: {
  study: StudyRecord;
  valSegmentName: string;
  holdoutSegmentName: string;
  holdoutRunId: number;
  onClose: () => void;
}) {
  const [tab, setTab] = useState(0);
  const { data: pair, error, retry } = useQuery(
    useCallback(
      (signal: AbortSignal) => api.studyHoldoutBacktestDetail(study.id, holdoutRunId, signal),
      [study.id, holdoutRunId],
    ),
  );
  const h = pair?.holdout.summary;
  const u = pair?.upstream.summary;
  const displayTitle = u?.name || h?.name || (h ? strategyLabel(h, pair?.holdout.build_seq) : '');

  return (
    <Dialog drawer wide title={`样本外验收 #${holdoutRunId}　${displayTitle}`} onClose={onClose}>
      <ErrorText message={error} retry={retry} />
      {pair && h && u && (
        <>
          <div className="drawer-toolbar">
            <div className="drawer-tabs work-tabs">
              {[
                '绩效与跨段净值',
                '留出段年度表现',
                `留出段成交明细 (${pair.holdout.trade_count})`,
                '锁定配置契约',
              ].map((label, i) => (
                <button type="button" key={label} aria-pressed={tab === i} onClick={() => setTab(i)}>
                  {label}
                </button>
              ))}
            </div>
          </div>

          <div className="drawer-body factor-drawer">
            {tab === 0 && <HoldoutPerformance pair={pair} valSegmentName={valSegmentName} />}
            {tab === 1 && <Years yearly={h.metrics.yearly} market={h.market} />}
            {tab === 2 && <Trades studyId={study.id} run={holdoutRunId} isCrypto={h.market === 'crypto'} />}
            {tab === 3 && (
              <>
                <div className="holdout-contract">
                  <div className="holdout-contract-grid">
                    <div>
                      <span className="muted">上游来源回测：</span>
                      <span className="mono">#{u.id}（{valSegmentName}：{u.start_date} ~ {u.end_date}）</span>
                    </div>
                    <div>
                      <span className="muted">样本外执行区间：</span>
                      <span className="mono">{holdoutSegmentName}（{h.start_date} ~ {h.end_date}）</span>
                    </div>
                    <div>
                      <span className="muted">策略与构建指纹：</span>
                      <span className="mono">{strategyLabel(h, pair.holdout.build_seq)} · {h.plugin_sha256.slice(0, 16)}…</span>
                    </div>
                    <div>
                      <span className="muted">挂载因子槽位：</span>
                      <span className="mono">
                        {h.factor_bindings.map((b) => `${b.slot} → #${b.factor_id}${b.factor_name ? ' ' + b.factor_name : ''}`).join('、') || '无'}
                      </span>
                    </div>
                  </div>
                </div>
                <strong>锁定策略参数</strong>
                <div className="surface log-panel"><pre className="mono">{JSON.stringify(h.params, null, 2)}</pre></div>
                <strong>锁定交易成本配置</strong>
                <div className="surface log-panel"><pre className="mono">{JSON.stringify(h.config, null, 2)}</pre></div>
                <strong>定版策略源码{pair.holdout.build_seq ? ` · 构建 v${pair.holdout.build_seq}` : ''}</strong>
                <div className="surface log-panel"><pre className="mono">{pair.holdout.frozen_source_code ?? '暂无源码'}</pre></div>
              </>
            )}
          </div>
        </>
      )}
    </Dialog>
  );
}
