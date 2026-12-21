import { useMemo, useState } from 'react';
import type { BacktestCompareItem } from '../api/types';
import { Empty } from './ui';
import { equityPoint } from './backtest';

const palette = ['#4C94FF', '#00C278', '#F5A623', '#C084FC'];
type Point = { x: number; y: number };

function sample(points: Point[]) {
  if (points.length <= 600) return points;
  const result = [points[0]];
  const step = Math.ceil((points.length - 2) / 299);
  for (let i = 1; i < points.length - 1; i += step) {
    let low = points[i], high = points[i];
    for (let j = i + 1; j < Math.min(points.length - 1, i + step); j++) {
      if (points[j].y < low.y) low = points[j];
      if (points[j].y > high.y) high = points[j];
    }
    if (low === high) result.push(low);
    else result.push(...(low.x < high.x ? [low, high] : [high, low]));
  }
  result.push(points[points.length - 1]);
  return result;
}

function layout(items: BacktestCompareItem[], benchmark: boolean, excess: boolean) {
  const multi = items.length > 1;
  const curves = items.map(item => item.equity_curve.map(equityPoint).filter(p => p.date && p.nav > 0));
  const dates = Array.from(new Set(curves.flatMap(c => c.map(p => p.date)))).sort();
  const indices = new Map(dates.map((date, i) => [date, i]));
  const x = (i: number) => 60 + i / Math.max(1, dates.length - 1) * 724;
  let min = 1, max = 1, depth = 0;
  const series: { name: string; color: string; dashed: boolean; underwater: boolean; values: Map<number, number>; points: Point[] }[] = [];
  function add(name: string, color: string, points: Point[], underwater = false, dashed = false) {
    if (!points.length) return;
    for (const p of points) {
      if (underwater) depth = Math.min(depth, p.y);
      else { min = Math.min(min, p.y); max = Math.max(max, p.y); }
    }
    series.push({ name, color, underwater, dashed, values: new Map(points.map(p => [p.x, p.y])), points: sample(points) });
  }
  curves.forEach((curve, i) => {
    if (!curve.length) return;
    const name = multi ? '#' + items[i].summary.id : '策略';
    const color = multi ? palette[i] : 'var(--blue)';
    const initial = Number(items[i].summary.initial_cash);
    const baseNav = initial > 0 ? initial : curve[0].nav;
    let peak = 1;
    const nav = curve.map(p => ({ x: indices.get(p.date)!, y: p.nav / baseNav }));
    add(name, color, nav);
    add(multi ? name + ' 回撤' : '回撤', multi ? color : 'var(--green)', curve.map((p, j) => {
      peak = Math.max(peak, nav[j].y);
      const dd = Number.isFinite(p.drawdown) ? -Math.abs(p.drawdown) : nav[j].y / peak - 1;
      return { x: nav[j].x, y: dd };
    }), true);
    const base = curve.flatMap((p, j) => p.benchmark > 0 ? [{ x: nav[j].x, y: p.benchmark }] : []);
    if (!base.length) return;
    if (benchmark && !i) add('基准', 'var(--muted)', base, false, true);
    if (excess && !multi) add('超额', 'var(--red)', curve.flatMap((p, j) => p.benchmark > 0 ?
      [{ x: nav[j].x, y: nav[j].y / p.benchmark }] : []));
  });
  if (min === max) { min -= 0.01; max += 0.01; }
  const lines = series.map(s => {
    const coords = s.points.map(p => x(p.x).toFixed(2) + ',' +
      (s.underwater ? 218 + 68 * p.y / (depth || -1) : 14 + 175 * (max - p.y) / (max - min)).toFixed(2));
    return { ...s, path: 'M' + coords.join(' L') };
  });
  return { lines, dates, min, max, depth, x };
}

export default function BacktestChart({ items }: { items: BacktestCompareItem[] }) {
  const [index, setIndex] = useState<number>();
  const [benchmark, setBenchmark] = useState(true);
  const [excess, setExcess] = useState(false);
  const { lines, dates, min, max, depth, x } = useMemo(() => layout(items, benchmark, excess), [items, benchmark, excess]);
  if (!dates.length) return <Empty>暂无净值数据</Empty>;
  const at = Math.min(index ?? dates.length - 1, dates.length - 1);
  return <div className="surface factor-card view">
    <div className="toolbar">
      <strong>净值与回撤</strong>
      <div className="toolbar-actions">
        <label className="check-label"><input type="checkbox" checked={benchmark} onChange={() => setBenchmark(!benchmark)} />
          {items.length > 1 ? '#' + items[0].summary.id + ' 基准' : '基准净值'}</label>
        {items.length === 1 && <label className="check-label"><input type="checkbox" checked={excess} onChange={() => setExcess(!excess)} />超额净值</label>}
      </div>
    </div>
    <div className="toolbar-actions mono">{dates[at]}
      {lines.map(s => {
        const value = s.values.get(at);
        return <span key={s.name} style={{ color: s.color }}>{s.name} {value === undefined ? '—' :
          s.underwater ? (100 * value).toFixed(2) + '%' : value.toFixed(4)}</span>;
      })}
    </div>
    <svg viewBox="0 0 800 316" className="work-chart mono" onPointerLeave={() => setIndex(undefined)}
      onPointerMove={e => {
        const rect = e.currentTarget.getBoundingClientRect();
        const fraction = ((e.clientX - rect.left) * 800 / rect.width - 60) / 724;
        setIndex(Math.round(Math.min(1, Math.max(0, fraction)) * (dates.length - 1)));
      }}>
      {[0, 1, 2, 3, 4].map(i => <g key={i} transform={'translate(0 ' + (14 + 175 * i / 4) + ')'}>
        <text y="4">{(max - (max - min) * i / 4).toFixed(4)}</text>
        <path d="M60 0H784" stroke="var(--border)" />
      </g>)}
      <path d="M60 218H784 M60 286H784" stroke="var(--border)" />
      <text y="222">0%</text><text y="290">{(depth * 100).toFixed(1)}%</text>
      {(dates.length >= 4
        ? [0, Math.floor(dates.length / 3), Math.floor((dates.length * 2) / 3), dates.length - 1]
        : [0, dates.length - 1]
      ).map((i, idx, arr) => <text key={i} x={x(i)} y="310" textAnchor={idx === 0 ? 'start' : idx === arr.length - 1 ? 'end' : 'middle'}>{dates[i]}</text>)}
      {lines.map(s => <g key={s.name}>
        {s.underwater && items.length === 1 && <path fill={s.color} opacity=".16"
          d={s.path + ' L' + x(s.points.at(-1)!.x) + ',218 L' + x(s.points[0].x) + ',218Z'} />}
        <path d={s.path} fill="none" stroke={s.color} strokeWidth="1.7" strokeLinejoin="round" strokeDasharray={s.dashed ? '5 4' : undefined} />
      </g>)}
      {index !== undefined && <line x1={x(at)} x2={x(at)} y1="10" y2="286" stroke="var(--text)" opacity=".55" />}
    </svg>
  </div>;
}
