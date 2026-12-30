import { useMemo, useState } from 'react';
import type { FactorCne5Day, FactorCne5Report } from '../api/factorCne5';
import { universeLabel } from './studyLabels';

const styles = ['市值', '贝塔', '动量', '残差波动', '非线性市值', '账面市值比', '流动性', '盈利收益率', '成长', '杠杆'];
const sectors: Record<number, string> = {
  0: '未知行业',
  801010: '农林牧渔',
  801030: '基础化工',
  801040: '钢铁',
  801050: '有色金属',
  801080: '电子',
  801110: '家用电器',
  801120: '食品饮料',
  801130: '纺织服饰',
  801140: '轻工制造',
  801150: '医药生物',
  801160: '公用事业',
  801170: '交通运输',
  801180: '房地产',
  801200: '商贸零售',
  801210: '社会服务',
  801230: '综合',
  801710: '建筑材料',
  801720: '建筑装饰',
  801730: '电力设备',
  801740: '国防军工',
  801750: '计算机',
  801760: '传媒',
  801770: '通信',
  801780: '银行',
  801790: '非银金融',
  801880: '汽车',
  801890: '机械设备',
  801950: '煤炭',
  801960: '石油石化',
  801970: '环保',
  801980: '美容护理',
};
type Value = number | null;
const fmt = (x: Value, digits = 2) => x == null ? '—' : x.toFixed(digits);
const pct = (x: Value) => x == null ? '—' : fmt(x * 100) + '%';
const signed = (x: Value) => (x != null && x > 0 ? '+' : '') + fmt(x, 3);

export default function FactorCne5Results({ report }: { report: FactorCne5Report }) {
  const { summary: s, daily } = report;
  const max = Math.max(...s.exp_mean.map(v => Math.abs(v ?? 0))) || 1;
  return <>
    <dl className="factor-grid">
      {Object.entries({
        有效交易日: s.valid_days, 平均覆盖率: pct(s.avg_coverage), '总 R²': pct(s.r2_total_mean), '纯风格 R²': pct(s.r2_style_mean),
      }).map(([name, value]) => <div key={name} className="surface factor-card">
        <dt className="muted">{name}</dt><dd className="mono strong">{value}</dd>
      </div>)}
    </dl>
    <div className="cne-grid">
      <section className="surface factor-card">
        <div className="cne-row"><h3>平均风格载荷</h3><span className="muted">悬停或聚焦查看统计量</span></div>
        {styles.map((name, i) => {
          const v = s.exp_mean[i];
          const width = Math.abs(v ?? 0) / max * 49;
          const stats = `t 值 ${fmt(s.exp_tstat[i])}　标准差 ${fmt(s.extra.exp_std[i], 3)}　前 5% 暴露 ${signed(s.extra.head_exposures[i])}`;
          return <div className="cne-bar" key={name} tabIndex={0} aria-label={`${name} ${signed(v)} ${stats}`}>
            {name}<span className="cne-track"><i className={v != null && v < 0 ? 'amber' : 'blue'}
              style={{ width: width + '%', left: (v != null && v < 0 ? 50 - width : 50) + '%' }} /></span>
            <span className="mono">{signed(v)}</span><span className="cne-tip">{stats}</span>
          </div>;
        })}
        <div className="cne-row cne-sectors"><span className="muted">行业前三</span>
          {s.extra.top_industries.length ? s.extra.top_industries.slice(0, 3).map(([code, value]) =>
            <span key={code} title={String(code)}>{sectors[code] ?? code} <span className="mono">{signed(value)}</span></span>) : '—'}
        </div>
      </section>
      <div className="cne-stack">
        <section className="surface factor-card">
          <div className="cne-row"><h3>原始与纯 Alpha 对照</h3><span className="muted">年化 ICIR</span></div>
          <div className="table-scroll"><table className="data-table compact" aria-label="RankIC 与年化 ICIR">
            <thead><tr><th>周期</th><th>原始 IC</th><th>纯 IC</th><th>原始 IR</th><th>纯 IR</th></tr></thead>
            <tbody>{([1, 5, 10] as const).map((d, i) => <tr key={d}>
              <td>{d} 日</td><td>{fmt(s[`raw_rank_ic_${d}d`], 4)}</td><td className="green">{fmt(s[`pure_rank_ic_${d}d`], 4)}</td>
              <td>{fmt(s.extra.raw_rank_ic_ann_ir[i])}</td><td className="green">{fmt(s[`pure_rank_ic_ann_ir_${d}d`])}</td>
            </tr>)}</tbody>
          </table></div>
          <div className="cne-row">5 日 IC 保留率 <output>{pct(s.ic_retention_5d)}</output></div>
        </section>
        <section className="surface factor-card">
          <h3>纯 Alpha 收益</h3>
          <div className="cne-row">Fama–MacBeth 年化收益 <output>{pct(s.fm_ann_return)}</output></div>
          <div className="cne-row">IR / Newey–West t 值 <output>{fmt(s.fm_ir)} / {fmt(s.fm_nw_tstat)}</output></div>
          <div className="cne-row">前 5% 组合 · 5 日年化超额 / IR <output>{pct(s.pure_top5_ann_excess_5d)} / {fmt(s.pure_top5_ir_5d)}</output></div>
        </section>
      </div>
    </div>
    <section className="surface factor-card">
      {daily?.length ? <DailyChart daily={daily} /> : <p className="muted">暂无逐日数据</p>}
    </section>
    <p className="muted">样本段 {report.segment_seq} · {report.start_date} 至 {report.end_date} · {universeLabel(report.universe)}
     　· {report.cne5_spec_version} · 阻尼重试 {s.extra.ridge_days} 天</p>
  </>;
}

function axis(values: Value[]) {
  let lo = 0, hi = 0;
  for (const value of values) {
    if (value == null) continue;
    lo = Math.min(value, lo);
    hi = Math.max(value, hi);
  }
  if (hi === lo) { hi = 0.01; lo = -0.01; }
  const y = (value: number) => 12 + 156 * (hi - value) / (hi - lo);
  const tick = (i: number) => hi - (hi - lo) * i / 4;
  return { y, tick };
}

function DailyChart({ daily }: { daily: FactorCne5Day[] }) {
  const [style, setStyle] = useState(0);
  const last = daily.length - 1;
  const [index, setIndex] = useState(last);
  const { cumulative, left, right, exposurePath, returnPath, x } = useMemo(() => {
    let sum = 0;
    const cumulative = daily.map(d => d.fm_ret == null ? null : (sum += d.fm_ret));
    const loads = daily.map(d => d.styles[style]);
    const left = axis(loads), right = axis(cumulative);
    const x = (i: number) => last ? 68 + 648 * i / last : 392;
    function path(values: Value[], scale: ReturnType<typeof axis>) {
      return values.map((v, i) => v == null ? '' :
        `${values[i - 1] == null ? 'M' : 'L'}${x(i).toFixed(2)} ${scale.y(v).toFixed(2)}${values[i - 1] == null && values[i + 1] == null ? 'h0.1' : ''}`).join('');
    }
    return { cumulative, left, right, exposurePath: path(loads, left), returnPath: path(cumulative, right), x };
  }, [daily, last, style]);
  const day = daily[index];
  const total = cumulative[index];
  return <>
    <div className="cne-row"><h3>逐日走势</h3>
      <label>风格 <select value={style} onChange={e => setStyle(Number(e.target.value))}>
        {styles.map((name, i) => <option value={i} key={name}>{name}</option>)}
      </select></label>
    </div>
    <div className="cne-row">
      <span className="blue">{styles[style]}载荷（左） {signed(day.styles[style])}</span>
      <span className="green">纯 Alpha 累计收益（右，日收益加总） {pct(total)}</span>
    </div>
    <div className="table-scroll">
      <svg className="cne-chart" viewBox="0 0 800 196" role="img" aria-label="逐日风格载荷与纯 Alpha 累计收益曲线"
        onPointerMove={event => {
          const box = event.currentTarget.getBoundingClientRect();
          const ratio = ((event.clientX - box.left) * 800 / box.width - 68) / 648;
          setIndex(Math.round(Math.max(0, Math.min(1, ratio)) * last));
        }}>
        {[0, 1, 2, 3, 4].map(i => <g key={i} transform={`translate(0 ${12 + i * 39})`}>
          <path stroke="var(--border)" d="M68 0H716" />
          <text y="4">{fmt(left.tick(i), 3)}</text><text textAnchor="end" x="800" y="4">{pct(right.tick(i))}</text>
        </g>)}
        {[...new Set([0, 1, 2, 3, 4].map(i => Math.round(last * i / 4)))].map(i =>
          <text key={i} textAnchor="middle" x={x(i)} y="190">{daily[i].date}</text>)}
        <g fill="none" strokeWidth="1.6" strokeLinecap="round">
          <path stroke="var(--blue)" d={exposurePath} /><path stroke="var(--green)" d={returnPath} />
        </g>
        <path stroke="var(--muted)" strokeDasharray="3 4" d={`M${x(index)} 12v156`} />
        <circle fill="var(--blue)" cx={x(index)} cy={left.y(day.styles[style])} r="3" />
        {total != null && <circle fill="var(--green)" cx={x(index)} cy={right.y(total)} r="3" />}
      </svg>
    </div>
    <input type="range" aria-label="查看交易日" aria-valuetext={day.date} min={0} max={last}
      value={index} onChange={e => setIndex(Number(e.target.value))} />
    <div className="cne-row mono"><span>{day.date}</span><span>总 R² {pct(day.r2_total)}</span>
      <span>1 日原始 / 纯 IC {fmt(day.raw_ic_1d, 4)} / {fmt(day.pure_ic_1d, 4)}</span>
      <span>FM 日收益 {pct(day.fm_ret)}</span></div>
  </>;
}
