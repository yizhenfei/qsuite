import { useCallback, useState } from 'react';
import { api } from '../api/client';
import type { BacktestRunSummary, Cne5Period, Cne5Report } from '../api/types';
import { formatPct } from './backtest';
import { Empty, ErrorText, useQuery } from './ui';

const styles: Record<string, string> = {
  size: '市值', beta: '贝塔', momentum: '动量', resvol: '残差波动', nlsize: '非线性市值',
  bp: '账面市值比', liquidity: '流动性', ey: '盈利收益率', growth: '成长', leverage: '杠杆',
};

// 申万一级行业，与 qsuite-core 的 sw_l1_sector_code 对应。
const industries: Record<string, string> = {
  801010: '农林牧渔', 801030: '基础化工', 801040: '钢铁', 801050: '有色金属', 801080: '电子',
  801110: '家用电器', 801120: '食品饮料', 801130: '纺织服饰', 801140: '轻工制造', 801150: '医药生物',
  801160: '公用事业', 801170: '交通运输', 801180: '房地产', 801200: '商贸零售', 801210: '社会服务',
  801230: '综合', 801710: '建筑材料', 801720: '建筑装饰', 801730: '电力设备', 801740: '国防军工',
  801750: '计算机', 801760: '传媒', 801770: '通信', 801780: '银行', 801790: '非银金融',
  801880: '汽车', 801890: '机械设备', 801950: '煤炭', 801960: '石油石化', 801970: '环保', 801980: '美容护理',
};

const components = [
  ['country', '市场净敞口'], ['style', '风格'], ['industry', '行业'], ['specific', '特质纯 Alpha'],
  ['basis', '股指期货基差'], ['non_equity_and_cash', '非股票与现金'], ['execution', '执行差'],
] as const;

function signed(value: number) {
  return (value > 0 ? '+' : '') + value.toFixed(2);
}

function tone(value: number) {
  return value < 0 ? 'amber' : value > 0 ? 'green' : 'muted';
}

function Contributions({ period, relative }: { period: Cne5Period; relative: boolean }) {
  const label = relative ? '超额收益' : '绝对收益';
  const cards = [
    ['策略收益', period.portfolio_return], ['基准收益', period.benchmark_return],
    [label, relative ? period.excess_return : period.portfolio_return], ['特质纯 Alpha', period.specific],
  ] as const;
  const max = Math.max(...components.map(([key]) => Math.abs(period[key])));
  const sum = components.reduce((total, [key]) => total + period[key], 0);
  return <>
    <div className="factor-grid">{cards.map(([title, value], i) =>
      <dl key={title} className="surface factor-card"><dt className="muted">{title}</dt>
        <dd className={'mono ' + (i >= 2 ? tone(value) : '')}>{signed(value * 100)}%</dd>
      </dl>)}</div>
    <section className="surface factor-card">
      <div className="toolbar"><strong>{label}贡献</strong>
        <span className="muted">{period.trading_days} 个交易日 · Carino 多期链接 · 百分点</span></div>
      {components.map(([key, title]) => {
        const value = period[key];
        const width = max ? Math.abs(value) / max * 50 : 0;
        return <div className="grid grid-cols-[8em_1fr_6em] items-center gap-2 py-1" key={key}>
          <span>{title}</span>
          <span aria-hidden className="relative h-5">
            <span className="absolute left-1/2 h-full w-px bg-[var(--muted)]" />
            <span className={'absolute top-1 h-3 rounded-sm bg-current ' + tone(value)}
              style={{ left: (value < 0 ? 50 - width : 50) + '%', width: width + '%' }} />
          </span>
          <span className={'mono text-right ' + tone(value)}>{signed(value * 100)}</span>
        </div>;
      })}
      <div className="toolbar border-t border-[var(--border)] pt-2"><span>七项贡献合计</span>
        <output className={'mono ' + tone(sum)}>{signed(sum * 100)} 个百分点</output></div>
      <div className="muted mt-2">
        {relative && <>指数成分模拟与基准实绩差额 {signed(period.benchmark_gap * 100)} 个百分点　</>}
        非股票与现金含未覆盖贡献 {signed(period.uncovered * 100)} 个百分点，未覆盖权重 {formatPct(period.uncovered_weight)}
      </div>
    </section>
  </>;
}

function Details({ period, industry, onChange }: {
  period: Cne5Period; industry: boolean; onChange: (industry: boolean) => void;
}) {
  const rows = industry ? period.industries : period.styles;
  const names = industry ? industries : styles;
  return <section className="surface factor-card">
    <div className="toolbar"><strong>贡献明细</strong>
      <div className="filter-list">{['风格', '行业'].map((label, i) =>
        <button type="button" key={label} aria-pressed={industry === (i === 1)}
          className={industry === (i === 1) ? 'filter selected' : 'filter'}
          onClick={() => onChange(i === 1)}>{label}</button>)}</div>
    </div>
    <div className="table-scroll"><table className="data-table compact">
      <thead><tr><th>{industry ? '行业' : '风格'}</th><th className="numeric">{industry ? '平均主动权重' : '平均主动暴露'}</th>
        <th className="numeric">贡献（百分点）</th></tr></thead>
      <tbody>{rows.map(({ name, exposure, contribution }) => <tr key={name}>
        <td>{names[name] && <>{names[name]}　</>}<span className="mono muted">{name}</span></td>
        <td className="mono numeric">{industry ? signed(exposure * 100) + '%' : signed(exposure)}</td>
        <td className={'mono numeric ' + tone(contribution)}>{signed(contribution * 100)}</td>
      </tr>)}</tbody>
    </table></div>
    {!rows.length && <Empty>暂无{industry ? '行业' : '风格'}明细</Empty>}
    <p className="muted mt-2">股指期货按有符号名义权重穿透。ETF、国债期货与未覆盖股票计入非股票与现金。</p>
  </section>;
}

function periodGroups(report: Cne5Report) {
  return [
    { label: '分年', rows: report.yearly },
    { label: '分月', rows: report.monthly ?? [] },
  ].map(({ label, rows }) => ({ label, rows: [...rows].sort((a, b) => b.period.localeCompare(a.period)) }));
}

export default function BacktestCne5({ studyId, run, summary }: {
  studyId: number; run: number; summary: BacktestRunSummary;
}) {
  const [benchmark, setBenchmark] = useState('');
  const [selected, setSelected] = useState('');
  const [industry, setIndustry] = useState(false);
  const indices = useQuery(api.miningBenchmarks);
  const { data, loading, error, retry } = useQuery(useCallback((signal: AbortSignal) =>
    api.studyBacktestCne5(studyId, run, benchmark || undefined, signal), [studyId, run, benchmark]));
  const report = data?.cne5;
  const groups = report ? periodGroups(report) : [];
  const period = groups.flatMap(group => group.rows).find(p => p.period === selected) ?? report?.full;
  return <>
    <div className="toolbar">
      <label>基准　<select className="work-select" value={benchmark} onChange={e => setBenchmark(e.target.value)}>
        <option value="">策略基准（{summary.benchmark ?? '无'}）</option>
        <option value="none">无基准 · 绝对收益</option>
        {indices.data?.map(index => <option key={index.id} value={index.id}>{index.name}（{index.id}）</option>)}
      </select></label>
      {report && <label>期间　<select className="work-select" value={period === report.full ? '' : selected}
        onChange={e => setSelected(e.target.value)}>
        <option value="">全期 · {summary.start_date} 至 {summary.end_date}</option>
        {groups.map(({ label, rows }) => rows.length > 0 && <optgroup label={label} key={label}>
          {rows.map(p => <option key={p.period} value={p.period}>{p.period}</option>)}
        </optgroup>)}
      </select></label>}
    </div>
    <ErrorText message={indices.error && '指数列表加载失败，' + indices.error} retry={indices.retry} />
    <ErrorText message={error} retry={retry} />
    {loading && <Empty>正在加载 CNE5 归因…</Empty>}
    {data && !report && <Empty>报告未返回 CNE5 归因</Empty>}
    {report && period && <>
      <Contributions period={period} relative={report.benchmark !== null} />
      <Details period={period} industry={industry} onChange={setIndustry} />
      {report.uncovered_days.length > 0 && <details className="surface factor-card">
        <summary>全期未覆盖日期与权重（{report.uncovered_days.length} 天）</summary>
        <div className="table-scroll max-h-64"><table className="data-table compact">
          <thead><tr><th>交易日</th><th className="numeric">未覆盖权重</th></tr></thead>
          <tbody>{report.uncovered_days.map(day => <tr className="mono" key={day.trade_date}>
            <td>{day.trade_date}</td><td className="numeric">{formatPct(day.weight)}</td>
          </tr>)}</tbody>
        </table></div>
      </details>}
      <div className="mono muted break-all">基准 {report.benchmark ?? '无'} · 行情清单 {report.manifest_id}</div>
    </>}
  </>;
}
