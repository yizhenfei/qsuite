import type { ReactNode } from 'react';
import type { Cne5Progress } from '../api/cne5Screening';
import type { Cne5Coverage, Cne5Metrics, Cne5Summary } from '../api/types';
import { metric, percent } from './FactorDrawer';
import { cne5Columns, thresholds, type Cne5Values } from './cne5Filters';
import './Cne5Screening.css';

export function Cne5Fields({ value, onChange, sort, onReset, action, error }: {
  value: Cne5Values;
  onChange: (patch: Cne5Values) => void;
  sort: ReactNode;
  onReset: () => void;
  action?: ReactNode;
  error?: string;
}) {
  return <section className="surface cne5-screen" aria-label="风格与纯 Alpha">
    <div className="cne5-screen-row">
      <h3>风格与纯 Alpha</h3>
      <label>收益口径
        <select value={value.cne5_ret_kind ?? 'o2o'}
          onChange={e => onChange({ cne5_ret_kind: e.target.value === 'c2c' ? 'c2c' : 'o2o' })}>
          <option value="o2o">开盘至开盘</option>
          <option value="c2c">收盘至收盘</option>
        </select>
      </label>
    </div>
    <div className="cne5-fields">
      {thresholds.map(({ key, label, min, max }) => <label key={key}>{label}
        <input type="number" step="any" min={min} max={max} placeholder={max === 1 ? '0 ~ 1' : '不限'}
          value={Number.isFinite(value[key]) ? value[key] : ''}
          onChange={e => {
            const { valueAsNumber, value, validity } = e.currentTarget;
            onChange({ [key]: value === '' && !validity.badInput ? undefined : valueAsNumber });
          }} />
      </label>)}
    </div>
    <div className="cne5-screen-row">
      {sort}
      <div className="toolbar-actions">
        <button type="button" className="button" onClick={onReset}>重置</button>
        {action}
      </div>
    </div>
    {error && <div role="alert" className="red">{error}</div>}
  </section>;
}

export function Cne5Status({ progress, coverage, summary, selected }: {
  progress?: Cne5Progress;
  coverage?: Cne5Coverage;
  summary?: Cne5Summary;
  selected?: number;
}) {
  if (progress) return <p className="cne5-status" role="status">
    正在自动补算缺失诊断　{progress.completed} / {progress.total}
  </p>;
  if (!coverage) return null;
  const { evaluated_count, candidate_count, invalid_count, ret_kind } = coverage;
  return <p className="cne5-status" role="status">
    <span>{ret_kind === 'c2c' ? '收盘至收盘' : '开盘至开盘'}</span>
    <span>已诊断 {evaluated_count} / {candidate_count}</span>
    {invalid_count > 0 && <span>所需指标无有效值 {invalid_count} 项</span>}
    {selected != null && <span>{summary ? '入选' : '符合条件'} {selected} 项</span>}
    {summary && <>
      <span>总解释度均值 {percent(summary.r2_total_mean?.mean)}</span>
      <span>5 日纯 ICIR 中位数 {metric(summary.pure_rank_ic_ann_ir_5d?.p50)}</span>
    </>}
  </p>;
}

export function Cne5Headers() {
  return cne5Columns.map(c => <th scope="col" className="numeric" key={c.sort}>{c.label}</th>);
}

export function Cne5Cells({ values }: { values?: Cne5Metrics }) {
  const pure = values?.pure_rank_ic_ann_ir_5d;
  const tone = pure == null || pure === 0 ? '' : pure > 0 ? 'green' : 'red';
  return <>
    <td className="numeric mono">{percent(values?.r2_total_mean)}</td>
    <td className="numeric mono">{percent(values?.r2_style_mean)}</td>
    <td className={`numeric mono ${tone}`}>{metric(pure)}</td>
    <td className="numeric mono">{percent(values?.ic_retention_5d)}</td>
  </>;
}
