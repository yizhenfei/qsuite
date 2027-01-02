import type {
  Cne5Sort, Cne5Thresholds, FactorQuery, FactorSetFilterSpec, FactorSort, StudyRecord,
} from '../api/types.ts';

export type Cne5Values = Cne5Thresholds & Pick<FactorSetFilterSpec, 'cne5_ret_kind'>;

export const thresholds = [
  { key: 'max_r2_total', label: '总解释度上限', min: 0, max: 1 },
  { key: 'max_r2_style', label: '纯风格解释度上限', min: 0, max: 1 },
  { key: 'min_pure_rank_ic_ann_ir_5d', label: '5 日纯 ICIR 下限', min: undefined, max: undefined },
  { key: 'min_abs_pure_rank_ic_ann_ir_5d', label: '5 日纯 ICIR 绝对值下限', min: 0, max: undefined },
] as const;

export const cne5Columns = [
  { label: '总解释度', sort: 'r2_total', defaultOrder: 'asc', numeric: true },
  { label: '纯风格解释度', sort: 'r2_style', defaultOrder: 'asc', numeric: true },
  { label: '5 日纯 ICIR', sort: 'pure_rank_ic_ann_ir_5d', defaultOrder: 'desc', numeric: true },
  { label: '5 日 IC 保留率', sort: 'ic_retention_5d', defaultOrder: 'desc', numeric: true },
] as const;

export function supportsCne5(study?: Pick<StudyRecord, 'market' | 'universe'>) {
  return !!study && (study.market ?? 'cn_a') === 'cn_a' && !['all-etf', 'all_etf'].includes(study.universe);
}

export function isCne5Sort(sort?: FactorSort): sort is Cne5Sort {
  return cne5Columns.some(c => c.sort === sort);
}

export function cne5Error(values: Cne5Values) {
  for (const { key, label, min, max } of thresholds) {
    const n = values[key];
    if (n == null) continue;
    if (!Number.isFinite(n)) return `请填写有效的${label}`;
    if (max != null && (n < 0 || n > max)) return `${label}须在 0 到 1 之间`;
    if (min != null && n < min) return `${label}不能为负数`;
  }
}

export function listScreen(values: Cne5Values, sort: FactorSort): Pick<FactorQuery, 'filter' | 'cne5_ret_kind'> {
  const bounds: Cne5Thresholds = {};
  for (const { key } of thresholds) {
    if (values[key] != null) bounds[key] = values[key];
  }
  const filter = Object.keys(bounds).length ? JSON.stringify(bounds) : undefined;
  return { filter, cne5_ret_kind: filter || isCne5Sort(sort) ? values.cne5_ret_kind : undefined };
}

export function usesCne5(spec: FactorSetFilterSpec) {
  return spec.sort_by === 'pure_rank_ic_ann_ir_5d' || thresholds.some(({ key }) => spec[key] != null);
}

export function clearCne5(spec: FactorSetFilterSpec): FactorSetFilterSpec {
  const next = { ...spec };
  for (const { key } of thresholds) delete next[key];
  delete next.cne5_ret_kind;
  if (next.sort_by === 'pure_rank_ic_ann_ir_5d') delete next.sort_by;
  return next;
}

// Keep a return-kind preference local until a threshold or the pure ICIR sort is active.
export function setScreen(spec: FactorSetFilterSpec, stock: boolean) {
  if (!stock || !usesCne5(spec)) return clearCne5(spec);
  return spec;
}
