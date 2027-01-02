import { parse } from 'smol-toml';
import type { FactorSetFilterSpec, MiningUniverse, SampleOptions, StudyRecord, StudySegment, TrainingOptions } from '../api/types.ts';

export function supportsScope(study?: Pick<StudyRecord, 'market' | 'universe'>) {
  return study?.universe === 'all-stock' && (study.market ?? 'cn_a') === 'cn_a';
}

export function scopeChoices(universes: MiningUniverse[]) {
  return [
    { id: '', name: '继承课题 · 全市场 A 股', coverage_start: null, monthly_approximation: false },
    ...universes.filter(item => item.id !== 'all-stock' && item.id !== 'all-etf' && item.coverage_start),
  ];
}

export type ScreeningMode = 'static' | 'rolling' | 'window';

export function screeningMode(spec?: FactorSetFilterSpec): ScreeningMode {
  return spec?.rolling ? 'rolling' : spec?.eval_start || spec?.eval_end ? 'window' : 'static';
}

export function setScreeningMode(spec: FactorSetFilterSpec, mode: ScreeningMode): FactorSetFilterSpec {
  if (mode === 'rolling') {
    return {
      ...spec,
      rolling: spec.rolling ?? { window_bars: 252, step_bars: 20, eval_horizon: 5, auto_import_global: false },
      eval_start: undefined, eval_end: undefined, combine_op: undefined, secondary_set_id: undefined,
    };
  }
  return mode === 'window'
    ? { ...spec, rolling: undefined }
    : { ...spec, rolling: undefined, eval_start: undefined, eval_end: undefined, neutralize: undefined };
}

export function screeningError(
  spec: FactorSetFilterSpec, mode: ScreeningMode, segment: Pick<StudySegment, 'start_date' | 'end_date'>,
) {
  if (mode === 'static' && spec.scope_universe) return '子池需使用滚动筛选或指定日期区间评测';
  if (mode !== 'window') return;
  if (!spec.eval_start && !spec.eval_end) return '请填写评测开始日期或结束日期，另一端默认使用当前样本段边界';
  const end = spec.eval_end || segment.end_date;
  if (end && (spec.eval_start || segment.start_date) >= end) return '评测开始日期必须早于结束日期';
}

export function presetSpec(spec: FactorSetFilterSpec, rules: FactorSetFilterSpec): FactorSetFilterSpec {
  const { parent_set_id, accepted_only, secondary_set_id, combine_op, scope_universe, rolling,
    eval_start, eval_end, neutralize, max_factors, exact_orthogonal } = spec;
  return { parent_set_id, accepted_only, secondary_set_id, combine_op, scope_universe, rolling,
    eval_start, eval_end, neutralize, max_factors, exact_orthogonal, ...rules };
}

export function setTrainingScope<T extends SampleOptions>(config: T, scope?: string | null): T {
  const next = { ...config };
  if (scope) next.scope_universe = scope;
  else {
    delete next.scope_universe;
    // An ordinary sample_filter still owns its original prediction mode.
    if (!config.sample_filter) delete next.predict_scope;
  }
  return next;
}

export function predictionLabel(config: SampleOptions): string {
  if (config.scope_universe) {
    return config.predict_scope === 'all' ? '母课题 · 全市场 A 股' : config.scope_universe + ' 内合格股票';
  }
  return config.sample_filter && config.predict_scope !== 'all' ? '训练池内通过样本过滤的股票' : '训练股票池';
}

export function archivedScope(config: SampleOptions, selectionUniverse?: string) {
  if (!config.scope_universe) return;
  return {
    selection: selectionUniverse === 'all-stock' ? '全市场 A 股' : selectionUniverse || '未记录',
    training: config.scope_universe,
    prediction: predictionLabel(config),
  };
}

export function featureNeutralizeLabel(config: TrainingOptions) {
  const feature = config.feature_neutralize;
  if (!feature) return;
  if (feature.mode === 'sector_size') return '行业 + 流通市值';
  const controls = feature.controls === 'none' ? '仅截距' : '行业';
  const styles = feature.cne5_styles?.join('、') ?? '全部风格';
  return `${controls} + CNE5（${styles}）`;
}

export function gruRunScope(toml: string) {
  try {
    const config = parse(toml) as {
      train?: TrainingOptions;
      mine?: { walk_forward?: TrainingOptions };
    };
    const settings = config.train ?? config.mine?.walk_forward;
    if (settings?.feature_neutralize || (typeof settings?.scope_universe === 'string' && settings.scope_universe)) {
      return settings;
    }
  } catch {
    // A legacy run can lack a readable configuration. Keep attempts and logs accessible.
  }
}
