import { api } from '../api/client';
import type { FactorSetFilterSpec, FactorSetItemSummary, StudyFactorSetRecord, CombineConfig, FactorListItem, LinearMethod, StudyRecord } from '../api/types';
import { neutralizeLabel } from '../neutralize';
import { formatWatermarkAndSourceTags } from './rollingFactorSet';
import type { Notify } from './ui';

import {
  canRefillCombineRun,
  formatCombineRowSchedule,
  isFixedWeightsCombine,
  isZeroParamCombine,
  targets,
  windows,
} from './combineMeta';
export {
  canRefillCombineRun,
  formatCombineRowSchedule,
  isFixedWeightsCombine,
  isZeroParamCombine,
  targets,
  windows,
};

export const preprocessing = { cs_zscore: '缩尾标准化', cs_rank: '截面排名', none: '不处理（原始值）' };
export const objectives = { regression: '均方误差', huber: '抗噪回归 (Huber)' };
export const combineModelKinds = { lgbm: 'LightGBM', linear: '线性 / 统计合成' } as const;

export function combineAutoNamePrefix(config: CombineConfig): string {
  const lin = config.linear;
  if (!lin) return 'lgbm';
  const method: LinearMethod = lin.method ?? 'regularized';
  if (method === 'equal_rank') return 'eqrank';
  if (method === 'winsor_zscore') return 'wzscore';
  if (method === 'ic_ir_linear') return 'icir';
  if (method === 'fixed_weights') return 'fw';
  if (lin.loss === 'huber') return 'huber';
  return lin.l1_ratio > 0 ? 'enet' : 'ridge';
}

export function combineAutoNamePlaceholder(config: CombineConfig, featureCount: number): string {
  const prefix = combineAutoNamePrefix(config);
  return isZeroParamCombine(config)
    ? `${prefix}_f${featureCount}_v1`
    : `${prefix}_${config.label_horizon || 5}d_f${featureCount}_v1`;
}
export const linearMethods = {
  regularized: '正则化回归（Ridge / ElasticNet / Huber）',
  equal_rank: '等权截面秩（零参数全段）',
  winsor_zscore: '去极值标准化等权（零参数全段）',
  ic_ir_linear: '滚动 IC-IR 加权',
  fixed_weights: '固定权重多腿元合成（零参数全段）',
} as const;
export const linearLosses = { squared: '平方损失（Ridge / ElasticNet）', huber: 'Huber 稳健损失' } as const;
export const linearValidMetrics = { rank_ic: '日均截面 RankIC（推荐）', loss: '验证集加权损失' } as const;
export const factorKindLabels: Record<'expr' | 'lgbm' | 'linear' | 'gru', string> = {
  expr: '公式因子',
  lgbm: 'LightGBM',
  linear: '线性模型',
  gru: 'GRU',
};

export interface CombineModalDraft {
  factorSetId?: number | null;
  baseFactorId?: number | null;
  baseFactorFeatureIds?: number[];
  initialFeatureIds?: number[];
  initialConfig?: CombineConfig;
  initialName?: string;
  initialDescription?: string;
}

export interface CombineViewProps {
  study: StudyRecord;
  canCombine: boolean;
  onCreate: (draft: CombineModalDraft) => void;
  notify: Notify;
  onMutated: () => void;
}

export async function loadFactors(studyId: number, kind: 'expr' | 'lgbm' | 'linear', signal: AbortSignal) {
  const rows: FactorListItem[] = [];
  let offset = 0;
  do {
    const page = await api.factors({
      study_id: studyId, kind,
      sort: 'ir', order: 'desc', limit: 200, offset,
    }, signal);
    offset += page.items.length;
    rows.push(...(kind === 'expr'
      ? page.items.filter(({ factor }) => factor.status === 'evaluated' || factor.status === 'accepted')
      : page.items));
    if (!page.items.length || offset >= page.total) break;
  } while (!signal.aborted);
  return rows;
}

export function toggleId(ids: Set<number>, id: number) {
  const next = new Set(ids);
  if (next.has(id)) next.delete(id);
  else next.add(id);
  return next;
}

export const priorities = {
  fitness: '按 Fitness 优先', ir: '按单因子 IR 优先',
  abs_rank_ic_ir: '按 |RankIC IR| 优先', low_turnover: '按低双边换手优先',
  net_top5_excess_5d: '按 5 日多头扣费净超额优先', net_top5_excess_10d: '按 10 日多头扣费净超额优先',
};

export function formatFactorSetLineage(set: StudyFactorSetRecord): string {
  switch (set.source_kind) {
    case 'seed_import': return set.source_seed_run_id ? `历史导入 #${set.source_seed_run_id}` : '历史导入';
    case 'model_prune': return set.source_model_id ? `模型 #${set.source_model_id} 剪枝` : '模型特征剪枝';
    case 'manual': return '手动挑选';
    case 'derived': {
      if (set.spec.rolling) {
        if (set.parent_set_id) {
          return `因子集 ${set.parent_set_name ?? '#' + set.parent_set_id}${set.spec.accepted_only ? '（仅已采纳）' : ''} · 滚动筛选`;
        }
        if (set.spec.rolling.auto_import_global !== false) {
          return set.spec.accepted_only
            ? '全局因子库（仅已采纳） · 滚动筛选'
            : '全局因子库 · 滚动筛选';
        }
        return `${set.spec.accepted_only ? '仅已采纳' : '全部已评测'} · 滚动筛选`;
      }
      const base = set.parent_set_id
        ? `因子集 ${set.parent_set_name ?? '#' + set.parent_set_id}${set.spec.accepted_only ? '（仅已采纳）' : ''}`
        : set.spec.accepted_only ? '仅已采纳' : '全部已评测';
      const op = set.spec.combine_op;
      const verb = { union: '并入', intersect: '交集', subtract: '排除' };
      const extra = op && set.secondary_set_id ? ` ${verb[op]} ${set.secondary_set_name ?? '#' + set.secondary_set_id}` : '';
      return base + extra + ' 派生';
    }
  }
}

export function formatFactorSetRules(s: FactorSetFilterSpec): string[] {
  const tags: string[] = [];
  const add = (label: string, value?: number | null, ratio = false) => {
    if (value != null) tags.push(label + ' ' + (ratio ? Number((value * 100).toFixed(6)) + '%' : value));
  };
  if (s.rolling) {
    const r = s.rolling;
    tags.push(`步长 ${r.step_bars} / 窗口 ${r.window_bars}`);
    if (r.head_quantile != null) {
      tags.push(`评估 ${r.eval_horizon} 日（前 ${Number((r.head_quantile * 100).toFixed(4))}%）`);
    } else {
      tags.push(`评估 ${r.eval_horizon} 日`);
    }
    if (r.max_replacements != null) {
      tags.push(`单次最多替换 ${r.max_replacements} 项`);
    }
  }
  tags.push(...formatWatermarkAndSourceTags(s));
  if (s.neutralize) tags.push(`中性化：${neutralizeLabel(s.neutralize)}`);
  add('上限', s.max_factors);
  add('IR ≥', s.min_ir);
  add('Fitness ≥', s.min_fitness);
  add('|RankIC| ≥', s.min_abs_rank_ic);
  add('覆盖率 ≥', s.min_coverage, true);
  add('Margin ≥', s.min_margin_bps);
  add('5日 Top5% IR ≥', s.min_top5_ir_5d);
  add('10日 Top5% IR ≥', s.min_top5_ir_10d);
  add('20日 Top5% IR ≥', s.min_top5_ir_20d);
  add('5日净超额 ≥', s.min_net_top5_excess_5d, true);
  add('10日净超额 ≥', s.min_net_top5_excess_10d, true);
  add('5日 Top5% 换手 ≤', s.max_top5_one_sided_turnover_5d, true);
  add('10日 Top5% 换手 ≤', s.max_top5_one_sided_turnover_10d, true);
  add('换手 ≥', s.min_two_sided_turnover, true);
  add('换手 ≤', s.max_two_sided_turnover, true);
  add('自相关 ≥', s.min_autocorr);
  add('自相关 ≤', s.max_autocorr);
  add('正收益年 ≥', s.min_positive_year_ratio, true);
  add('秩相关 ≤', s.max_abs_rank_corr);
  if (s.max_abs_rank_corr != null || s.rolling != null || s.max_factors != null) {
    tags.push(priorities[s.sort_by ?? 'fitness']);
  }
  if (s.include_ids?.length) tags.push(`指定纳入 ${s.include_ids.length} 项`);
  if (s.exclude_ids?.length) tags.push(`手动排除 ${s.exclude_ids.length} 项`);
  if (s.exclude_set_ids?.length) tags.push(`排除因子集 ${s.exclude_set_ids.length} 个`);
  return tags;
}

export function summarizeCycleMix(items: Pick<FactorSetItemSummary, 'rank_autocorr_1d' | 'two_sided_turnover'>[]): string {
  let fast = 0;
  let mid = 0;
  let slow = 0;
  for (const item of items) {
    if (item.rank_autocorr_1d != null) {
      if (item.rank_autocorr_1d >= 0.7) slow++;
      else if (item.rank_autocorr_1d <= 0.5) fast++;
      else mid++;
    } else if (item.two_sided_turnover != null) {
      if (item.two_sided_turnover <= 0.4) slow++;
      else if (item.two_sided_turnover >= 0.8) fast++;
      else mid++;
    }
  }
  return fast + mid + slow ? `快 ${fast} / 中 ${mid} / 慢 ${slow}` : '—';
}
