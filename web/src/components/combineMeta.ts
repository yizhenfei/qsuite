import type { CombineConfig, StudyFactorSetRecord } from '../api/types.ts';

export const targets = { cs_rank: '截面收益排名', excess_return: '截面超额收益' };
export const windows = { rolling: '滚动窗口', expanding: '扩展窗口' };

export function isFixedWeightsCombine(config: CombineConfig): boolean {
  return config.linear?.method === 'fixed_weights';
}

export function isZeroParamCombine(config: CombineConfig): boolean {
  const method = config.linear?.method;
  return method === 'equal_rank' || method === 'winsor_zscore' || method === 'fixed_weights';
}

export function canRefillCombineRun(run: { combine_config: CombineConfig }): boolean {
  return !isFixedWeightsCombine(run.combine_config);
}

export function formatCombineRowSchedule(config: CombineConfig): { primary: string; secondary: string } {
  const lin = config.linear;
  if (lin?.method === 'fixed_weights') {
    const prep = config.preprocess === 'cs_rank' ? '截面排名' : `去极值 Z-score (${lin.clip_sigma ?? 3}σ)`;
    const policy = lin.missing_policy === 'renormalize' ? '缺失重归一化' : '缺失填 0';
    return { primary: `固定权重 · ${prep}`, secondary: `${policy} · 零参数全段` };
  }
  if (lin?.method === 'equal_rank') {
    return { primary: '等权截面秩', secondary: '零参数全段合成' };
  }
  if (lin?.method === 'winsor_zscore') {
    return { primary: `去极值 Z-score (${lin.clip_sigma ?? 3}σ)`, secondary: '零参数全段合成' };
  }
  return {
    primary: `${targets[config.label_mode]} ${config.label_horizon} 日`,
    secondary: `${windows[config.window_mode]} ${config.train_window} 日，步长 ${config.retrain_every} 日`,
  };
}

export function formatFactorSetLineage(set: StudyFactorSetRecord): string {
  if (set.snapshot_version) {
    return `靶场 ${set.source_arena_ids?.map(id => '#' + id).join('、') ?? ''} · 快照 v${set.snapshot_version}`;
  }
  switch (set.source_kind) {
    case 'seed_import': return set.source_seed_run_id ? `历史导入 #${set.source_seed_run_id}` : '历史导入';
    case 'model_prune': return set.source_model_id ? `模型 #${set.source_model_id} 剪枝` : '模型特征剪枝';
    case 'manual': return '手动挑选';
    case 'derived': {
      if (set.spec.rolling) {
        if (set.parent_set_id) {
          const accepted = set.spec.accepted_only ? '（仅已采纳）' : '';
          if (set.spec.parent_snapshot_version) {
            return `因子集 ${set.parent_set_name ?? '#' + set.parent_set_id} · 快照 v${set.spec.parent_snapshot_version}${accepted} · 滚动筛选`;
          }
          return `因子集 ${set.parent_set_name ?? '#' + set.parent_set_id}${accepted} · 滚动筛选`;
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
