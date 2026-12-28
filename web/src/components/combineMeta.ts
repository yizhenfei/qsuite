import type { CombineConfig } from '../api/types.ts';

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
