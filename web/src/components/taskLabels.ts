import type { TaskKind, TaskStatus } from '../api/types';

export const taskKinds: Record<TaskKind, string> = {
  mining: '挖掘',
  gru: '神经挖掘',
  gp: 'GP 演化',
  curation: '治理',
  seed: '同步',
  factor_set: '建集',
  combine: '组合',
  backtest: '回测',
  factor_eval: '单因子评测',
  segment_eval: '样本段补评',
  arena_import: '靶场导入',
};

export const statuses: Record<TaskStatus, string> = {
  queued: '排队中',
  running: '运行中',
  pausing: '正在暂停',
  paused: '已暂停',
  cancelling: '正在取消',
  cancelled: '已取消',
  completed: '已完成',
  failed: '失败',
};
