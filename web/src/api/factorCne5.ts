import { api, request, write } from './client';
import type { TaskViewDto } from './types';

export type RetKind = 'o2o' | 'c2c';
type Value = number | null;
type Styles = [Value, Value, Value, Value, Value, Value, Value, Value, Value, Value];
export interface Cne5SignalSummary {
  valid_days: number;
  avg_coverage: number;
  r2_total_mean: Value;
  r2_style_mean: Value;
  exp_mean: Styles;
  exp_tstat: Styles;
  raw_rank_ic_1d: Value;
  raw_rank_ic_5d: Value;
  raw_rank_ic_10d: Value;
  pure_rank_ic_1d: Value;
  pure_rank_ic_5d: Value;
  pure_rank_ic_10d: Value;
  pure_rank_ic_ann_ir_1d: Value;
  pure_rank_ic_ann_ir_5d: Value;
  pure_rank_ic_ann_ir_10d: Value;
  ic_retention_5d: Value;
  fm_ann_return: Value;
  fm_ir: Value;
  fm_nw_tstat: Value;
  pure_top5_ann_excess_5d: Value;
  pure_top5_ir_5d: Value;
  extra: {
    top_industries: [number, number][];
    exp_std: Styles;
    head_exposures: Styles;
    raw_rank_ic_ann_ir: [Value, Value, Value];
    ridge_days: number;
  };
}

export interface FactorCne5Day {
  date: string;
  styles: number[];
  r2_total: number;
  raw_ic_1d: Value;
  pure_ic_1d: Value;
  fm_ret: Value;
}

export interface FactorCne5Report {
  status: 'completed';
  summary: Cne5SignalSummary;
  daily?: FactorCne5Day[];
  start_date: string;
  end_date: string;
  segment_seq: number;
  universe: string;
  cne5_spec_version: string;
}

type Submission = { factor_id: number } & (
  { task_id: number; status: string } | { status: 'completed'; summary: Cne5SignalSummary }
);
type Snapshot = FactorCne5Report | { status: 'missing' } | { task: TaskViewDto };

export function submitDiagnosis(path: string, ret_kind: RetKind, segment: number) {
  return write<Submission>(path, 'POST', { ret_kind, segment });
}

export async function readDiagnosis(path: string, retKind: RetKind, segment: number,
  taskId: number | undefined, signal: AbortSignal): Promise<Snapshot> {
  if (taskId != null) {
    const task = await api.task(taskId, signal);
    if (task.status !== 'completed') return { task };
  }
  return request<FactorCne5Report | { status: 'missing' }>(
    `${path}?ret_kind=${retKind}&daily=true&segment=${segment}`, { signal, cache: 'no-store' });
}

export function pollDiagnosis(snapshot: Snapshot) {
  if ('task' in snapshot && !['failed', 'cancelled'].includes(snapshot.task.status)) return 1500;
}
