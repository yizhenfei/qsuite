import type { api } from '../client';
import type { FactorEvalJobRecord, JobStatus, TaskStatus } from '../types';

// 由 tsc --noEmit 检查每个方法，避免把三个返回类型合并后掩盖单个入口的错配。
type Submitted = Awaited<ReturnType<typeof api.submitArenaFactorEval>>;
type Detail = Awaited<ReturnType<typeof api.rangeFactorEval>>;
type Cancellation = Awaited<ReturnType<typeof api.cancelRangeFactorEval>>;
type Job = Awaited<ReturnType<typeof api.job>>;
type Task = Awaited<ReturnType<typeof api.task>>;
type Assert<T extends true> = T;
type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;

type EvalStates = 'queued' | 'running' | 'succeeded' | 'failed' | 'cancelling' | 'cancelled';
type JobStates = 'queued' | 'running' | 'completed' | 'failed' | 'cancelled';
type TaskStates = JobStates | 'pausing' | 'paused' | 'cancelling';
type AbsentKeys = 'target_kind' | 'updated_at' | 'error_message';
type ArenaResponse = Submitted | Detail | Cancellation;

export type FactorEvalContracts = [
  Assert<Equal<Submitted['status'], 'queued'>>,
  Assert<Equal<Submitted['error'] | Submitted['finished_at'] | Submitted['report'], null>>,
  Assert<Equal<Detail['status'], EvalStates>>,
  Assert<Equal<Cancellation['status'], 'cancelling' | 'cancelled'>>,
  Assert<Equal<FactorEvalJobRecord['status'], EvalStates>>,
  Assert<Equal<ArenaResponse['mining_arena_id'], number>>,
  Assert<Equal<ArenaResponse['finished_at'], string | null>>,
  Assert<Equal<ArenaResponse['created_at'], string>>,
  Assert<Equal<Extract<AbsentKeys, keyof Submitted | keyof Detail | keyof Cancellation>, never>>,
  Assert<Equal<JobStatus, JobStates>>,
  Assert<Equal<Job['status'], JobStates>>,
  Assert<Equal<Awaited<ReturnType<typeof api.jobs>>[number]['status'], JobStates>>,
  Assert<Equal<keyof Awaited<ReturnType<typeof api.status>>['job_counts'], JobStates>>,
  Assert<Equal<TaskStatus, TaskStates>>,
  Assert<Equal<Task['status'], TaskStates>>,
  Assert<Equal<Awaited<ReturnType<typeof api.tasks>>['items'][number]['status'], TaskStates>>,
  Assert<Equal<Job['error_message'], string | null>>,
  Assert<Equal<Task['error_message'], string | null>>,
  Assert<Equal<Extract<'error', keyof Job | keyof Task>, never>>,
];

const queued = {
  eval_id: 'fe_7', task_id: 7, factor_id: 3, factor_name: 'alpha',
  status: 'queued', created_at: '2026-01-01T00:00:00Z', finished_at: null, error: null, report: null,
} as const;
const arena = { ...queued, mining_arena_id: 2 } satisfies Submitted;
const study = { ...queued, study_id: 1, segment_seq: 2 } satisfies FactorEvalJobRecord;
const finished_at = '2026-01-01T00:00:01Z';
({ ...arena, status: 'running' } satisfies Detail);
({ ...arena, status: 'cancelling' } satisfies Cancellation);
({ ...arena, status: 'cancelled', finished_at } satisfies Cancellation);
({ ...arena, status: 'failed', finished_at, error: 'invalid window' } satisfies Detail);

declare const report: NonNullable<Detail['report']>;
declare const summary: NonNullable<Detail['eval']>;
declare const ts_report: NonNullable<Detail['ts_report']>;
({ ...arena, status: 'succeeded', finished_at, report, eval: summary } satisfies Detail);
({ ...arena, status: 'succeeded', finished_at, ts_report } satisfies Detail);
({ ...study, status: 'succeeded', finished_at, ts_report } satisfies FactorEvalJobRecord);

// 与因子抽屉相同的提交入口，以及按实际报告分支取值的详情消费者。
export function consume(submitted: Submitted, detail: Detail) {
  submitted.task_id satisfies number;
  detail.eval_id satisfies `fe_${number}`;
  detail.factor_id satisfies number;
  detail.factor_name satisfies string;
  detail.error satisfies string | null;
  if (detail.report !== null) {
    detail.eval.market satisfies 'cn_a';
    detail.report.config.ic_horizon satisfies number;
    detail.report.portfolio.ir satisfies number | null;
    detail.ts_report satisfies undefined;
  } else if (detail.ts_report) {
    detail.eval satisfies undefined;
    detail.ts_report.subperiods[0].index satisfies number;
    detail.ts_report.subperiods[0].net_return satisfies number;
  }
}

// @ts-expect-error 普通作业与任务中心的 completed 不能用于单评
({ ...arena, status: 'completed' } satisfies Detail);
// @ts-expect-error 单评不支持暂停
({ ...arena, status: 'paused' } satisfies Detail);
// @ts-expect-error 提交返回固定的排队快照
({ ...arena, status: 'running' } satisfies Submitted);
// @ts-expect-error 对成功记录取消返回 HTTP 409
({ ...arena, status: 'succeeded' } satisfies Cancellation);
// @ts-expect-error 靶场接口不会返回课题记录
study satisfies Detail;
// @ts-expect-error 靶场与课题字段互斥
({ ...study, mining_arena_id: 2 } satisfies FactorEvalJobRecord);
// @ts-expect-error 课题必须有段号
({ ...queued, study_id: 1 } satisfies FactorEvalJobRecord);
// @ts-expect-error 不适用的 ID 省略
({ ...arena, study_id: null } satisfies Detail);
const { report: _report, ...withoutReport } = arena;
// @ts-expect-error 未出报告时 report 仍须存在
withoutReport satisfies Detail;
// @ts-expect-error 不含摘要时省略 eval
({ ...arena, eval: null } satisfies Detail);
// @ts-expect-error 不含时序报告时省略 ts_report
({ ...arena, ts_report: null } satisfies Detail);
// @ts-expect-error A 股报告总是附带摘要
({ ...arena, report } satisfies Detail);
// @ts-expect-error 同一响应不能同时携带两种报告
({ ...arena, report, eval: summary, ts_report } satisfies Detail);
