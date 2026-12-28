import type { api } from '../client';

// 由 tsc --noEmit 检查。单评响应始终包含 error，任务中心另用 error_message。
type EvalMethod = 'submitArenaFactorEval' | 'rangeFactorEval' | 'cancelRangeFactorEval';
type EvalJob = Awaited<ReturnType<(typeof api)[EvalMethod]>>;
type Assert<T extends true> = T;

export type FactorEvalErrorContract = [
  Assert<EvalJob extends { error: string | null } ? true : false>,
  Assert<string | null extends EvalJob['error'] ? true : false>,
  Assert<'error_message' extends keyof EvalJob ? false : true>,
];
