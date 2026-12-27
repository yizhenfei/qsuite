import type { api } from '../client';
import type { SubmitFactorEvalInput } from '../types';

// 由 tsc --noEmit 检查抽屉的实际提交入口和导出的请求类型。
type Input = Parameters<typeof api.submitArenaFactorEval>[1];
type Assert<T extends true> = T;
type DateKey = 'start_date' | 'end_date';

export type ArenaEvalInputContract = [
  Assert<Input extends { factor: string } ? true : false>,
  Assert<Extract<DateKey, keyof Input | keyof SubmitFactorEvalInput> extends never ? true : false>,
];

const input = { factor: String(12) } satisfies Input;
// @ts-expect-error 靶场决定整个评测区间
({ ...input, start_date: '2024-01-01', end_date: '2024-01-31' } satisfies Input);
// @ts-expect-error 也不能只覆盖起点
({ ...input, start_date: '2024-01-01' } satisfies Input);
// @ts-expect-error 也不能只覆盖终点
({ ...input, end_date: '2024-01-31' } satisfies Input);
