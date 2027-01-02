import type { TaskViewDto } from './types';

interface Pending {
  study_id: number;
  segment: number;
  ret_kind: 'o2o' | 'c2c';
  factor_ids: number[];
  missing_count: number;
}
export interface Cne5Progress {
  completed: number;
  total: number;
}
export type OnCne5Progress = (progress: Cne5Progress) => void;

type Request = <T>(path: string, options?: RequestInit) => Promise<T>;

function delay(signal?: AbortSignal) {
  return new Promise<void>((resolve, reject) => {
    signal?.throwIfAborted();
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', abort);
      resolve();
    }, 1000);
    function abort() {
      clearTimeout(timer);
      reject(signal?.reason);
    }
    signal?.addEventListener('abort', abort, { once: true });
  });
}

// A pending response never contains results or a created set. Only that
// response may cause the original POST to be issued again.
export async function withCne5Diagnostics<T extends object>(
  request: Request, study: number | undefined, path: string, body?: object, signal?: AbortSignal,
  onProgress?: OnCne5Progress,
): Promise<T> {
  const options = body === undefined ? { signal } : { method: 'POST', body: JSON.stringify(body), signal };
  const seen = new Set<number>();
  let window: Pending | undefined;
  for (;;) {
    signal?.throwIfAborted();
    const result = await request<T | { cne5_pending: Pending }>(path, options);
    if (!('cne5_pending' in result)) return result;
    const pending = result.cne5_pending;
    const { study_id, segment, ret_kind, factor_ids, missing_count } = pending;
    if (!study || study_id !== study || !Number.isSafeInteger(segment) || segment < 1
      || !['o2o', 'c2c'].includes(ret_kind) || !Array.isArray(factor_ids) || !factor_ids.length
      || factor_ids.length > 100 || !Number.isSafeInteger(missing_count) || missing_count < factor_ids.length
      || (window && (window.segment !== segment || window.ret_kind !== ret_kind))) {
      throw new Error('CNE5 补算范围异常，请刷新后重试');
    }
    for (const id of factor_ids) {
      if (!Number.isSafeInteger(id) || id < 1 || seen.has(id)) {
        throw new Error('CNE5 补算未得到匹配的诊断，请检查任务和行情快照');
      }
      seen.add(id);
    }
    window = pending;
    signal?.throwIfAborted();
    const total = seen.size - factor_ids.length + missing_count;
    onProgress?.({ completed: total - missing_count, total });
    signal?.throwIfAborted();
    const batch = await request<{ tasks: { task_id: number }[] }>(`/studies/${study}/factors/cne5-backfill`, {
      signal, method: 'POST', body: JSON.stringify({ segment, ret_kind, factor_ids, apply: true }),
    });
    // The server queues all items together. Poll one outstanding task at a
    // time to keep request volume bounded even for full batches.
    if (!Array.isArray(batch.tasks) || batch.tasks.length > factor_ids.length) {
      throw new Error('CNE5 补算任务列表无效');
    }
    let completed = seen.size - batch.tasks.length;
    signal?.throwIfAborted();
    if (batch.tasks.length < factor_ids.length) onProgress?.({ completed, total });
    for (const { task_id } of batch.tasks) {
      if (!Number.isSafeInteger(task_id) || task_id < 1) throw new Error('CNE5 补算任务编号无效');
      for (;;) {
        signal?.throwIfAborted();
        const task = await request<TaskViewDto>(`/tasks/${task_id}`, { signal, cache: 'no-store' });
        if (task.status === 'completed') break;
        if (task.status !== 'queued' && task.status !== 'running') {
          throw new Error(`CNE5 补算任务 #${task_id} 未完成，${task.error_message || task.stop_reason || task.status}`);
        }
        await delay(signal);
      }
      signal?.throwIfAborted();
      onProgress?.({ completed: ++completed, total });
    }
  }
}
