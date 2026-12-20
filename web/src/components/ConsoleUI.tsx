import { useCallback, useState, type ReactNode } from 'react';
import { ApiRequestError, request } from '../api/client';
import type { StudySeedRunPhase } from '../api/types';
import { Empty, ErrorText, Pagination, dateLabel, useQuery } from './ui';

export type TaskKind =
  | 'mining'
  | 'gru'
  | 'curation'
  | 'seed'
  | 'factor_set'
  | 'combine'
  | 'backtest'
  | 'factor_eval'
  | 'segment_eval';
export type TaskStatus =
  | 'queued'
  | 'running'
  | 'pausing'
  | 'paused'
  | 'cancelling'
  | 'cancelled'
  | 'completed'
  | 'failed';
export const taskKinds: Record<TaskKind, string> = {
  mining: '挖掘',
  gru: '神经挖掘',
  curation: '治理',
  seed: '同步',
  factor_set: '建集',
  combine: '组合',
  backtest: '回测',
  factor_eval: '单因子评测',
  segment_eval: '样本段补评',
};
export const size = 20;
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
export const waitReasons: Record<string, string> = {
  worker: '等待节点',
  memory: '等待内存',
  slot: '等待训练槽位',
  temporary_disk: '等待临时盘空间',
  provider: '等待模型服务',
  backoff: '等待重试',
  waiting_for_workers: '等待算力节点接入',
  capacity: '等待算力',
  data_fetch: '等待取数',
  memory_pressure: '内存不足',
};
export const progressUnits: Record<string, string> = {
  轮: '轮',
  因子: '因子',
  试验: '试验',
  折: '折',
  交易日: '交易日',
  天: '天',
  模型: '模型',
  rounds: '轮',
  factors: '因子',
  folds: '折',
  days: '天',
};
export const reasons = {
  no_demand: '暂无需求',
  within_target: '可按时完成',
  disabled: '自动扩容已关闭',
  at_capacity: '已达实例上限',
  incompatible: '没有匹配的机型',
  no_speedup: '扩容无法缩短耗时',
  cold_start: '首次启动',
  debouncing: '等待缺口持续',
  scale_up: '扩容',
  scale_down: '缩容',
  reconciling: '等待实例状态同步',
  backoff: '等待重试',
  ownership_mismatch: '实例归属不匹配',
};
export type GruStage = 'gru_preparing' | 'gru_training' | 'gru_predicting' | 'gru_evaluating';
export const gruStages: Record<GruStage, string> = {
  gru_preparing: '准备特征',
  gru_training: '模型训练',
  gru_predicting: '样本外推理',
  gru_evaluating: '指标评估',
};
export const seedPhases: Record<StudySeedRunPhase, string> = {
  queued: statuses.queued,
  curating: '全局治理',
  selecting: '扫描候选',
  evaluating: '样本段评测',
  deduping: '整理指纹',
  admitting: '归档入池',
  completed: statuses.completed,
  cancelled: statuses.cancelled,
  failed: statuses.failed,
};
const words: Record<string, string> = {
  ...taskKinds,
  ...statuses,
  ...gruStages,
  ...seedPhases,
  ...reasons,
  ...waitReasons,
  ...progressUnits,
  delete: '释放',
  status: '状态变化',
  stage: '阶段变化',
  checkpoint: '保存进度',
  migration_reconcile: '迁移对账',
  llm_reconcile_discard_and_resume: '丢弃重跑',
  llm_reconcile_abort: '对账中止',
  task_stalled: '任务长时间无进展',
  worker_offline: '节点离线',
  capacity_capped: '达到实例上限且算力不足',
  cloud_op_failed: '云实例操作失败',
  high_memory_pressure: '内存压力持续偏高',
  request_repeated_failure: '计算请求反复失败',
  created: '已创建',
  submitted: '已提交',
  started: '已启动',
  status_changed: '状态变化',
  stage_changed: '阶段变化',
  priority_changed: '优先级变化',
  wait: '等待',
  resumed: '已恢复',
  retry: '重试',
  pause: '暂停',
  resume: '恢复',
  cancel: '取消',
  release: '释放',
  create: '创建',
  decision: '调度判断',
  hold: '维持现状',
  none: '无',
};
export function label(key?: string | null, fallback = '—') {
  return (key && (words[key] || (/[一-鿿]/.test(key) && !/\bS\d+\b/i.test(key) && key))) || fallback;
}
export const number = (n?: number | null) =>
  n == null ? '—' : n.toLocaleString('zh-CN', { maximumFractionDigits: 2 });
export const percent = (n?: number | null) => (n == null ? '—' : number(n * 100) + '%');
export const operation = () => Array.from(crypto.getRandomValues(new Uint32Array(4))).join('-');
export function useRead<T>(path: string, refresh = 0, interval = 10000) {
  return useQuery(
    useCallback((signal: AbortSignal) => request<T>(path, { signal }), [path]),
    { refresh, interval },
  );
}
export function useCommand() {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const [revision, refresh] = useState(0);
  async function run(action: () => Promise<void>, conflict?: () => void) {
    setBusy(true);
    setError(undefined);
    try {
      await action();
    } catch (e) {
      if (e instanceof ApiRequestError && e.status === 409) {
        conflict?.();
        setError(e.code === 'conflict' ? `${e.message}。正在刷新，请核对后再操作。` : '状态已变化，正在刷新，请核对后再操作。');
      } else
        setError(
          e instanceof ApiRequestError && (e.status === 400 || e.status === 405)
            ? e.message
            : '操作未完成，请核对当前状态。',
        );
    } finally {
      setBusy(false);
      refresh((v) => v + 1);
    }
  }
  return { busy, error, revision, run, setError };
}
export function Stats({ values }: { values: Record<string, ReactNode> }) {
  return (
    <div className="console-stats">
      {Object.entries(values).map(([k, v]) => (
        <div key={k}>
          <div className="muted">{k}</div>
          <strong>{v}</strong>
        </div>
      ))}
    </div>
  );
}
export function Filter({
  name,
  options,
  value,
  onChange,
}: {
  name: string;
  options: Record<string, string>;
  value: string;
  onChange: (s: string) => void;
}) {
  return (
    <select aria-label={name} value={value} onChange={(e) => onChange(e.target.value)}>
      <option value="">全部{name}</option>
      {Object.entries(options).map(([key, v]) => (
        <option key={key} value={key}>
          {v}
        </option>
      ))}
    </select>
  );
}
export function Table({
  heads,
  rows,
  page,
  next,
  change,
}: {
  heads: string[];
  rows: ReactNode[][] | undefined;
  page: number;
  next: boolean;
  change: (p: number) => void;
}) {
  return (
    <div className="surface table-scroll">
      <table className="data-table compact">
        <thead>
          <tr>
            {heads.map((h) => (
              <th key={h}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows?.length ? (
            rows.map((row, i) => (
              <tr key={i}>
                {row.map((cell, j) => (
                  <td key={j}>{cell}</td>
                ))}
              </tr>
            ))
          ) : (
            <tr>
              <td colSpan={heads.length}>
                <Empty>{rows ? '暂无记录' : '正在加载…'}</Empty>
              </td>
            </tr>
          )}
        </tbody>
      </table>
      <Pagination page={page} hasNext={next} onChange={change} />
    </div>
  );
}
export function TaskLinks({ ids }: { ids: number[] }) {
  return ids?.length ? (
    <div className="toolbar-actions">
      {ids.map((id) => (
        <a className="text-button" key={id} href={'/tasks/' + id}>
          #{id}
        </a>
      ))}
    </div>
  ) : (
    <>—</>
  );
}
function ids(raw?: string) {
  try {
    const list: unknown = JSON.parse(raw || '[]');
    return Array.isArray(list) ? list.filter(Number.isSafeInteger) : [];
  } catch {
    return [];
  }
}
interface Event {
  event_id: number;
  created_at: string;
  event_kind: string;
  detail_json?: string | null;
  from_status: string;
  to_status: string;
  stage: string;
  wait_reason: string;
  action: string;
  reason: string;
  gap_core_secs: number;
  target_delta: number;
  related_task_ids_json: string;
  instance_ids_json: string;
}
export function Events({ id, refresh }: { id?: number; refresh: number }) {
  const [filter, setFilter] = useState('');
  const [stack, setStack] = useState<(number | undefined)[]>([undefined]);
  const page = stack.length - 1;
  const cursor = stack[page];
  const endpoint = id ? '/tasks/' + id : '/autoscaler';
  const query = useRead<{ items: Event[] }>(
    endpoint +
      '/events?limit=' +
      (size + 1) +
      (cursor !== undefined ? '&before_event_id=' + cursor : '') +
      (filter ? '&filter=' + filter : ''),
    refresh,
  );
  const items = query.data?.items;
  return (
    <>
      <div className="toolbar">
        <h2>{id ? '任务事件' : '决策历史'}</h2>
        <Filter
          name={id ? '事件' : '决策原因'}
          options={id ? { ...statuses, stage: '阶段变化', wait: '等待变化', checkpoint: '保存进度' } : reasons}
          value={filter}
          onChange={(s) => {
            setFilter(s);
            setStack([undefined]);
          }}
        />
      </div>
      <ErrorText message={query.error} retry={query.retry} />
      <Table
        heads={
          id
            ? ['时间', '事件', '状态变化', '阶段', '等待原因']
            : ['时间', '操作', '原因', '缺口（核秒）', '实例增减', '关联任务']
        }
        rows={items
          ?.slice(0, size)
          .map((e) =>
            id
              ? [
                  dateLabel(e.created_at),
                  e.event_kind === 'wait' && !e.wait_reason ? '结束等待' : label(e.event_kind, '任务更新'),
                  [label(e.from_status, ''), label(e.to_status, '')].filter(Boolean).join(' → ') || '—',
                  label(e.stage),
                  label(e.wait_reason),
                ]
              : [
                  dateLabel(e.created_at),
                  label(e.action, '调度判断'),
                  label(e.reason),
                  number(e.gap_core_secs),
                  e.target_delta,
                  <TaskLinks ids={ids(e.related_task_ids_json)} />,
                ],
          )}
        page={page}
        next={(items?.length ?? 0) > size}
        change={(p) => setStack(p < page ? stack.slice(0, -1) : [...stack, items![size - 1].event_id])}
      />
    </>
  );
}
