import { useCallback, useState, type ReactNode } from 'react';
import { ApiRequestError, api } from '../api/client';
import type {
  AutoscalerEventDto,
  MiningArenaFactorOrigin,
  MiningArenaFactorStatus,
  MiningArenaStatus,
  PhaseKind,
  QualityFailure,
  StudySeedRunPhase,
  TaskEventDto,
  TaskKind,
  TaskStatus,
  WaitReason,
} from '../api/types';
import { AppLink } from './AppLink';
import { statuses, taskKinds } from './taskLabels';
import { Empty, ErrorText, Pagination, dateLabel, useQuery } from './ui';

export type { TaskKind, TaskStatus };
export { statuses, taskKinds };

export const phaseKindLabels: Record<PhaseKind, string> = {
  factor_screening: '因子筛选',
  factor_combine: '因子合成',
  strategy_backtest: '策略回测',
  holdout_audit: '样本外验收',
};
export const miningArenaStatusLabels: Record<MiningArenaStatus, string> = {
  active: '启用中',
  archived: '已归档',
};
export const miningArenaFactorStatusLabels: Record<MiningArenaFactorStatus, string> = {
  accepted: '已采纳',
  rejected: '已淘汰',
};
export const miningArenaFactorOriginLabels: Record<MiningArenaFactorOrigin, string> = {
  llm: 'LLM 挖掘',
  gru: 'GRU 挖掘',
  gp: 'GP 演化',
  import: '批量导入',
};
export const qualityFailureLabels: Record<QualityFailure, string> = {
  low_coverage: '覆盖率过低',
  insufficient_periods: 'IC 期数不足',
  high_execution_friction: '涨停受阻过高',
  weak_rank_ic: 'RankIC 过弱',
  low_rank_ic_ir: 'RankIC IR 过低',
  low_rank_ic_t_stat: 'RankIC 显著性不足',
  poor_monotonicity: '分组单调性不足',
  low_portfolio_ir: '组合 IR 过低',
  low_fitness: 'Fitness 过低',
  low_turnover_margin: '单位换手收益过低',
  high_turnover: '双边换手过高',
  low_rank_autocorr: '1 日秩自相关过低',
  unstable_periods: '分年稳定性不足',
  single_period_concentration: '单年收益过度集中',
  unstable_months: '正超额月份占比不足',
  single_month_concentration: '单月收益过度集中',
  style_exposure: '风格暴露不符合限制',
};
// GP stores the verdict directly, GRU nests it under quality_gate.
export function qualityDiagnostics(raw: string): string[] {
  try {
    const data = JSON.parse(raw);
    const gate = data?.quality_gate ?? data;
    if (!Array.isArray(gate?.failures)) return [];
    const messages: string[] = [];
    for (const failure of gate.failures) {
      if (typeof failure !== 'string' || !Object.hasOwn(qualityFailureLabels, failure)) continue;
      const reason = qualityFailureLabels[failure as QualityFailure];
      const ratio = failure === 'unstable_months' ? gate.positive_month_ratio
        : failure === 'single_month_concentration' ? gate.max_single_month_pnl_share : undefined;
      messages.push(Number.isFinite(ratio) ? `${reason}（${percent(ratio)}）` : reason);
    }
    return messages;
  } catch {
    return [];
  }
}

export const taskScopeLabels: Record<'mining_arena' | 'study' | 'global', string> = {
  mining_arena: '挖掘靶场',
  study: '研究课题',
  global: '全局',
};
export const size = 20;

export const waitReasons: Record<WaitReason, string> = {
  worker: '等待节点',
  memory: '等待内存',
  slot: '等待训练槽位',
  temporary_disk: '等待临时盘空间',
  provider: '等待模型额度',
  provider_response: '等待模型响应',
  backoff: '等待重试',
  unknown: '未知等待原因',
};
export const progressUnits: Record<string, string> = {
  轮: '轮',
  因子: '因子',
  切片: '切片',
  试验: '试验',
  折: '折',
  交易日: '交易日',
  天: '天',
  模型: '模型',
  rounds: '轮',
  factors: '因子',
  folds: '折',
  days: '天',
  generations: '代',
  代: '代',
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
  external_reclaim: '云端抢占或外部释放',
};
export type GruStage = 'gru_preparing' | 'gru_training' | 'gru_predicting' | 'gru_evaluating';
export const gruStages: Record<GruStage, string> = {
  gru_preparing: '准备特征',
  gru_training: '模型训练',
  gru_predicting: '样本外推理',
  gru_evaluating: '指标评估',
};
export type GpStage = 'gp_seeding' | 'gp_evolving' | 'gp_screening' | 'gp_finalizing';
export const gpStages: Record<GpStage, string> = {
  gp_seeding: '准备种群',
  gp_evolving: 'GP 演化',
  gp_screening: '验证与门控',
  gp_finalizing: '入库收尾',
};
export const seedPhases: Record<StudySeedRunPhase, string> = {
  queued: statuses.queued,
  curating: '全局治理',
  selecting: '扫描候选',
  evaluating: '样本段评测',
  completed: statuses.completed,
  cancelled: statuses.cancelled,
  failed: statuses.failed,
};
export const arenaImportPhases: Record<string, string> = {
  screening: '准入筛查',
};
const words: Record<string, string> = {
  ...taskKinds,
  ...statuses,
  ...gruStages,
  ...gpStages,
  ...seedPhases,
  ...arenaImportPhases,
  ...reasons,
  ...waitReasons,
  ...progressUnits,
  ...qualityFailureLabels,
  delete: '释放',
  reclaimed: '外部回收',
  status: '状态变化',
  stage: '阶段变化',
  checkpoint: '保存进度',
  migration_reconcile: '迁移对账',
  llm_reconcile_discard_and_resume: '丢弃重跑',
  llm_reconcile_abort: '对账中止',
  task_stalled: '任务长时间无进展',
  resource_wait_prolonged: '任务持续等待计算资源',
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
  if (!key) return fallback;
  return words[key] ?? (/[一-鿿]/.test(key) && !/\bS\d+\b/i.test(key) ? key : fallback);
}
export function waitReasonLabel(reason?: string | null, fallback = '—') {
  if (!reason) return fallback;
  return Object.hasOwn(waitReasons, reason) ? waitReasons[reason as WaitReason] : waitReasons.unknown;
}
export const number = (n?: number | null) =>
  n == null ? '—' : n.toLocaleString('zh-CN', { maximumFractionDigits: 2 });
export const percent = (n?: number | null) => (n == null ? '—' : number(n * 100) + '%');
export const operation = () => Array.from(crypto.getRandomValues(new Uint32Array(4))).join('-');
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
        <AppLink className="text-button" key={id} href={'/tasks/' + id} stopPropagation>
          #{id}
        </AppLink>
      ))}
    </div>
  ) : (
    <>—</>
  );
}
function parseIds(raw?: string | null) {
  try {
    const list: unknown = JSON.parse(raw || '[]');
    return Array.isArray(list) ? list.filter(Number.isSafeInteger) : [];
  } catch {
    return [];
  }
}
export function Events({ id, refresh }: { id?: number; refresh: number }) {
  const [filter, setFilter] = useState('');
  const [stack, setStack] = useState<(number | undefined)[]>([undefined]);
  const page = stack.length - 1;
  const cursor = stack[page];
  const taskQuery = useQuery(
    useCallback(
      (signal: AbortSignal) => api.taskEvents(
        id ?? 0,
        { limit: size + 1, before_event_id: cursor, filter: filter || undefined },
        signal,
      ),
      [id, cursor, filter],
    ),
    { enabled: id !== undefined, refresh, interval: 10000 },
  );
  const autoscalerQuery = useQuery(
    useCallback(
      (signal: AbortSignal) => api.autoscalerEvents(
        { limit: size + 1, before_event_id: cursor, filter: filter || undefined },
        signal,
      ),
      [cursor, filter],
    ),
    { enabled: id === undefined, refresh, interval: 10000 },
  );
  const error = id !== undefined ? taskQuery.error : autoscalerQuery.error;
  const retry = id !== undefined ? taskQuery.retry : autoscalerQuery.retry;
  const taskItems: TaskEventDto[] | undefined = taskQuery.data?.items;
  const autoItems: AutoscalerEventDto[] | undefined = autoscalerQuery.data?.items;
  const rows = id !== undefined
    ? taskItems?.slice(0, size).map((e) => [
        dateLabel(e.created_at),
        e.event_kind === 'wait' && !e.wait_reason ? '结束等待' : label(e.event_kind, '任务更新'),
        [label(e.from_status, ''), label(e.to_status, '')].filter(Boolean).join(' → ') || '—',
        label(e.stage),
        waitReasonLabel(e.wait_reason),
      ])
    : autoItems?.slice(0, size).map((e) => [
        dateLabel(e.created_at),
        label(e.action, '调度判断'),
        label(e.reason),
        number(e.gap_core_secs),
        e.target_delta,
        <TaskLinks ids={parseIds(e.related_task_ids_json)} />,
      ]);
  const length = (id !== undefined ? taskItems?.length : autoItems?.length) ?? 0;
  const lastEventId = id !== undefined
    ? taskItems?.[size - 1]?.event_id
    : autoItems?.[size - 1]?.event_id;
  return (
    <>
      <div className="toolbar">
        <h2>{id ? '任务事件' : '决策历史'}</h2>
        <Filter
          name={id ? '事件' : '决策原因'}
          options={
            id
              ? {
                  ...statuses,
                  stage: '阶段变化',
                  wait: '等待变化',
                  checkpoint: '保存进度',
                  llm_reconcile_discard_and_resume: '丢弃重跑',
                  llm_reconcile_abort: '对账中止',
                }
              : reasons
          }
          value={filter}
          onChange={(s) => {
            setFilter(s);
            setStack([undefined]);
          }}
        />
      </div>
      <ErrorText message={error} retry={retry} />
      <Table
        heads={
          id
            ? ['时间', '事件', '状态变化', '阶段', '等待原因']
            : ['时间', '操作', '原因', '缺口（核秒）', '实例增减', '关联任务']
        }
        rows={rows}
        page={page}
        next={length > size}
        change={(p) => setStack(p < page ? stack.slice(0, -1) : lastEventId !== undefined ? [...stack, lastEventId] : stack)}
      />
    </>
  );
}
