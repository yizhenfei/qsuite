import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { SystemAlertDto, TaskAction, TaskViewDto } from '../api/types';
import { AppLink } from './AppLink';
import { Dialog, ErrorText, dateLabel, money, useQuery } from './ui';
import {
  Events,
  Filter,
  Stats,
  Table,
  label,
  number,
  operation,
  size,
  statuses,
  taskKinds,
  taskScopeLabels,
  useCommand,
  waitReasonLabel,
} from './ConsoleUI';

const priorities: Record<number, string> = { 4: '高', 2: '普通', 1: '低' };
const timingNote = '总耗时从提交开始计算，包含排队。等待时长从本次进入该等待状态开始计算。';

function elapsed(start: string | null, end: number) {
  if (!start) return null;
  const ms = end - Date.parse(start);
  if (!Number.isFinite(ms)) return null;
  return duration(Math.max(0, Math.floor(ms / 1000)));
}

function duration(seconds: number) {
  if (seconds < 60) return `${seconds}秒`;
  const minutes = Math.floor(seconds / 60);
  const hours = Math.floor(minutes / 60);
  const prefix = hours ? `${hours}小时${String(minutes % 60).padStart(2, '0')}` : minutes;
  return `${prefix}分${String(seconds % 60).padStart(2, '0')}秒`;
}

function currentWait(t: TaskViewDto, now: number) {
  if (t.status !== 'running') return '—';
  if (!t.wait_reason) return <span className="green">执行中</span>;
  const duration = elapsed(t.wait_started_at, now);
  return (
    <span className="amber">
      {waitReasonLabel(t.wait_reason)}{duration && ` · ${duration}`}
    </span>
  );
}

function stats(t: TaskViewDto, now: number, remaining?: number) {
  const p = t.progress;
  const status = statuses[t.status];
  const stage = label(t.stage);
  // A PIT build with no missing evaluations can finish before reporting any counts.
  const initialOnly = t.kind === 'factor_set' && t.status === 'completed' && t.stage === '准备指纹' &&
    p.unit === '因子' && p.done === 0 && p.total === null;
  const terminal = t.status === 'completed' || t.status === 'failed' || t.status === 'cancelled';
  const end = t.finished_at != null ? Date.parse(t.finished_at) : terminal ? NaN : now;
  const hasTokens = t.llm_input_tokens !== undefined || t.llm_output_tokens !== undefined;
  const tokenTotal = hasTokens ? (t.llm_input_tokens ?? 0) + (t.llm_output_tokens ?? 0) : null;
  const cost = t.llm_cost ?? t.llm_cost_usd;
  return {
    状态: status,
    阶段: initialOnly || stage === status ? '—' : stage,
    进度: initialOnly ? '—' : number(p.done) + ' / ' + (p.total ? number(p.total) : '待定') + ' ' + label(p.unit, ''),
    等待原因: currentWait(t, now),
    总耗时: elapsed(t.created_at, end) ?? '—',
    ...(remaining ? { 预计剩余: '约' + duration(remaining) } : {}),
    累计核秒: number(t.total_core_secs),
    '模型 Token': tokenTotal === null ? '—' : number(tokenTotal),
    模型费用: cost === undefined ? '—' : money(cost, t.llm_currency ?? 'USD', 4),
  };
}

export function TaskSummary({ t, now }: { t: TaskViewDto; now: number }) {
  const resourceWait = t.status === 'running' && t.wait_reason &&
    ['memory', 'worker', 'slot', 'temporary_disk', 'provider'].includes(t.wait_reason);
  const secs = t.estimated_remaining_secs;
  const remaining = t.kind === 'factor_set' && t.progress.unit === '切片' && t.status === 'running' &&
    !t.wait_reason && secs != null && Number.isSafeInteger(secs) && secs > 0 ? secs : undefined;
  return (
    <>
      <Stats values={stats(t, now, remaining)} />
      {resourceWait && <div>已完成的进度会保留，资源可用后自动继续。</div>}
      <div className="muted">{timingNote}{remaining && '预计剩余时间按近期完整切片的实际耗时估算。'}</div>
    </>
  );
}

function scopeLink(t: TaskViewDto): { label: string; href: string } | null {
  if (t.scope_kind === 'mining_arena' && t.scope_id != null) {
    return {
      label: t.scope_name ?? `靶场 #${t.scope_id}`,
      href: `/factor-library/arenas/${t.scope_id}/overview`,
    };
  }
  if (t.scope_kind === 'study' && t.scope_id != null) {
    return {
      label: t.scope_name ?? `课题 #${t.scope_id}`,
      href: `/studies/${t.scope_id}`,
    };
  }
  return null;
}

type Open = (id?: number) => void;
type OpenRoute = (href: string) => void;
function Detail({ t, now, open, onOpenRoute, command }: {
  t: TaskViewDto;
  now: number;
  open: Open;
  onOpenRoute?: OpenRoute;
  command: ReturnType<typeof useCommand>;
}) {
  const [op] = useState(operation);
  function act(action: TaskAction) {
    if (action === 'cancel' && !confirm('确认取消任务 #' + t.task_id + '？')) return;
    void command.run(async () => {
      const result = await api.taskCommand(t.task_id, action, {
        expected_state_version: t.state_version,
        op_id: action === 'retry' ? op : undefined,
      });
      if (result.task_id !== t.task_id) open(result.task_id);
    });
  }
  function setPriority(priority: number) {
    void command.run(async () => {
      const result = await api.updateTaskPriority(t.task_id, {
        expected_state_version: t.state_version,
        priority,
      });
      if (result.task_id !== t.task_id) open(result.task_id);
    });
  }
  const scope = scopeLink(t);
  const href = t.ui_route || null;
  return (
    <>
      <TaskSummary t={t} now={now} />
      {t.status === 'failed' && t.error_message && <ErrorText message={t.error_message} />}
      <div className="toolbar-actions">
        <span>提交于 {dateLabel(t.created_at)}</span>
        {scope && (
          <span className="muted">
            {taskScopeLabels[t.scope_kind]}：
            <a className="text-button" href={scope.href} onClick={(e) => {
              if (!onOpenRoute) return;
              e.preventDefault();
              onOpenRoute(scope.href);
            }}>{scope.label}</a>
          </span>
        )}
        {href && (
          <AppLink className="text-button" href={href}>
            查看{taskKinds[t.kind]}详情
          </AppLink>
        )}
      </div>
      <div className="toolbar-actions">
        优先级
        {t.allowed_actions.includes('cancel') ? (
          <select
            aria-label="调整优先级"
            value={t.priority}
            disabled={command.busy}
            onChange={(e) => setPriority(Number(e.target.value))}
          >
            {Object.entries(priorities).map(([v, l]) => (
              <option key={v} value={v}>
                {l}
              </option>
            ))}
          </select>
        ) : (
          priorities[t.priority]
        )}
        {t.allowed_actions.map((a) => (
          <button
            key={a}
            className={'button ' + (a === 'cancel' ? 'red' : '')}
            disabled={command.busy}
            onClick={() => act(a)}
          >
            {label(a)}
          </button>
        ))}
      </div>
      <Events id={t.task_id} refresh={command.revision} />
    </>
  );
}
function TaskDrawer({ id, now, open, onOpenRoute, command }: {
  id: number;
  now: number;
  open: Open;
  onOpenRoute?: OpenRoute;
  command: ReturnType<typeof useCommand>;
}) {
  const q = useQuery(
    useCallback((signal: AbortSignal) => api.task(id, signal), [id]),
    { refresh: command.revision, interval: 5000 },
  );
  return (
    <Dialog drawer title={'任务 #' + id + ' ' + (q.data?.title ?? '')} onClose={() => open()} busy={command.busy}>
      <div className="drawer-body view">
        <ErrorText message={q.error || command.error} retry={q.error ? q.retry : undefined} />
        {q.data && <Detail t={q.data} now={now} open={open} onOpenRoute={onOpenRoute} command={command} />}
      </div>
    </Dialog>
  );
}
function useFilters(initial: Record<string, string>) {
  const [filters, set] = useState(initial);
  const [page, change] = useState(0);
  const bind = (k: string) => ({
    value: filters[k],
    onChange: (v: string) => {
      change(0);
      set({ ...filters, [k]: v });
    },
  });
  const input = (key: string, title: string, numeric = false) => (
    <input
      type="search"
      aria-label={title}
      placeholder={title}
      value={filters[key]}
      onChange={(e) => bind(key).onChange(numeric ? e.target.value.replace(/^0+|\D/g, '') : e.target.value)}
    />
  );
  return { filters, page, change, bind, input };
}
export function TaskCenter({ id, open, onOpenRoute }: { id?: number; open: Open; onOpenRoute?: OpenRoute }) {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, []);
  const command = useCommand();
  const [showShortEvals, setShowShortEvals] = useState(false);
  const f = useFilters({ status: '', kind: '', study_id: '', mining_arena_id: '', priority: '', q: '' });
  const global = useQuery(
    useCallback((signal: AbortSignal) => api.tasks({ limit: 1 }, signal), []),
    { refresh: command.revision, interval: 10000 },
  );
  const settings = useQuery(api.siteSettings, { interval: 10000 });
  const alerts = useQuery(
    useCallback((signal: AbortSignal) => api.alerts({ status: 'active', limit: 1 }, signal), []),
    { interval: 10000 },
  );
  const { status, kind, study_id, mining_arena_id, priority, q: search } = f.filters;
  const q = useQuery(
    useCallback(
      (signal: AbortSignal) => api.tasks({
        status: status || undefined,
        kind: kind || undefined,
        study_id: study_id || undefined,
        mining_arena_id: mining_arena_id || undefined,
        priority: priority || undefined,
        q: search || undefined,
        offset: f.page * size,
        limit: size,
        include_short_factor_evals: showShortEvals ? 'true' : undefined,
      }, signal),
      [status, kind, study_id, mining_arena_id, priority, search, f.page, showShortEvals],
    ),
    { refresh: command.revision, interval: 5000 },
  );
  const c = global.data?.status_counts;
  const navigate: Open = (v) => {
    command.setError(undefined);
    open(v);
  };
  return (
    <section className="view">
      <div className="surface settings-card">
        <Stats
          values={{
            '活跃任务 / 上限':
              (c ? c.running + c.pausing + c.cancelling : '—') + ' / ' + (settings.data?.max_active_tasks ?? '—'),
            排队中: c?.queued ?? '—',
            后台告警: (
              <AppLink className="text-button" href="/alerts">
                {alerts.data ? (alerts.data.items.length ? '有未解决告警' : '暂无告警') : '—'}
              </AppLink>
            ),
          }}
        />
      </div>
      <div className="toolbar-actions">
        {f.input('q', '任务名称或编号')}
        <Filter name="类型" options={taskKinds} {...f.bind('kind')} />
        <Filter name="状态" options={statuses} {...f.bind('status')} />
        {f.input('mining_arena_id', '靶场编号', true)}
        {f.input('study_id', '课题编号', true)}
        <Filter name="优先级" options={priorities} {...f.bind('priority')} />
        <label className="muted" style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
          <input
            type="checkbox"
            checked={showShortEvals}
            onChange={(e) => {
              f.change(0);
              setShowShortEvals(e.target.checked);
            }}
          />
          显示已完成单因子评测
        </label>
        <span className="muted">共 {q.data?.total ?? '—'} 项</span>
      </div>
      <ErrorText message={q.error || global.error || settings.error || alerts.error} />
      <Table
        heads={[
          '任务',
          '归属',
          '类型',
          '优先级',
          '状态',
          '阶段',
          '进度',
          '等待原因',
          '总耗时',
          '累计核秒',
          '模型 Token',
          '模型费用',
        ]}
        rows={q.data?.items.map((t) => {
          const scope = scopeLink(t);
          return [
            <button className="text-button" onClick={() => navigate(t.task_id)}>
              #{t.task_id} {t.title}
            </button>,
            scope ? (
              <a className="text-button muted" href={scope.href} onClick={(e) => {
                if (!onOpenRoute) return;
                e.preventDefault();
                onOpenRoute(scope.href);
              }}>{scope.label}</a>
            ) : <span className="muted">全局</span>,
            taskKinds[t.kind],
            priorities[t.priority],
            ...Object.values(stats(t, now)),
          ];
        })}
        page={f.page}
        change={f.change}
        next={(f.page + 1) * size < (q.data?.total ?? 0)}
      />
      <div className="muted">{timingNote}</div>
      {id && <TaskDrawer key={id} id={id} now={now} open={navigate} onOpenRoute={onOpenRoute} command={command} />}
    </section>
  );
}
const targets: Record<SystemAlertDto['target_kind'], string> = {
  task: '任务',
  worker: '节点',
  autoscaler: '自动扩缩容',
};
const states: Record<SystemAlertDto['status'], string> = { active: '未解决', resolved: '已解决' };
export function Alerts() {
  const f = useFilters({ status: 'active', target_kind: '', target_id: '' });
  const { status, target_kind, target_id } = f.filters;
  const q = useQuery(
    useCallback(
      (signal: AbortSignal) => api.alerts({
        status: status || undefined,
        target_kind: target_kind || undefined,
        target_id: target_id || undefined,
        offset: f.page * size,
        limit: size + 1,
      }, signal),
      [status, target_kind, target_id, f.page],
    ),
    { interval: 10000 },
  );
  return (
    <section className="view">
      <div className="toolbar-actions">
        <Filter name="状态" options={states} {...f.bind('status')} />
        <Filter name="对象" options={targets} {...f.bind('target_kind')} />
        {f.input('target_id', '对象编号')}
      </div>
      <ErrorText message={q.error} retry={q.retry} />
      <Table
        heads={['告警', '对象', '状态', '出现次数', '首次出现', '最近出现', '解决时间']}
        page={f.page}
        change={f.change}
        next={(q.data?.items.length ?? 0) > size}
        rows={q.data?.items.slice(0, size).map((a) => [
          label(a.alert_reason, '运行异常'),
          <AppLink
            className="text-button"
            href={
              a.target_kind === 'autoscaler'
                ? '/autoscaler'
                : '/' + a.target_kind + 's/' + encodeURIComponent(a.target_id)
            }
          >
            {targets[a.target_kind]}
            {a.target_kind !== 'autoscaler' && ' #' + a.target_id}
          </AppLink>,
          states[a.status],
          a.occurrence_count,
          dateLabel(a.first_seen_at),
          dateLabel(a.last_seen_at),
          dateLabel(a.resolved_at),
        ])}
      />
    </section>
  );
}
