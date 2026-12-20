import { useState } from 'react';
import { write } from '../api/client';
import { Dialog, ErrorText, dateLabel, durationLabel, money } from './ui';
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
  useCommand,
  useRead,
} from './ConsoleUI';

const kinds = {
  mining: '挖掘',
  gru: '神经挖掘',
  curation: '治理',
  seed: '同步',
  factor_set: '建集',
  combine: '组合',
  backtest: '回测',
  factor_eval: '单因子评测',
};
const priorities: Record<number, string> = { 4: '高', 2: '普通', 1: '低' };
const pages = {
  mining: 'mining-jobs',
  curation: '',
  seed: 'mining-seeds',
  factor_set: 'combine-sets',
  gru: 'mining-jobs',
  combine: 'combine-jobs',
  backtest: 'backtest-runs',
  factor_eval: 'mining-factors',
};
interface Task {
  task_id: number;
  study_id: number | null;
  kind: keyof typeof kinds;
  title: string;
  status: keyof typeof statuses;
  stage: string;
  progress: { done: number; total: number | null; unit: string };
  wait_reason: string;
  priority: number;
  started_at: string | null;
  created_at: string;
  finished_at: string | null;
  state_version: number;
  allowed_actions: string[];
  error_message: string | null;
  total_core_secs: number;
  llm_input_tokens: number;
  llm_output_tokens: number;
  llm_cost_usd: string;
  llm_cost?: string;
  llm_currency?: string;
}
interface Page {
  items: Task[];
  total: number;
  status_counts: Record<string, number>;
}
function stats(t: Task) {
  const p = t.progress;
  const status = statuses[t.status];
  const stage = label(t.stage);
  return {
    状态: status,
    阶段: stage === status || (t.wait_reason && t.stage === '等待算力节点接入') ? '—' : stage,
    进度: number(p.done) + ' / ' + (p.total ? number(p.total) : '待定') + ' ' + label(p.unit, ''),
    等待原因: label(t.wait_reason),
    耗时: durationLabel(
      Math.max(
        0,
        Math.floor(
          ((t.finished_at ? Date.parse(t.finished_at) : Date.now()) - Date.parse(t.started_at || t.created_at)) /
            1000,
        ),
      ),
    ),
    累计核秒: number(t.total_core_secs),
    '模型 Token': number(t.llm_input_tokens + t.llm_output_tokens),
    模型费用: money(t.llm_cost ?? t.llm_cost_usd, t.llm_currency ?? 'USD', 4),
  };
}
type Open = (id?: number) => void;
function Detail({ t, open, command }: { t: Task; open: Open; command: ReturnType<typeof useCommand> }) {
  const path = '/tasks/' + t.task_id;
  const [op] = useState(operation);
  function act(action: string, priority?: number) {
    if (action === 'cancel' && !confirm('确认取消任务 #' + t.task_id + '？')) return;
    void command.run(async () => {
      const result = await write<Task>(path + '/' + action, priority ? 'PUT' : 'POST', {
        expected_state_version: t.state_version,
        priority,
        op_id: action === 'retry' ? op : undefined,
      });
      if (result.task_id !== t.task_id) open(result.task_id);
    });
  }
  const business = t.kind === 'curation'
    ? '/curation'
    : t.study_id
      ? '/studies/' + t.study_id + '/' + pages[t.kind]
      : null;
  const href = business
    ? business + (t.kind === 'gru' ? '?gru=' + t.task_id : t.kind === 'factor_eval' ? '' : '?task=' + t.task_id)
    : null;
  return (
    <>
      <Stats values={stats(t)} />
      {t.status === 'failed' && t.error_message && <ErrorText message={t.error_message} />}
      <div className="toolbar-actions">
        <span>提交于 {dateLabel(t.created_at)}</span>
        {href && (
          <a className="text-button" href={href}>
            查看{kinds[t.kind]}详情
          </a>
        )}
      </div>
      <div className="toolbar-actions">
        优先级
        {t.allowed_actions.includes('cancel') ? (
          <select
            aria-label="调整优先级"
            value={t.priority}
            disabled={command.busy}
            onChange={(e) => act('priority', Number(e.target.value))}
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
function TaskDrawer({ id, open, command }: { id: number; open: Open; command: ReturnType<typeof useCommand> }) {
  const q = useRead<Task>('/tasks/' + id, command.revision, 5000);
  return (
    <Dialog drawer title={'任务 #' + id + ' ' + (q.data?.title ?? '')} onClose={() => open()} busy={command.busy}>
      <div className="drawer-body view">
        <ErrorText message={q.error || command.error} retry={q.error ? q.retry : undefined} />
        {q.data && <Detail t={q.data} open={open} command={command} />}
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
  const params = new URLSearchParams(Object.entries(filters).filter(([, v]) => v !== ''));
  params.set('offset', String(page * size));
  params.set('limit', String(size + 1));
  return { page, change, params, bind, input };
}
export function TaskCenter({ id, open }: { id?: number; open: Open }) {
  const command = useCommand();
  const [showShortEvals, setShowShortEvals] = useState(false);
  const f = useFilters({ status: '', kind: '', study_id: '', priority: '', q: '' });
  const global = useRead<Page>('/tasks?limit=1', command.revision);
  const settings = useRead<{ max_active_tasks: number }>('/settings/site');
  const alerts = useRead<{ items: unknown[] }>('/alerts?status=active&limit=1');
  f.params.set('limit', String(size));
  if (showShortEvals) f.params.set('include_short_factor_evals', 'true');
  const q = useRead<Page>('/tasks?' + f.params, command.revision, 5000);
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
              <a className="text-button" href="/alerts">
                {alerts.data ? (alerts.data.items.length ? '有未解决告警' : '暂无告警') : '—'}
              </a>
            ),
          }}
        />
      </div>
      <div className="toolbar-actions">
        {f.input('q', '任务名称或编号')}
        <Filter name="类型" options={kinds} {...f.bind('kind')} />
        <Filter name="状态" options={statuses} {...f.bind('status')} />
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
          '类型',
          '优先级',
          '状态',
          '阶段',
          '进度',
          '等待原因',
          '耗时',
          '累计核秒',
          '模型 Token',
          '模型费用',
        ]}
        rows={q.data?.items.map((t) => [
          <button className="text-button" onClick={() => navigate(t.task_id)}>
            #{t.task_id} {t.title}
          </button>,
          kinds[t.kind],
          priorities[t.priority],
          ...Object.values(stats(t)),
        ])}
        page={f.page}
        change={f.change}
        next={(f.page + 1) * size < (q.data?.total ?? 0)}
      />
      {id && <TaskDrawer key={id} id={id} open={navigate} command={command} />}
    </section>
  );
}
const targets = { task: '任务', worker: '节点', autoscaler: '自动扩缩容' };
const states = { active: '未解决', resolved: '已解决' };
interface Alert {
  target_kind: keyof typeof targets;
  target_id: string;
  alert_reason: string;
  status: keyof typeof states;
  occurrence_count: number;
  first_seen_at: string;
  last_seen_at: string;
  resolved_at: string | null;
}
export function Alerts() {
  const f = useFilters({ status: 'active', target_kind: '', target_id: '' });
  const q = useRead<{ items: Alert[] }>('/alerts?' + f.params);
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
          <a
            className="text-button"
            href={
              a.target_kind === 'autoscaler'
                ? '/autoscaler'
                : '/' + a.target_kind + 's/' + encodeURIComponent(a.target_id)
            }
          >
            {targets[a.target_kind]}
            {a.target_kind !== 'autoscaler' && ' #' + a.target_id}
          </a>,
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
