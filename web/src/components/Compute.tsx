import { useState } from 'react';
import { api, write } from '../api/client';
import type { AutoscalerSnapshot, WorkerNode } from '../api/types';
import { Dialog, ErrorText, dateLabel, durationLabel } from './ui';
import {
  Events,
  Filter,
  Stats,
  Table,
  TaskLinks,
  label,
  number,
  operation,
  percent,
  size,
  useCommand,
  useRead,
} from './ConsoleUI';

interface Node extends Omit<WorkerNode, 'state' | 'kind'> {
  session_id: string;
  state_version: number;
  state: string;
  kind: string;
  effective_threads: number;
  utilization: number | null;
  inflight_chunks: number;
  reserve_secs: number | null;
  memory_used_mb: number;
  memory_limit_mb: number;
  cache_hit_ratio: number | null;
  wait_reason: string | null;
}
interface Summary {
  node_count: number;
  nodes: Node[];
  connected_threads?: number;
  effective_threads: number;
  utilization: number | null;
  remaining_core_secs: number;
  eta_secs: number | null;
}
interface Metric {
  bucket_utc: string;
  coverage_ratio: number | null;
  utilization_weighted: number | null;
  cache_hit_ratio: number | null;
  remaining_core_secs_avg: number | null;
  memory_used_mb_peak: number;
  completed_core_secs: number;
  sample_secs: number;
  memory_wait_ms: number;
}
const states: Record<string, string> = {
  active: '就绪',
  ready: '就绪',
  draining: '排空中',
  starting: '启动中',
  offline: '离线',
};
const duration = (secs: number | null) => (secs == null ? '—' : durationLabel(Math.ceil(secs)));
function Metrics({ id }: { id: string }) {
  const [g, set] = useState('1m');
  const [page, change] = useState(0);
  const q = useRead<{ items: Metric[] }>(
    '/workers/' + encodeURIComponent(id) + '/metrics?granularity=' + g,
    0,
    60000,
  );
  const items = q.data?.items.slice().reverse();
  return (
    <>
      <div className="toolbar">
        <h2>运行趋势</h2>
        <select
          aria-label="采样粒度"
          value={g}
          onChange={(e) => {
            set(e.target.value);
            change(0);
          }}
        >
          <option value="1m">分钟 · 近一天</option>
          <option value="1h">小时 · 近七天</option>
        </select>
      </div>
      <ErrorText message={q.error} retry={q.retry} />
      <Table
        heads={[
          '本地时间',
          '利用率',
          '完成核秒 / 秒',
          '剩余核秒',
          '内存峰值 MB',
          '内存等待 ms',
          '缓存命中',
          '采样覆盖',
        ]}
        rows={items
          ?.slice(page * size, (page + 1) * size)
          .map((m) => [
            dateLabel(m.bucket_utc),
            percent(m.utilization_weighted),
            number(m.sample_secs ? m.completed_core_secs / m.sample_secs : null),
            number(m.remaining_core_secs_avg),
            number(m.memory_used_mb_peak),
            number(m.memory_wait_ms),
            percent(m.cache_hit_ratio),
            percent(m.coverage_ratio),
          ])}
        page={page}
        next={(items?.length ?? 0) > (page + 1) * size}
        change={change}
      />
    </>
  );
}
export function Cluster({ id, open }: { id?: string; open: (id?: string) => void }) {
  const command = useCommand();
  const q = useRead<Summary>('/workers?summary=true', command.revision, 5000);
  const cloud = useRead<AutoscalerSnapshot>('/autoscaler', command.revision, 5000);
  const [page, change] = useState(0);
  const [search, set] = useState('');
  const [role, select] = useState('');
  const s = q.data;
  const managed = (n: Node) =>
    n.kind !== 'local' &&
    cloud.data?.instances.find(
      (i) => i.worker_id === n.worker_id && i.session_id === n.session_id && i.worker_connected,
    );
  const roles: Record<string, string> = { local: '本机', fixed_remote: '固定远程', elastic_cloud: '弹性云' };
  const kind = (n: Node) =>
    n.kind === 'local' ? 'local' : managed(n) || n.kind === 'elastic_cloud' ? 'elastic_cloud' : 'fixed_remote';
  const rows = s?.nodes.filter(
    (n) =>
      (!role || role === kind(n)) && (n.name + ' ' + n.worker_id).toLowerCase().includes(search.toLowerCase()),
  );
  const node = s?.nodes.find((n) => String(n.worker_id) === id);
  function stats(n: Node) {
    return {
      角色: roles[kind(n)],
      状态: states[n.state.toLowerCase()] ?? '—',
      'GRU 算力': n.gru_backend ? (
        <span className="factor-kind cyan mono">{{ cpu: 'CPU', metal: 'Metal', cuda: 'CUDA' }[n.gru_backend]}</span>
      ) : '—',
      有效线程: n.effective_threads,
      利用率: percent(n.utilization),
      在途任务: <TaskLinks ids={n.active_task_ids} />,
      在途分块: n.inflight_chunks,
      储备窗口: duration(n.reserve_secs),
      '内存 MB': number(n.memory_used_mb) + ' / ' + number(n.memory_limit_mb),
      缓存命中: percent(n.cache_hit_ratio),
      等待原因: label(n.wait_reason),
    };
  }
  function act(n: Node, action: string) {
    if (
      action === 'release' &&
      !confirm('确认释放 ' + n.name + '？当前在途 ' + n.active_batches + ' 批，排空后释放。')
    )
      return;
    void command.run(async () => {
      await write('/workers/' + n.worker_id + '/' + action, 'POST', {
        session_id: n.session_id,
        expected_state_version: n.state_version,
        op_id: operation(),
      });
    });
  }
  return (
    <section className="view">
      <ErrorText message={q.error || cloud.error} />
      {s && (
        <div className="surface settings-card">
          <Stats
            values={{
              节点数: s.node_count,
              '可接单 / 已连接线程': s.effective_threads + ' / ' + (s.connected_threads ?? s.effective_threads),
              利用率: percent(s.utilization),
              剩余核秒: number(s.remaining_core_secs),
              预计消化时间: duration(s.eta_secs),
            }}
          />
        </div>
      )}
      <div className="toolbar-actions">
        <input
          type="search"
          placeholder="节点名称或编号"
          value={search}
          onChange={(e) => {
            set(e.target.value);
            change(0);
          }}
        />
        <Filter
          name="角色"
          options={roles}
          value={role}
          onChange={(v) => {
            select(v);
            change(0);
          }}
        />
      </div>
      <Table
        heads={[
          '节点',
          '角色',
          '状态',
          'GRU 算力',
          '有效线程',
          '利用率',
          '在途任务',
          '在途分块',
          '储备窗口',
          '内存 MB',
          '缓存命中',
          '等待原因',
        ]}
        rows={rows?.slice(page * size, (page + 1) * size).map((n) => [
          <button className="text-button" onClick={() => open(String(n.worker_id))}>
            {n.name} #{n.worker_id}
          </button>,
          ...Object.values(stats(n)),
        ])}
        page={page}
        next={(rows?.length ?? 0) > (page + 1) * size}
        change={change}
      />
      {id && (
        <Dialog
          drawer
          title={'节点 #' + id}
          busy={command.busy}
          onClose={() => {
            command.setError(undefined);
            open();
          }}
        >
          <div className="drawer-body view">
            <ErrorText message={command.error || q.error} />
            {node ? (
              <>
                <Stats
                  values={{
                    ...stats(node),
                    在途批次: node.active_batches,
                    连接时间: dateLabel(node.connected_at),
                  }}
                />
                <div className="toolbar-actions">
                  {['active', 'ready', 'draining'].includes(node.state.toLowerCase()) && (
                    <button
                      className="button"
                      disabled={command.busy}
                      onClick={() => act(node, node.state.toLowerCase() === 'draining' ? 'resume' : 'drain')}
                    >
                      {node.state.toLowerCase() === 'draining' ? '恢复接单' : '停止接单并排空'}
                    </button>
                  )}
                  {managed(node) && (
                    <button className="button red" disabled={command.busy} onClick={() => act(node, 'release')}>
                      释放实例
                    </button>
                  )}
                </div>
              </>
            ) : (
              s && '节点离线'
            )}
            <Metrics key={id} id={id} />
          </div>
        </Dialog>
      )}
    </section>
  );
}
const fields = [
  ['max_instances', '实例上限', 0, 16],
  ['scale_up_debounce_secs', '缺口持续阈值（秒）', 0, 86400],
  ['target_backlog_secs', '目标消化时间（秒）', 1, 86400],
  ['idle_shutdown_secs', '空闲释放阈值（秒）', 60, 86400],
  ['boot_estimate_secs', '启动估计（秒）', 0, 86400],
  ['boot_timeout_secs', '启动超时（秒）', 60, 1800],
  ['check_interval_secs', '检查间隔（秒）', 5, 300],
] as const;
function Instances({ data }: { data: AutoscalerSnapshot }) {
  const [page, change] = useState(0);
  const [search, set] = useState('');
  const items = data.instances.filter((i) => (i.name + ' ' + i.instance_id).includes(search));
  return (
    <>
      <input
        type="search"
        placeholder="实例名称或编号"
        value={search}
        onChange={(e) => {
          set(e.target.value);
          change(0);
        }}
      />
      <Table
        heads={['托管实例', '状态', '节点', '在途批次']}
        rows={items.slice(page * size, (page + 1) * size).map((i) => [
          i.name + ' · ' + i.instance_id,
          i.lifecycle === 'draining'
            ? '排空中'
            : i.worker_connected
              ? '就绪'
              : i.lifecycle === 'booting'
                ? '启动中'
                : '离线',
          i.worker_id != null ? (
            <a className="text-button" href={'/workers/' + i.worker_id}>
              #{i.worker_id}
            </a>
          ) : (
            '—'
          ),
          i.active_batches,
        ])}
        page={page}
        change={change}
        next={items.length > (page + 1) * size}
      />
    </>
  );
}
export function Autoscaler() {
  const command = useCommand();
  const q = useRead<AutoscalerSnapshot>('/autoscaler', command.revision, 5000);
  const s = q.data,
    d = s?.decision;
  const [preview, show] = useState<AutoscalerSnapshot>();
  const [saved, setSaved] = useState(false);
  const [editing, edit] = useState<AutoscalerSnapshot>();
  const base = editing ?? s;
  function release() {
    void command.run(
      async () => {
        const result = await api.releaseAllAutoscalerInstances({
          preview: !preview,
          op_id: preview?.release_summary?.op_id ?? operation(),
          expected_state_version: preview?.state_version,
        });
        if (!preview) {
          if (!result.release_summary) throw Error();
          show(result);
        } else {
          show(undefined);
          edit(undefined);
          q.update(() => result);
        }
      },
      () => show(undefined),
    );
  }
  return (
    <section className="view">
      <ErrorText message={q.error || command.error} />
      {s && d && (
        <section className="surface settings-card">
          <div className="panel-heading">
            <h2>当前判断</h2>
            <strong>
              {s.release_pending ? '正在释放实例' : !s.configured ? '未配置云服务' : label(d.reason, '等待评估')}
            </strong>
          </div>
          <Stats
            values={{
              待分配核秒: number(d.demand.unassigned),
              节点排队核秒: number(d.demand.worker_queued),
              在途核秒: number(d.demand.in_flight_remaining),
              预计新增核秒: number(d.demand.forecast_core_secs),
              '在线 / 启动中线程': d.online_threads + ' / ' + d.booting_threads,
              缺口核秒: number(d.gap_core_secs),
              缺口持续: duration(d.gap_duration_secs),
              目标窗口: d.target_backlog_secs + ' 秒',
              启动估计: duration(d.boot_estimate_secs),
              取数耗时: number(d.demand.data_fetch_ms) + ' ms',
              预计完工: duration(d.eta_secs),
              扩容后预计耗时: duration(d.projected_eta_secs),
              计划新增: d.requested_instances,
              目标实例: s.desired_instances,
            }}
          />
        </section>
      )}
      {base && (
        <form
          key={base.state_version}
          className="surface settings-card form-stack"
          onChange={() => {
            edit(base);
            setSaved(false);
          }}
          onSubmit={(e) => {
            e.preventDefault();
            const data = new FormData(e.currentTarget);
            void command.run(
              async () => {
                const result = await api.updateAutoscalerSettings({
                  ...Object.fromEntries(fields.map(([key]) => [key, Number(data.get(key))])),
                  enabled: data.has('enabled'),
                  allow_pay_as_you_go_fallback: data.has('fallback'),
                  expected_state_version: base.state_version,
                });
                q.update(() => result);
                edit(undefined);
                setSaved(true);
              },
              () => edit(undefined),
            );
          }}
        >
          <div className="panel-heading">
            <h2>扩缩容策略</h2>
            <button className="button primary" disabled={command.busy || !editing}>
              {saved ? '已保存' : '保存策略'}
            </button>
          </div>
          <div className="toolbar-actions">
            <label>
              <input type="checkbox" name="enabled" defaultChecked={base.settings.enabled} /> 自动扩容
            </label>
            <label>
              <input type="checkbox" name="fallback" defaultChecked={base.settings.allow_pay_as_you_go_fallback} />{' '}
              抢占式实例不足时允许按量付费实例
            </label>
          </div>
          <div className="field-grid two">
            {fields.map(([k, title, min, max]) => (
              <label key={k}>
                {title}
                <input required type="number" name={k} min={min} max={max} defaultValue={base.settings[k]} />
              </label>
            ))}
          </div>
        </form>
      )}
      {s && (
        <section className="surface settings-card">
          <div className="panel-heading">
            <h2>托管实例 · {s.instances.length}</h2>
            <button
              className="button red"
              disabled={command.busy || s.release_pending || !s.instances.length}
              onClick={release}
            >
              释放全部实例
            </button>
          </div>
          <Instances data={s} />
        </section>
      )}
      <Events refresh={command.revision} />
      {preview?.release_summary && (
        <Dialog title="确认释放全部托管实例" busy={command.busy} onClose={() => show(undefined)}>
          <div className="dialog-body view">
            将关闭自动扩容，避免立即重建。共 {preview.release_summary.instance_ids.length} 台实例，在途{' '}
            {preview.release_summary.active_batches} 批。
            <Instances data={preview} />
            <ErrorText message={command.error} />
            <button className="button red" disabled={command.busy} onClick={release}>
              关闭自动扩容并释放全部
            </button>
          </div>
        </Dialog>
      )}
    </section>
  );
}
