import { useCallback, useEffect, useId, useRef, useState } from 'react';
import type { ReactNode } from 'react';
import { api } from '../api/client';
import type { Job, ServiceStatus } from '../api/types';
import JobDrawer from './JobDrawer';
import NewJobModal from './NewJobModal';
import {
  Costs, Empty, ErrorText, Icon, JobState, Pagination, averageMoney, durationLabel,
  errorMessage, jobStatusLabels, useQuery,
} from './ui';
import type { Notify } from './ui';

const pageSize = 50;
const filters = ['all', 'running', 'queued', 'completed', 'cancelled', 'failed'] as const;
type Filter = typeof filters[number];

const columnSpecs = {
  status: { label: '状态', numeric: false, visible: true },
  rounds: { label: '轮次', numeric: true, visible: true },
  marginal: { label: '边际成本', title: '滑动窗口内单个有效因子的边际成本 / 上限', numeric: true, visible: true },
  generated: { label: '总生成', numeric: true, visible: true },
  accepted: { label: '有效因子', numeric: true, visible: true },
  pass_rate: { label: '通过率', title: '有效因子数 ÷ 总生成因子数', numeric: true, visible: true },
  throughput: { label: '吞吐', title: '每小时产出的有效因子数（有效因子 ÷ 活跃小时数）', numeric: true, visible: true },
  rejected_syntax: { label: '语法错误', title: '语法解析与复杂度拦截', numeric: true, visible: false },
  hash_dup: { label: '哈希去重', title: '表达式 Hash 重复拦截', numeric: true, visible: false },
  quality_failed: { label: '质量拦截', title: '评测质量门控拦截', numeric: true, visible: true },
  too_correlated: { label: '相关去重', title: '截面相关性去重拦截', numeric: true, visible: true },
  cost: { label: '累计花费', title: '任务累计花费 / 总费用上限', numeric: true, visible: true },
  average: { label: '单因子成本', title: '任务累计花费 ÷ 有效因子总数', numeric: true, visible: true },
  model: { label: '模型', numeric: false, visible: false },
  duration: { label: '活跃时长', numeric: true, visible: false },
} satisfies Record<string, { label: string; title?: string; numeric: boolean; visible: boolean }>;
type Column = { key: keyof typeof columnSpecs; visible: boolean };
const defaults = (Object.keys(columnSpecs) as Column['key'][]).map((key) => ({
  key, visible: columnSpecs[key].visible,
}));
const storageKey = 'qsuite.jobs.columns.v4';

function savedColumns(): Column[] {
  try {
    const raw = localStorage.getItem(storageKey);
    if (raw) {
      const stored: unknown = JSON.parse(raw);
      if (Array.isArray(stored)) {
        const result: Column[] = [];
        for (const item of stored) {
          if (item && Object.hasOwn(columnSpecs, item.key) &&
              typeof item.visible === 'boolean' && !result.some((column) => column.key === item.key)) {
            result.push({ key: item.key, visible: item.visible });
          }
        }
        return [...result, ...defaults.filter((column) => !result.some(({ key }) => key === column.key))];
      }
    }
    const legacyRaw = localStorage.getItem('qsuite.jobs.columns.v3') ?? localStorage.getItem('qsuite.jobs.columns.v2');
    const legacy: unknown = JSON.parse(legacyRaw ?? 'null');
    if (Array.isArray(legacy)) {
      const vis = new Map<string, boolean>();
      for (const item of legacy) {
        if (item && typeof item.key === 'string' && typeof item.visible === 'boolean') vis.set(item.key, item.visible);
      }
      return defaults.map((col) => ({ key: col.key, visible: vis.get(col.key) ?? col.visible }));
    }
    return defaults;
  } catch {
    return defaults;
  }
}

function Columns({ columns, onChange }: { columns: Column[]; onChange: (columns: Column[]) => void }) {
  const [open, setOpen] = useState(false);
  const root = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);
  const id = useId();

  useEffect(() => {
    if (!open) return;
    function dismiss(event: PointerEvent) {
      if (event.target instanceof Node && !root.current?.contains(event.target)) setOpen(false);
    }
    function escape(event: KeyboardEvent) {
      if (event.key === 'Escape') {
        setOpen(false);
        button.current?.focus();
      }
    }
    document.addEventListener('pointerdown', dismiss);
    document.addEventListener('keydown', escape);
    return () => {
      document.removeEventListener('pointerdown', dismiss);
      document.removeEventListener('keydown', escape);
    };
  }, [open]);

  function move(from: number, to: number) {
    if (from < 0 || to < 0 || to >= columns.length || from === to) return;
    const order = [...columns];
    const [column] = order.splice(from, 1);
    order.splice(to, 0, column);
    onChange(order);
  }

  return (
    <div className="columns-control" ref={root}>
      <button type="button" className="button muted icon-label" ref={button} aria-expanded={open}
        aria-controls={id} onClick={() => setOpen(!open)}><Icon name="columns" />列设置</button>
      {open && (
        <div id={id} className="columns-popover">
          <div className="columns-header"><strong>自定义显示列与顺序</strong>
            <button type="button" className="text-button muted" onClick={() => onChange(defaults)}>重置</button>
          </div>
          <div className="columns-list">
            <label className="column-item"><input type="checkbox" checked disabled />任务</label>
            {columns.map(({ key, visible }, index) => {
              const label = columnSpecs[key].label;
              return (
                <div className="column-item draggable" key={key} draggable
                  onDragStart={(event) => {
                    event.dataTransfer.effectAllowed = 'move';
                    event.dataTransfer.setData('text/plain', key);
                  }}
                  onDragOver={(event) => { event.preventDefault(); event.dataTransfer.dropEffect = 'move'; }}
                  onDrop={(event) => {
                    event.preventDefault();
                    const dragged = event.dataTransfer.getData('text/plain');
                    move(columns.findIndex((column) => column.key === dragged), index);
                  }}>
                  <label className={visible ? '' : 'muted'}>
                    <span className="muted"><Icon name="grip" /></span>
                    <input type="checkbox" checked={visible}
                      onChange={(event) => onChange(columns.map((column) =>
                        column.key === key ? { ...column, visible: event.target.checked } : column))} />
                    {label}
                  </label>
                  <div className="reorder-buttons">
                    <button type="button" className="icon-button" disabled={index === 0}
                      aria-label={`上移 ${label}`} onClick={() => move(index, index - 1)}><Icon name="up" /></button>
                    <button type="button" className="icon-button" disabled={index === columns.length - 1}
                      aria-label={`下移 ${label}`} onClick={() => move(index, index + 1)}><Icon name="down" /></button>
                  </div>
                </div>
              );
            })}
          </div>
          <div className="columns-hint muted">支持拖拽或点击箭头调整顺序</div>
        </div>
      )}
    </div>
  );
}

function renderCell(job: Job, key: Column['key']): ReactNode {
  switch (key) {
    case 'status': return <JobState job={job} />;
    case 'rounds': return <span className="mono">{job.total_rounds}</span>;
    case 'marginal': return <span title={`近 ${durationLabel(job.window_secs)} 边际成本 / 上限`}><Costs job={job} marginal /></span>;
    case 'generated': return <span className="mono">{job.total_generated}</span>;
    case 'accepted': return (
      <span className={`mono ${job.total_accepted ? 'green' : 'muted'}`}
        title={`总生成 ${job.total_generated} · 有效 ${job.total_accepted} · 语法错误 ${job.total_rejected_syntax} · 哈希去重 ${job.total_hash_dup} · 质量拦截 ${job.total_quality_failed} · 相关去重 ${job.total_too_correlated}`}>
        +{job.total_accepted}
      </span>
    );
    case 'pass_rate': {
      if (!job.total_generated) return <span className="mono muted">—</span>;
      const rate = (job.total_accepted / job.total_generated) * 100;
      return (
        <span className={`mono ${job.total_accepted ? '' : 'muted'}`}
          title={`${job.total_accepted} / ${job.total_generated}`}>
          {rate.toFixed(1)}%
        </span>
      );
    }
    case 'throughput': {
      if (job.active_secs <= 0) return <span className="mono muted">—</span>;
      const perHour = (job.total_accepted * 3600) / job.active_secs;
      return (
        <span className={`mono ${job.total_accepted ? '' : 'muted'}`}
          title={`有效因子 ${job.total_accepted} 个 · 活跃时长 ${durationLabel(job.active_secs)}`}>
          {perHour.toFixed(1)}/h
        </span>
      );
    }
    case 'quality_failed': return <span className="mono muted">{job.total_quality_failed}</span>;
    case 'too_correlated': return <span className="mono muted">{job.total_too_correlated}</span>;
    case 'hash_dup': return <span className="mono muted">{job.total_hash_dup}</span>;
    case 'rejected_syntax': return <span className="mono muted">{job.total_rejected_syntax}</span>;
    case 'cost': return <Costs job={job} />;
    case 'average': return <span className="mono muted">{job.total_accepted ? averageMoney(job.total_cost, job.total_accepted, job.currency) : '—'}</span>;
    case 'model': return <span className="mono muted">{job.pricing_model}</span>;
    case 'duration': return <span className="mono muted">{job.status === 'queued' ? '—' : durationLabel(job.active_secs)}</span>;
  }
}

export default function JobsView({ status, pending, openMaintenance, notify, refreshStatus }: {
  status?: ServiceStatus;
  pending: number;
  openMaintenance: () => void;
  notify: Notify;
  refreshStatus: () => void;
}) {
  const [filter, setFilter] = useState<Filter>('all');
  const [page, setPage] = useState(0);
  const [revision, setRevision] = useState(0);
  const [columns, setColumns] = useState(savedColumns);
  const [selected, setSelected] = useState<Job>();
  const [creating, setCreating] = useState(false);
  const [stopping, setStopping] = useState<ReadonlySet<number>>(new Set());
  const [actionError, setActionError] = useState<string>();
  const readJobs = useCallback((signal: AbortSignal) =>
    api.jobs(filter === 'all' ? undefined : filter, pageSize + 1, page * pageSize, signal), [filter, page]);
  const jobs = useQuery(readJobs, { refresh: revision, interval: 3000 });
  const items = jobs.data?.slice(0, pageSize) ?? [];
  const visible = columns.filter((column) => column.visible);
  const counts = status?.job_counts;

  function changeColumns(next: Column[]) {
    setColumns(next);
    try { localStorage.setItem(storageKey, JSON.stringify(next)); } catch { return; }
  }

  function selectFilter(next: Filter) {
    setFilter(next);
    setPage(0);
  }

  function refresh() {
    setRevision((value) => value + 1);
    refreshStatus();
  }

  async function stop(id: number) {
    setStopping((active) => new Set(active).add(id));
    setActionError(undefined);
    try {
      const job = await api.cancelJob(id);
      notify(job.status === 'cancelled' ? `已停止任务 #${id}` : `已请求停止任务 #${id}`, 'red');
    } catch (error) {
      setActionError(`任务 #${id} · ${errorMessage(error)}`);
    } finally {
      setStopping((active) => new Set([...active].filter((item) => item !== id)));
      refresh();
    }
  }

  function count(item: Filter) {
    if (!counts) return null;
    if (item !== 'all') return counts[item];
    return Object.values(counts).reduce((sum, number) => sum + number, 0);
  }

  return (
    <section className="view" aria-label="挖掘任务">
      <div className="toolbar">
        <div className="filter-list" role="group" aria-label="任务状态">
          {filters.map((item) => (
            <button type="button" className={`filter ${filter === item ? 'selected' : ''}`}
              key={item} aria-pressed={filter === item} onClick={() => selectFilter(item)}>
              {item === 'all' ? '全部' : jobStatusLabels[item]}
              {counts && <span className="mono">{count(item)}</span>}
            </button>
          ))}
        </div>
        <div className="toolbar-actions">
          {pending > 0 && <button type="button" className="text-button amber icon-label" onClick={openMaintenance}>
            <span className="dot" aria-hidden="true" /><span><span className="mono">{pending}</span> 条报价变动待确认</span>
          </button>}
          <Columns columns={columns} onChange={changeColumns} />
          <button type="button" className="button primary" onClick={() => setCreating(true)}>+ 新建任务</button>
        </div>
      </div>
      <ErrorText message={actionError} />
      <ErrorText message={jobs.error && `任务列表 · ${jobs.error}`} retry={jobs.retry} />
      <div className="surface table-scroll">
        <table className="data-table jobs-table" aria-label="任务列表">
          <thead><tr>
            <th scope="col">任务</th>
            {visible.map(({ key }) => {
              const spec: { label: string; title?: string; numeric: boolean; visible: boolean } = columnSpecs[key];
              return (
                <th key={key} scope="col" title={spec.title} className={spec.numeric ? 'numeric' : undefined}>
                  {spec.label}
                </th>
              );
            })}
            <th scope="col" className="row-action numeric">操作</th>
          </tr></thead>
          <tbody>
            {!items.length && <tr><td colSpan={visible.length + 2}><Empty>
              {jobs.loading ? '正在加载任务…' : jobs.error ? '任务列表暂不可用' : '暂无任务'}
            </Empty></td></tr>}
            {items.map((job) => (
              <tr key={job.id} className="clickable-row" onClick={() => setSelected(job)}>
                <td className="job-name">
                  <button type="button" className="job-title" aria-label={`查看任务 #${job.id} ${job.title}`}
                    onClick={(event) => { event.stopPropagation(); setSelected(job); }}>
                    <span className="mono muted">#{job.id}</span><span>{job.title}</span>
                  </button>
                  <div className="mono muted">{job.pricing_model}</div>
                </td>
                {visible.map(({ key }) => <td key={key} className={columnSpecs[key].numeric ? 'numeric' : undefined}>{renderCell(job, key)}</td>)}
                <td className="row-action numeric" onClick={(event) => event.stopPropagation()}>
                  {job.status === 'queued' || job.status === 'running' ? (
                    <button className="text-button red" type="button" onClick={() => void stop(job.id)}
                      disabled={stopping.has(job.id) || job.stop_reason !== null}>
                      {stopping.has(job.id) || job.stop_reason !== null ? '停止中…' : '停止'}
                    </button>
                  ) : (
                    <button className="text-button muted" type="button" onClick={() => setSelected(job)}>详情</button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <Pagination page={page} hasNext={(jobs.data?.length ?? 0) > pageSize} onChange={setPage} />
      {selected && <JobDrawer key={selected.id} initialJob={selected} onClose={() => setSelected(undefined)} />}
      {creating && <NewJobModal onClose={() => setCreating(false)} onCreated={(job) => {
        setCreating(false);
        selectFilter('all');
        refresh();
        notify(`已提交任务 #${job.id}`);
      }} />}
    </section>
  );
}
