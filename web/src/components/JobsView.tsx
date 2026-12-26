import { useCallback, useEffect, useId, useRef, useState } from 'react';
import type { ReactNode } from 'react';
import { api } from '../api/client';
import type { GpMiningRunRecord, Job, JobSortField, JobSortOrder, MarketDomain, ServiceStatus } from '../api/types';
import { statuses } from './taskLabels';
import { gpStages } from './ConsoleUI';
import GpRunDrawer from './GpRunDrawer';
import GruRunDrawer from './GruRunDrawer';
import NewGpRunModal from './NewGpRunModal';
import NewGruRunModal from './NewGruRunModal';
import { runTab } from './gru';
import JobDrawer from './JobDrawer';
import LlmProposalsCard from './LlmProposalsCard';
import NewJobModal from './NewJobModal';
import {
  Costs, DEFAULT_USD_TO_CNY, Empty, ErrorText, Icon, JobState, Pagination, ReasoningBadge, averageMoney,
  dateLabel, durationLabel, errorMessage, isJobRetrying, isUsd, moneyInCny, unitCostTone, useQuery,
} from './ui';
import { runStates } from './gru';
import type { Notify } from './ui';
import type { MiningKindFilter } from '../routes';

const kinds: Record<MiningKindFilter, string> = { all: '全部', llm: 'LLM 公式', gru: 'GRU 神经', gp: 'GP 演化' };

function gpTab(status: GpMiningRunRecord['status']): Filter {
  if (status === 'queued') return 'queued';
  if (status === 'completed' || status === 'failed' || status === 'cancelled') return 'ended';
  return 'running';
}
const pageSize = 50;
const filters = ['running', 'queued', 'ended'] as const;
type Filter = typeof filters[number];
const filterLabels: Record<Filter, string> = {
  running: statuses.running,
  queued: statuses.queued,
  ended: '已结束',
};

const columnSpecs = {
  status: { label: '状态', numeric: false, visible: true },
  average: { label: '单因子成本', title: '任务累计花费 ÷ 有效因子总数（美元按当前汇率折算人民币，点击排序）', numeric: true, visible: true, sort: 'unit_cost' as JobSortField },
  fitness: { label: 'Fitness成本', title: '任务累计花费 ÷ 有效因子 Fitness 总和（美元按当前汇率折算人民币，点击排序）', numeric: true, visible: true, sort: 'fitness_cost' as JobSortField },
  rounds: { label: '轮次 / 进度', numeric: true, visible: true },
  marginal: { label: '边际成本', title: '滑动窗口内单个有效因子的边际成本 / 上限（美元折算人民币）', numeric: true, visible: true },
  generated: { label: '总生成', numeric: true, visible: true },
  accepted: { label: '有效因子', numeric: true, visible: true },
  pass_rate: { label: '通过率', title: '有效因子数 ÷ 总生成因子数', numeric: true, visible: true },
  throughput: { label: '有效吞吐', title: '每小时产出的有效因子数（有效因子 ÷ 活跃小时数）', numeric: true, visible: true },
  rejected_syntax: { label: '语法错误', title: '语法解析与复杂度拦截', numeric: true, visible: false },
  hash_dup: { label: '哈希去重', title: '表达式 Hash 重复拦截', numeric: true, visible: false },
  quality_failed: { label: '质量拦截', title: '评测质量门控拦截', numeric: true, visible: true },
  too_correlated: { label: '相关去重', title: '截面相关性去重拦截', numeric: true, visible: true },
  cost: { label: '累计花费', title: '任务累计花费 / 总费用上限（美元折算人民币）', numeric: true, visible: true },
  model: { label: '模型', numeric: false, visible: false },
  duration: { label: '活跃时长', numeric: true, visible: false },
} satisfies Record<string, { label: string; title?: string; numeric: boolean; visible: boolean; sort?: JobSortField }>;
type Column = { key: keyof typeof columnSpecs; visible: boolean };
const defaults = (Object.keys(columnSpecs) as Column['key'][]).map((key) => ({
  key, visible: columnSpecs[key].visible,
}));
const storageKey = 'qsuite.jobs.columns.v5';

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
        const average = result.findIndex(({ key }) => key === 'average');
        if (average >= 0 && !result.some(({ key }) => key === 'fitness')) {
          result.splice(average + 1, 0, { key: 'fitness', visible: true });
        }
        return [...result, ...defaults.filter((column) => !result.some(({ key }) => key === column.key))];
      }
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

function renderCell(job: Job, key: Column['key'], usdToCny: string): ReactNode {
  switch (key) {
    case 'status': return <JobState job={job} />;
    case 'rounds': return <span className="mono">{job.total_rounds}</span>;
    case 'marginal': return <span title={`近 ${durationLabel(job.window_secs)} 边际成本 / 上限`}><Costs job={job} marginal usdToCny={usdToCny} /></span>;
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
    case 'cost': return <Costs job={job} usdToCny={usdToCny} />;
    case 'average':
    case 'fitness': {
      const amount = key === 'fitness' ? job.fitness_cost : job.total_cost;
      const count = key === 'fitness' ? 1 : job.total_accepted;
      if (!count || amount == null) return <span className="mono muted">—</span>;
      const tone = unitCostTone(amount, count, job.currency, usdToCny);
      const usd = isUsd(job.currency);
      const cny = moneyInCny(amount, job.currency, usdToCny, count);
      const orig = averageMoney(amount, count, job.currency);
      return (
        <div className="unit-cost-cell" title={usd ? `原价 ${orig} · 按 1 USD = ¥${usdToCny} 折算` : `${columnSpecs[key].label} ${cny}`}>
          <span className={`unit-cost-value mono ${tone}`}>{cny}</span>
          {usd && <span className="unit-cost-orig mono muted">{orig}</span>}
        </div>
      );
    }
    case 'model': return <span className="mono muted">{job.pricing_model}</span>;
    case 'duration': return <span className="mono muted">{job.status === 'queued' ? '—' : durationLabel(job.active_secs)}</span>;
  }
}

export default function JobsView({
  market,
  initialRangeId,
  initialKind = 'all',
  initialJobId,
  initialRunId,
  initialGpId,
  tab,
  onTabChange,
  onOpenRange,
  status,
  pending,
  openMaintenance,
  notify,
  refreshStatus,
}: {
  market: MarketDomain;
  initialRangeId?: number;
  initialKind?: MiningKindFilter;
  initialJobId?: number;
  initialRunId?: number;
  initialGpId?: number;
  tab: Filter;
  onTabChange: (tab: Filter) => void;
  onOpenRange: (arenaId: number) => void;
  status?: ServiceStatus;
  pending: number;
  openMaintenance: () => void;
  notify: Notify;
  refreshStatus: () => void;
}) {
  const filter = tab;
  const [kind, setKind] = useState<MiningKindFilter>(initialKind);
  const [rangeFilter, setRangeFilter] = useState<number | undefined>(initialRangeId);
  const [creatingGru, setCreatingGru] = useState(false);
  const [creatingGp, setCreatingGp] = useState(false);
  const [gruId, setGruId] = useState<number>();
  const [gruRangeId, setGruRangeId] = useState<number>();
  const [gpId, setGpId] = useState<number>();
  const [gpRangeId, setGpRangeId] = useState<number>();
  const [sort, setSort] = useState<JobSortField>('id');
  const [order, setOrder] = useState<JobSortOrder>('desc');
  const [page, setPage] = useState(0);
  const [revision, setRevision] = useState(0);
  const [columns, setColumns] = useState(savedColumns);
  const [selected, setSelected] = useState<Job>();
  const [creating, setCreating] = useState(false);
  const createdGruRef = useRef<number | null>(null);
  const [stopping, setStopping] = useState<ReadonlySet<number>>(new Set());
  const [retrying, setRetrying] = useState<ReadonlySet<number>>(new Set());
  const [actionError, setActionError] = useState<string>();
  const usdToCny = status?.usd_to_cny ?? DEFAULT_USD_TO_CNY;

  useEffect(() => { setRangeFilter(initialRangeId); setPage(0); }, [initialRangeId, market]);
  useEffect(() => {
    setKind(market !== 'cn_a' && initialKind === 'gp' ? 'all' : initialKind);
    setPage(0);
  }, [initialKind, market]);
  useEffect(() => { setPage(0); }, [tab]);

  const readRanges = useCallback(
    (signal: AbortSignal) => api.miningArenas({ market, limit: 200 }, signal),
    [market],
  );
  const rangesQuery = useQuery(readRanges, { refresh: revision });
  const allRanges = rangesQuery.data?.items.map((item) => item.arena) ?? [];
  const activeRanges = allRanges.filter((r) => r.status === 'active');
  const rangeMap = new Map(allRanges.map((r) => [r.id, r]));

  useEffect(() => {
    const controller = new AbortController();
    if (initialGpId && rangeFilter) {
      api.rangeGpRunDetail(rangeFilter, initialGpId, controller.signal).then((detail) => {
        if (controller.signal.aborted) return;
        setKind('all');
        onTabChange(gpTab(detail.run.status));
        setGpRangeId(detail.run.mining_arena_id);
        setGpId(detail.run.task_id);
      }).catch(() => { if (!controller.signal.aborted) notify('无法加载 GP 演化任务'); });
    } else if (initialRunId && rangeFilter) {
      api.rangeGruRunDetail(rangeFilter, initialRunId, controller.signal).then((detail) => {
        if (controller.signal.aborted) return;
        setKind('all');
        onTabChange(runTab(detail));
        setGruRangeId(detail.mining_arena_id ?? rangeFilter);
        setGruId(detail.id);
      }).catch(() => { if (!controller.signal.aborted) notify('无法加载 GRU 挖掘任务'); });
    } else if (initialJobId) {
      api.job(initialJobId, controller.signal).then((job) => {
        if (controller.signal.aborted) return;
        setKind('all');
        onTabChange(runTab(job));
        setSelected(job);
      }).catch(() => { if (!controller.signal.aborted) notify('无法加载挖掘任务'); });
    }
    return () => controller.abort();
  }, [initialJobId, initialRunId, initialGpId, rangeFilter]);

  const readRuns = useCallback(
    (signal: AbortSignal) => api.allRangeGruRuns({ market, mining_arena_id: rangeFilter }, signal),
    [market, rangeFilter],
  );
  const runs = useQuery(readRuns, { refresh: revision, interval: 3000, enabled: kind === 'all' || kind === 'gru' });
  const gru = kind === 'all' || kind === 'gru' ? runs.data ?? [] : [];

  const readGpRuns = useCallback(
    (signal: AbortSignal) => api.allGpRuns({ market, arena_id: rangeFilter, limit: 200 }, signal),
    [market, rangeFilter],
  );
  const gpEnabled = market === 'cn_a' && (kind === 'all' || kind === 'gp');
  const gpRunsQuery = useQuery(readGpRuns, { refresh: revision, interval: 3000, enabled: gpEnabled });
  const gpAll = gpEnabled ? gpRunsQuery.data ?? [] : [];

  useEffect(() => {
    const targetId = createdGruRef.current;
    if (targetId === null || !runs.data) return;
    const created = runs.data.find((item) => item.id === targetId);
    if (!created) return;
    createdGruRef.current = null;
    const actualTab = runTab(created);
    if (actualTab !== filter) {
      onTabChange(actualTab);
      setPage(0);
    }
  }, [runs.data, filter, onTabChange]);

  const matchingGru = gru.filter((run) => runTab(run) === filter);
  const matchingGp = gpAll.filter((run) => gpTab(run.status) === filter);
  const offset = page * pageSize;
  const gruPage = matchingGru.slice(offset, offset + pageSize);
  const gpOffset = Math.max(0, offset - matchingGru.length);
  const gpPage = matchingGp.slice(gpOffset, gpOffset + Math.max(0, pageSize - gruPage.length));
  const combinedNonLlm = matchingGru.length + matchingGp.length;
  const llmOffset = Math.max(0, offset - combinedNonLlm);
  const llmEnabled = kind === 'all' || kind === 'llm';
  const readJobs = useCallback(
    (signal: AbortSignal) => api.jobs(filter, pageSize + 1, llmOffset, signal, sort, order, rangeFilter, market),
    [filter, llmOffset, sort, order, rangeFilter, market],
  );
  const jobs = useQuery(readJobs, { refresh: revision, interval: 3000, enabled: llmEnabled });
  const llm = llmEnabled ? jobs.data ?? [] : [];
  const items = llm.slice(0, Math.max(0, pageSize - gruPage.length - gpPage.length));
  const compact = kind === 'gru' || kind === 'gp' || gruPage.length > 0 || gpPage.length > 0;
  const visible = compact ? defaults.filter((c) => ['status', 'rounds', 'accepted'].includes(c.key))
    : columns.filter((column) => column.visible);

  function changeColumns(next: Column[]) {
    setColumns(next);
    try { localStorage.setItem(storageKey, JSON.stringify(next)); } catch { return; }
  }

  function selectFilter(next: Filter) {
    createdGruRef.current = null;
    onTabChange(next);
    setPage(0);
  }

  function toggleCostSort(field: JobSortField) {
    setPage(0);
    if (sort !== field) {
      setSort(field);
      setOrder('asc');
    } else if (order === 'asc') {
      setOrder('desc');
    } else {
      setSort('id');
      setOrder('desc');
    }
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

  async function retryNow(id: number) {
    setRetrying((active) => new Set(active).add(id));
    setActionError(undefined);
    try {
      await api.retryJob(id);
      notify(`已触发任务 #${id} 立即重试`, 'green');
    } catch (error) {
      setActionError(`任务 #${id} · ${errorMessage(error)}`);
    } finally {
      setRetrying((active) => new Set([...active].filter((item) => item !== id)));
      refresh();
    }
  }

  const selectedRangeObj = rangeFilter != null ? rangeMap.get(rangeFilter) : undefined;

  const activeCnaRanges = activeRanges.filter((r) => r.market === 'cn_a');
  const availableKinds = (Object.keys(kinds) as MiningKindFilter[]).filter((key) => market === 'cn_a' || key !== 'gp');

  return (
    <section className="view" aria-label="挖掘任务">
      <div className="toolbar">
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 12, alignItems: 'center' }}>
          <div className="filter-list" role="group" aria-label="任务类型">
            {availableKinds.map((key) => (
              <button key={key} className={kind === key ? 'filter selected' : 'filter'} aria-pressed={kind === key}
                onClick={() => { setKind(key); setPage(0); }}>{kinds[key]}</button>
            ))}
          </div>
          <div className="filter-list" role="group" aria-label="任务状态">
            {filters.map((item) => (
              <button type="button" className={`filter ${filter === item ? 'selected' : ''}`}
                key={item} aria-pressed={filter === item} onClick={() => selectFilter(item)}>
                {filterLabels[item]}
              </button>
            ))}
          </div>
        </div>
        <div className="toolbar-actions">
          <select
            aria-label="筛选靶场"
            style={{ width: 170 }}
            value={rangeFilter ?? ''}
            onChange={(e) => { setRangeFilter(e.target.value ? Number(e.target.value) : undefined); setPage(0); }}
          >
            <option value="">全部靶场</option>
            {allRanges.map((r) => (
              <option key={r.id} value={r.id}>{r.name}</option>
            ))}
          </select>
          {pending > 0 && <button type="button" className="text-button amber icon-label" onClick={openMaintenance}>
            <span className="dot" aria-hidden="true" /><span><span className="mono">{pending}</span> 条报价变动待确认</span>
          </button>}
          {!compact && <Columns columns={columns} onChange={changeColumns} />}
          {market === 'cn_a' && (
            <button className="button" disabled={!activeCnaRanges.length} onClick={() => setCreatingGp(true)}>新建 GP 挖掘</button>
          )}
          <button className="button" disabled={!activeRanges.length} onClick={() => setCreatingGru(true)}>新建 GRU 挖掘</button>
          <button type="button" className="button primary" disabled={!activeRanges.length} onClick={() => setCreating(true)}>新建 LLM 挖掘</button>
        </div>
      </div>
      <ErrorText message={actionError} />
      {llmEnabled && <ErrorText message={jobs.error} retry={jobs.retry} />}
      {(kind === 'all' || kind === 'gru') && <ErrorText message={runs.error} retry={runs.retry} />}
      {gpEnabled && <ErrorText message={gpRunsQuery.error} retry={gpRunsQuery.retry} />}
      {llmEnabled && (
        <LlmProposalsCard
          arenaFilter={rangeFilter}
          revision={revision}
          onChanged={refresh}
          notify={notify}
        />
      )}
      <div className="surface table-scroll">
        <table className="data-table jobs-table" aria-label="任务列表">
          <thead><tr>
            <th scope="col">任务</th>
            <th scope="col">所属靶场</th>
            {visible.map(({ key }) => {
              const spec: { label: string; title?: string; numeric: boolean; visible: boolean; sort?: JobSortField } = columnSpecs[key];
              const sortable = spec.sort;
              const active = sortable && sort === sortable;
              const ariaSort = sortable ? (active ? (order === 'asc' ? 'ascending' : 'descending') : 'none') : undefined;
              return (
                <th key={key} scope="col" title={spec.title} aria-sort={ariaSort}
                  className={spec.numeric ? 'numeric' : undefined}>
                  {sortable ? (
                    <button type="button" className={`sort-header ${active ? 'active' : ''}`}
                      onClick={() => toggleCostSort(sortable)}>
                      <span>{spec.label}</span>
                      <span className="sort-indicator mono" aria-hidden="true">
                        {active ? (order === 'asc' ? '↑' : '↓') : '↕'}
                      </span>
                    </button>
                  ) : spec.label}
                </th>
              );
            })}
            <th scope="col" className="row-action numeric">操作</th>
          </tr></thead>
          <tbody>
            {gruPage.map((run) => {
              const r = run.mining_arena_id != null ? rangeMap.get(run.mining_arena_id) : undefined;
              return (
                <tr key={'gru-' + run.id} className="clickable-row" onClick={() => {
                  setGruRangeId(run.mining_arena_id ?? undefined);
                  setGruId(run.id);
                }}>
                  <td className="job-name">
                    <button className="job-title"><span className="factor-kind cyan mono">GRU</span>纯行情 GRU #{run.id}</button>
                    <time className="mono muted" dateTime={run.started_at}>{dateLabel(run.started_at)}</time>
                  </td>
                  <td onClick={(e) => e.stopPropagation()}>
                    {run.mining_arena_id != null ? (
                      <button type="button" className="text-button muted" onClick={() => onOpenRange(run.mining_arena_id!)}>
                        {r?.name ?? `靶场 #${run.mining_arena_id}`}
                      </button>
                    ) : '—'}
                  </td>
                  {visible.map(({ key }) => (
                    <td key={key} className={columnSpecs[key].numeric ? 'numeric mono' : undefined}>
                      {key === 'status' ? runStates[run.status] : key === 'rounds' ? run.trials_completed + ' / ' + run.trials_total
                        : <span className="green">{run.total_accepted}</span>}
                    </td>
                  ))}
                  <td className="row-action numeric"><button className="text-button muted">详情</button></td>
                </tr>
              );
            })}
            {gpPage.map((run) => {
              const stageLabel = run.stage && Object.hasOwn(gpStages, run.stage)
                ? gpStages[run.stage as keyof typeof gpStages]
                : statuses[run.status];
              return (
                <tr key={'gp-' + run.task_id} className="clickable-row" onClick={() => {
                  setGpRangeId(run.mining_arena_id);
                  setGpId(run.task_id);
                }}>
                  <td className="job-name">
                    <button className="job-title">
                      <span className="factor-kind purple mono">GP</span>
                      <span className="mono muted">#{run.task_id}</span>
                      <span className="job-title-text">{run.name || `GP 演化 #${run.task_id}`}</span>
                    </button>
                    <time className="mono muted" dateTime={run.created_at}>{dateLabel(run.created_at)}</time>
                  </td>
                  <td onClick={(e) => e.stopPropagation()}>
                    <button type="button" className="text-button muted" onClick={() => onOpenRange(run.mining_arena_id)}>
                      {run.mining_arena_name || rangeMap.get(run.mining_arena_id)?.name || `靶场 #${run.mining_arena_id}`}
                    </button>
                  </td>
                  {visible.map(({ key }) => (
                    <td key={key} className={columnSpecs[key].numeric ? 'numeric mono' : undefined}>
                      {key === 'status' ? `${statuses[run.status]}${run.status === 'running' ? ` · ${stageLabel}` : ''}`
                        : key === 'rounds' ? `${run.generations_completed} / ${run.generations_total}`
                          : <span className="green">{run.total_accepted}</span>}
                    </td>
                  ))}
                  <td className="row-action numeric"><button className="text-button muted">详情</button></td>
                </tr>
              );
            })}
            {!gruPage.length && !gpPage.length && !items.length && <tr><td colSpan={visible.length + 3}><Empty>
              {(llmEnabled && jobs.loading) || ((kind === 'all' || kind === 'gru') && runs.loading) || (gpEnabled && gpRunsQuery.loading) ? '正在加载任务…'
                : (llmEnabled && jobs.error) || ((kind === 'all' || kind === 'gru') && runs.error) || (gpEnabled && gpRunsQuery.error) ? '任务列表暂不可用' : '当前筛选下暂无挖掘任务'}
            </Empty></td></tr>}
            {items.map((job) => {
              const r = rangeMap.get(job.mining_arena_id);
              return (
                <tr key={job.id} className="clickable-row" onClick={() => setSelected(job)}>
                  <td className="job-name">
                    <button type="button" className="job-title" aria-label={`查看任务 #${job.id} ${job.title}`}
                      onClick={(event) => { event.stopPropagation(); setSelected(job); }}>
                      <span className="factor-kind blue mono">LLM</span>
                      <span className="mono muted">#{job.id}</span>
                      <span className="job-title-text">{job.title}</span>
                      <ReasoningBadge effort={job.reasoning_effort} />
                    </button>
                    <div className="mono muted">
                      <a className="text-button" href={'/tasks/' + job.id} onClick={(e) => e.stopPropagation()}>任务详情</a> ·{' '}
                      {job.title.trim() !== job.pricing_model.trim() && <>{job.pricing_model} · </>}
                      <time dateTime={job.created_at} title={job.created_at}>{dateLabel(job.created_at)}</time>
                      {job.active_secs > 0 && <> · {durationLabel(job.active_secs)}</>}
                      {job.status === 'running' && !!job.active_workers?.length && <> · {job.active_workers.join(', ')}</>}
                    </div>
                  </td>
                  <td onClick={(e) => e.stopPropagation()}>
                    <button type="button" className="text-button muted" onClick={() => onOpenRange(job.mining_arena_id)}>
                      {r?.name ?? `靶场 #${job.mining_arena_id}`}
                    </button>
                  </td>
                  {visible.map(({ key }) => <td key={key} className={columnSpecs[key].numeric ? 'numeric' : undefined}>{renderCell(job, key, usdToCny)}</td>)}
                  <td className="row-action numeric" onClick={(event) => event.stopPropagation()}>
                    {job.status === 'queued' || job.status === 'running' ? (
                      <span className="inline-actions">
                        {isJobRetrying(job) && (
                          <>
                            <button className="text-button amber" type="button" onClick={() => void retryNow(job.id)}
                              disabled={retrying.has(job.id)}>
                              {retrying.has(job.id) ? '重试中…' : '立即重试'}
                            </button>
                            <span className="muted"> · </span>
                          </>
                        )}
                        <button className="text-button red" type="button" onClick={() => void stop(job.id)}
                          disabled={stopping.has(job.id) || job.stop_reason !== null}>
                          {stopping.has(job.id) || job.stop_reason !== null ? '停止中…' : '停止'}
                        </button>
                      </span>
                    ) : (
                      <button className="text-button muted" type="button" onClick={() => setSelected(job)}>详情</button>
                    )}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <Pagination page={page} hasNext={combinedNonLlm > offset + pageSize || llm.length > items.length} onChange={setPage} />
      {gpId !== undefined && gpRangeId !== undefined && (
        <GpRunDrawer
          id={gpId}
          arenaId={gpRangeId}
          notify={notify}
          onClose={() => { setGpId(undefined); setGpRangeId(undefined); }}
          onChanged={refresh}
        />
      )}
      {creatingGp && (
        <NewGpRunModal
          range={selectedRangeObj?.status === 'active' && selectedRangeObj.market === 'cn_a' ? selectedRangeObj : undefined}
          ranges={activeCnaRanges}
          onClose={() => setCreatingGp(false)}
          onCreated={(run) => {
            setCreatingGp(false);
            setKind('gp');
            selectFilter(gpTab(run.status));
            setGpRangeId(run.mining_arena_id);
            setGpId(run.task_id);
            refresh();
          }}
        />
      )}
      {gruId !== undefined && gruRangeId !== undefined && (
        <GruRunDrawer
          id={gruId}
          arenaId={gruRangeId}
          canEdit={false}
          notify={notify}
          onClose={() => { setGruId(undefined); setGruRangeId(undefined); }}
          onChanged={refresh}
        />
      )}
      {creatingGru && (
        <NewGruRunModal
          range={selectedRangeObj?.status === 'active' ? selectedRangeObj : undefined}
          ranges={activeRanges}
          onClose={() => setCreatingGru(false)}
          onCreated={(run) => {
            setCreatingGru(false);
            setKind('gru');
            selectFilter(runTab(run));
            createdGruRef.current = run.id;
            setGruRangeId(run.mining_arena_id ?? undefined);
            setGruId(run.id);
            refresh();
          }}
        />
      )}
      {selected && <JobDrawer key={selected.id} initialJob={selected} usdToCny={usdToCny} notify={notify} onChanged={refresh} onClose={() => setSelected(undefined)} />}
      {creating && (
        <NewJobModal
          range={selectedRangeObj?.status === 'active' ? selectedRangeObj : undefined}
          ranges={activeRanges}
          usdToCny={usdToCny}
          onClose={() => setCreating(false)}
          onCreated={(job) => {
            setCreating(false);
            setKind('llm');
            selectFilter(runTab(job));
            refresh();
            notify(`已提交 LLM 挖掘任务 #${job.id}`);
          }}
        />
      )}
    </section>
  );
}
