import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { Cne5Progress } from '../api/cne5Screening';
import { Cne5Cells, Cne5Fields, Cne5Status } from './Cne5Screening';
import { cne5Columns, cne5Error, isCne5Sort, listScreen, supportsCne5, type Cne5Values } from './cne5Filters';
import type {
  FactorPage,
  FactorQuery,
  FactorSegmentEval,
  FactorSort,
  FactorSortOrder,
  FactorStatus,
  MarketDomain,
  StudyRecord,
} from '../api/types';
import FactorDrawer, {
  FactorKindPill,
  FactorState,
  factorName,
  factorSources,
  factorStatuses,
  irTone,
  metric,
  percent,
  returnTone,
} from './FactorDrawer';
import { Dialog, Empty, ErrorText, Pagination, dateLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { phaseSeq } from './study';
import { cryptoNetSharpe, factorSharpeOrIr, marketLabels, parseTsEval } from './crypto';

const pageSize = 50;
const statusFilters: (FactorStatus | 'total')[] = ['total', 'accepted', 'evaluated', 'draft', 'rejected'];
const studyColumns: { label: string; numeric?: boolean; sort?: FactorSort; defaultOrder?: FactorSortOrder }[] = [
  { label: 'ID', numeric: true, sort: 'id', defaultOrder: 'asc' },
  { label: '因子名称 / 描述' },
  { label: '类型' },
  { label: '状态' },
  { label: '发现水印' },
  { label: '股票池' },
  { label: 'IR', numeric: true, sort: 'ir', defaultOrder: 'desc' },
  { label: 'Fitness', numeric: true, sort: 'fitness', defaultOrder: 'desc' },
  { label: 'RankIC IR', numeric: true, sort: 'rank_ic_ir', defaultOrder: 'desc' },
  { label: '年化超额', numeric: true, sort: 'ann_excess_return', defaultOrder: 'desc' },
  { label: '最大回撤', numeric: true, sort: 'max_drawdown', defaultOrder: 'desc' },
  { label: '双边换手', numeric: true, sort: 'two_sided_turnover', defaultOrder: 'desc' },
  { label: '来源' },
  { label: '更新时间', sort: 'updated_at', defaultOrder: 'desc' },
];
const screenedColumns = [...studyColumns.slice(0, 2), ...cne5Columns, ...studyColumns.slice(2)];
const studyCryptoColumns: typeof studyColumns = [
  { label: 'ID', numeric: true, sort: 'id', defaultOrder: 'asc' },
  { label: '因子名称 / 描述' },
  { label: '类型' },
  { label: '状态' },
  { label: '发现水印' },
  { label: '扣费净夏普', numeric: true, sort: 'ir', defaultOrder: 'desc' },
  { label: '索提诺', numeric: true },
  { label: '获利因子', numeric: true },
  { label: '最大回撤', numeric: true, sort: 'max_drawdown', defaultOrder: 'desc' },
  { label: '日均换手', numeric: true, sort: 'two_sided_turnover', defaultOrder: 'desc' },
  { label: '换手边际 (bps)', numeric: true },
  { label: '跨段正收益比', numeric: true },
  { label: '来源' },
  { label: '更新时间', sort: 'updated_at', defaultOrder: 'desc' },
];

type Filters = FactorQuery & { sort: FactorSort; order: FactorSortOrder; offset: number };

function NewGlobalFactorModal({
  market,
  onClose,
  onCreated,
}: {
  market: MarketDomain;
  onClose: () => void;
  onCreated: (factorId: number) => void;
}) {
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [watermark, setWatermark] = useState('');
  const [toml, setToml] = useState('[steps]\noutput = "close / open - 1"\n');
  const [checkMsg, setCheckMsg] = useState<string>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  async function validate() {
    setError(undefined);
    setCheckMsg(undefined);
    try {
      const checked = await api.checkFactor({
        toml,
        market,
      });
      setCheckMsg(`语法通过 · 预热 ${checked.warmup_days} 期 · 哈希 ${checked.expr_hash.slice(0, 10)}`);
    } catch (cause) {
      setError(errorMessage(cause));
    }
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setBusy(true);
    setError(undefined);
    try {
      const created = await api.createGlobalFactor({
        market,
        name: name.trim() || undefined,
        description: description.trim() || undefined,
        toml,
        watermark: watermark.trim() || undefined,
      });
      onCreated(created.id);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title={`新建单因子（${marketLabels[market]}）`} wide busy={busy} onClose={onClose}>
      <form className="dialog-form" onSubmit={submit}>
        <div className="dialog-body form-stack">
          <div className="field-grid two">
            <label>因子名称（可选）
              <input className="mono" value={name} placeholder="如：rev_intraday_5d" onChange={(e) => setName(e.target.value)} />
            </label>
            <label>发现截止日期水印（可选）
              <input type="date" value={watermark} onChange={(e) => setWatermark(e.target.value)} />
            </label>
          </div>
          <label>描述说明（可选）
            <textarea rows={2} value={description} onChange={(e) => setDescription(e.target.value)} />
          </label>
          <label>表达式 TOML *
            <textarea className="mono" rows={8} required spellCheck={false} value={toml} onChange={(e) => setToml(e.target.value)} />
          </label>
          {checkMsg && <div className="green" style={{ fontSize: 12 }}>{checkMsg}</div>}
          <ErrorText message={error} />
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button" disabled={busy} onClick={() => void validate()}>校验语法</button>
          <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
          <button type="submit" className="button primary" disabled={busy}>{busy ? '创建中…' : '创建单因子'}</button>
        </footer>
      </form>
    </Dialog>
  );
}

export function SegmentComparisonCells({ market, segments, history }: {
  market: MarketDomain;
  segments: StudyRecord['segments'];
  history?: FactorSegmentEval[];
}) {
  return segments.flatMap(({ seq }) => {
    const result = history?.find((entry) => entry.segment_seq === seq)?.eval;
    const score = factorSharpeOrIr(market, result);
    return [
      <td key={seq + '-ir'} className={'numeric mono ' + irTone(score)}>{metric(score)}</td>,
      <td key={seq + '-return'} className={'numeric mono ' + returnTone(result?.ann_excess_return)}>
        {percent(result?.ann_excess_return)}
      </td>,
    ];
  });
}

export default function FactorsView({
  study,
  market: marketProp,
  initialRangeId,
  onMutated,
  onSeed,
  refreshKey = 0,
  statusTab,
  onStatusTabChange,
  notify,
}: {
  study?: StudyRecord;
  market?: MarketDomain;
  initialRangeId?: number;
  onMutated?: () => void;
  onSeed?: () => void;
  refreshKey?: number;
  statusTab?: FactorStatus;
  onStatusTabChange: (status?: FactorStatus) => void;
  notify: Notify;
}) {
  const isGlobal = study == null;
  const effectiveMarket: MarketDomain = study?.market ?? marketProp ?? 'cn_a';
  const isCrypto = effectiveMarket === 'crypto';

  const [filters, setFilters] = useState<Filters>(() => ({
    segment_seq: study ? (phaseSeq(study, 'factor_screening') ?? study.current_segment_seq) : undefined,
    mining_arena_id: isGlobal ? initialRangeId : undefined,
    status: isGlobal ? undefined : statusTab,
    sort: isGlobal ? 'updated_at' : 'fitness',
    order: 'desc',
    offset: 0,
  }));
  const [screen, setScreen] = useState<Cne5Values>({});
  const [progress, setProgress] = useState<Cne5Progress>();
  const screenError = cne5Error(screen);
  const canScreen = supportsCne5(study) && filters.segment_seq != null;
  const screened = canScreen && (!!filters.filter || isCne5Sort(filters.sort));
  const screenEdited = canScreen && listScreen(screen, filters.sort).filter !== filters.filter;
  const [search, setSearch] = useState('');
  const [selected, setSelected] = useState<number>();
  const [creating, setCreating] = useState(false);
  const [revision, setRevision] = useState(0);
  const [metadata, setMetadata] = useState<Pick<FactorPage, 'status_counts'>>();
  const page = filters.offset / pageSize;
  useEffect(() => {
    if (!isGlobal) {
      setFilters((current) => (current.status === statusTab ? current : { ...current, status: statusTab, offset: 0 }));
    }
  }, [statusTab, isGlobal]);

  useEffect(() => {
    if (isGlobal) {
      setFilters((current) => ({ ...current, mining_arena_id: initialRangeId, offset: 0 }));
    }
  }, [effectiveMarket, initialRangeId, isGlobal]);

  const readRanges = useCallback(
    (signal: AbortSignal) => api.miningArenas({ market: effectiveMarket, limit: 200 }, signal),
    [effectiveMarket],
  );
  const rangesQuery = useQuery(readRanges, { enabled: isGlobal });
  const ranges = rangesQuery.data?.items.map((item) => item.arena) ?? [];

  const readFactors = useCallback((signal: AbortSignal) => {
    const scope = isGlobal ? { market: effectiveMarket } : { study_id: study!.id };
    const params = { ...filters, ...scope, kinds: filters.kind ? undefined : 'expr,gru', limit: pageSize };
    if (!screened) return api.factors(params, signal);
    setProgress(undefined);
    return api.factors(params, signal, setProgress).finally(() => {
      if (!signal.aborted) setProgress(undefined);
    });
  }, [filters, isGlobal, screened, effectiveMarket, study?.id, study?.current_segment_seq]);
  const query = useQuery(readFactors, { refresh: revision + refreshKey });
  const { error, loading, retry } = query;
  const data = screened && progress ? undefined : query.data;

  function applyScreen(sort = filters.sort, order = filters.order, values = screen) {
    if (cne5Error(values)) return;
    changeFilters({ ...listScreen(values, sort), sort, order });
  }

  function resetScreen(segment_seq: number | undefined) {
    setScreen({});
    changeFilters({ segment_seq, sort: 'fitness', order: 'desc', filter: undefined, cne5_ret_kind: undefined });
  }

  function changeFilters(changes: FactorQuery) {
    setFilters((current) => ({ ...current, ...changes, offset: 0 }));
  }

  function toggleSort(sort: FactorSort, defaultOrder: FactorSortOrder) {
    setFilters((current) => ({
      ...current,
      sort,
      cne5_ret_kind: current.filter || isCne5Sort(sort) ? current.cne5_ret_kind : undefined,
      order: current.sort === sort ? (current.order === 'desc' ? 'asc' : 'desc') : defaultOrder,
      offset: 0,
    }));
  }

  useEffect(() => {
    const q = search.trim() || undefined;
    const timer = window.setTimeout(() => setFilters((current) =>
      current.q === q ? current : { ...current, q, offset: 0 }), 250);
    return () => window.clearTimeout(timer);
  }, [search]);

  useEffect(() => {
    if (!data) return;
    setMetadata({ status_counts: data.status_counts });
    const lastOffset = Math.max(0, Math.ceil(data.total / pageSize) - 1) * pageSize;
    if (filters.offset > lastOffset) setFilters((current) => ({ ...current, offset: lastOffset }));
  }, [data, filters.offset]);

  const counts = (data ?? metadata)?.status_counts;
  const unlocked = study ? study.segments.filter((s) => s.seq <= study.current_segment_seq) : [];
  const canEditStatus = !!study && study.status === 'active' && study.phases.some((p) =>
    p.phase_kind === 'factor_screening' && p.segment_seq === study.current_segment_seq);
  const compare = !isGlobal && filters.segment_seq === undefined;
  const globalColumns: typeof studyColumns = isCrypto
    ? [
        { label: 'ID', numeric: true, sort: 'id', defaultOrder: 'asc' },
        { label: '因子名称 / 描述' },
        { label: '类型' },
        { label: '来源' },
        { label: '发现水印' },
        { label: '扣费净夏普', numeric: true, sort: 'ir', defaultOrder: 'desc' },
        { label: '最大回撤', numeric: true, sort: 'max_drawdown', defaultOrder: 'desc' },
        { label: '日均换手', numeric: true, sort: 'two_sided_turnover', defaultOrder: 'desc' },
        { label: '更新时间', sort: 'updated_at', defaultOrder: 'desc' },
      ]
    : [
        { label: 'ID', numeric: true, sort: 'id', defaultOrder: 'asc' },
        { label: '因子名称 / 描述' },
        { label: '类型' },
        { label: '来源' },
        { label: '发现水印' },
        { label: 'IR', numeric: true, sort: 'ir', defaultOrder: 'desc' },
        { label: 'Fitness', numeric: true, sort: 'fitness', defaultOrder: 'desc' },
        { label: '年化超额', numeric: true, sort: 'ann_excess_return', defaultOrder: 'desc' },
        { label: '更新时间', sort: 'updated_at', defaultOrder: 'desc' },
      ];
  const visibleColumns: typeof studyColumns = isGlobal
    ? globalColumns
    : compare
      ? [
          studyColumns[0],
          studyColumns[1],
          studyColumns[2],
          studyColumns[3],
          studyColumns[4],
          ...unlocked.flatMap((s) => isCrypto
            ? [{ label: s.name + ' 净夏普', numeric: true }, { label: s.name + ' 年化净收益', numeric: true }]
            : [{ label: s.name + ' IR', numeric: true }, { label: s.name + ' 年化超额', numeric: true }]),
        ]
      : isCrypto ? studyCryptoColumns : screened ? screenedColumns : studyColumns;
  const items = data?.items ?? [];

  function changePage(next: number) {
    setFilters((current) => ({ ...current, offset: next * pageSize }));
  }

  return (
    <section className="view" aria-label={isGlobal ? '因子研究' : '候选因子'}>
      <div className="toolbar">
        {isGlobal ? (
          <div className="filter-list" role="group" aria-label="因子类型筛选">
            {([['', '全部'], ['expr', '公式 EXPR'], ['gru', '纯行情 GRU']] as const).map(([val, lbl]) => (
              <button
                type="button"
                key={val || 'all'}
                className={`filter ${(filters.kind ?? '') === val ? 'selected' : ''}`}
                aria-pressed={(filters.kind ?? '') === val}
                onClick={() => changeFilters({ kind: (val || undefined) as FactorQuery['kind'] })}
              >
                {lbl}
              </button>
            ))}
          </div>
        ) : (
          <div className="filter-list" role="group" aria-label="因子状态筛选">
            {statusFilters.map((key) => {
              const status = key === 'total' ? undefined : key;
              const label = status ? factorStatuses[status].label : '全部';
              return (
                <button type="button" key={key} className={`filter ${filters.status === status ? 'selected' : ''}`}
                  aria-pressed={filters.status === status} onClick={() => onStatusTabChange(status)}>
                  {label}<span className="mono muted">{counts?.[key] ?? '—'}</span>
                </button>
              );
            })}
          </div>
        )}
        <div className="toolbar-actions">
          {!screened && <span className="muted" aria-live="polite">符合条件 <span className="mono">{data?.total ?? '—'}</span> 项</span>}
          {isGlobal && (
            <button type="button" className="button primary" onClick={() => setCreating(true)}>新建单因子</button>
          )}
          {!isGlobal && onSeed && (
            <button type="button" className="button primary" onClick={onSeed}>同步全局因子</button>
          )}
        </div>
      </div>

      <div className="surface factor-filters">
        <div className="factor-search">
          <input aria-label="搜索因子" placeholder="搜索 ID、名称、描述、模型或表达式" value={search}
            onChange={(event) => setSearch(event.target.value)} />
          {search && <button type="button" className="icon-button" aria-label="清除搜索" title="清除搜索"
            onClick={() => { setSearch(''); changeFilters({ q: undefined }); }}>×</button>}
        </div>
        {isGlobal ? (
          <>
            <select aria-label="来源" value={filters.source ?? ''} onChange={(event) =>
              changeFilters({ source: (event.target.value as FactorQuery['source']) || undefined })}>
              <option value="">全部来源</option>
              <option value="llm">LLM 挖掘</option>
              <option value="gru">GRU 挖掘</option>
              <option value="gp">GP 演化</option>
              <option value="manual">人工研究</option>
            </select>
            <select aria-label="所属靶场" value={filters.mining_arena_id ?? ''} onChange={(event) =>
              changeFilters({ mining_arena_id: event.target.value ? Number(event.target.value) : undefined })}>
              <option value="">全部靶场</option>
              {ranges.map((r) => (
                <option key={r.id} value={r.id}>{r.name}</option>
              ))}
            </select>
            <select aria-label="治理状态" value={filters.verdict ?? ''} onChange={(event) =>
              changeFilters({ verdict: event.target.value || undefined })}>
              <option value="">全部治理状态</option>
              <option value="keep">代表 keep</option>
              <option value="dup_near_identical">近邻重复</option>
              <option value="dup_algebraic">代数重复</option>
            </select>
          </>
        ) : (
          <>
            <select aria-label="因子类型" value={filters.kind ?? ''} onChange={(event) =>
              changeFilters({ kind: (event.target.value as FactorQuery['kind']) || undefined })}>
              <option value="">全部类型</option>
              <option value="expr">公式 EXPR</option>
              <option value="gru">纯行情 GRU</option>
            </select>
            <select aria-label="样本段" value={filters.segment_seq ?? 'compare'}
              onChange={e => {
                const seq = e.target.value === 'compare' ? undefined : Number(e.target.value);
                if (seq == null && screened) resetScreen(undefined);
                else changeFilters({ segment_seq: seq });
              }}>
              {unlocked.map((s) => <option key={s.seq} value={s.seq}>{s.name}</option>)}
              {unlocked.length > 1 && <option value="compare">跨段对比</option>}
            </select>
            <select aria-label="来源" value={filters.source ?? ''} onChange={(event) =>
              changeFilters({ source: (event.target.value as FactorQuery['source']) || undefined })}>
              <option value="">全部来源</option>
              <option value="llm">LLM 挖掘</option>
              <option value="gru">GRU 挖掘</option>
              <option value="gp">GP 演化</option>
              <option value="manual">人工</option>
            </select>
          </>
        )}
      </div>

      {canScreen && <form className="cne5-list" onSubmit={event => { event.preventDefault(); applyScreen(); }}>
        <Cne5Fields value={screen} error={screenError} onReset={() => resetScreen(filters.segment_seq)}
          onChange={patch => {
            const next = { ...screen, ...patch };
            setScreen(next);
            if (patch.cne5_ret_kind && screened) applyScreen(filters.sort, filters.order, next);
          }}
          sort={<label>排序
            <select value={filters.sort} onChange={e => {
              const column = screenedColumns.find(c => c.sort === e.target.value);
              if (column?.sort) applyScreen(column.sort, column.defaultOrder);
            }}>
              {screenedColumns.map(c => c.sort && <option key={c.sort} value={c.sort}>
                {c.label} {(c.sort === filters.sort ? filters.order : c.defaultOrder) === 'asc' ? '↑' : '↓'}
              </option>)}
            </select>
          </label>}
          action={<button type="submit" className="button primary" disabled={!!screenError}>应用筛选</button>} />
      </form>}
      {screenEdited && !screenError && <span className="muted" role="status">条件已修改，点击“应用筛选”更新列表。</span>}
      {screened && <Cne5Status progress={progress} coverage={data?.cne5_coverage} selected={data?.total} />}
      <ErrorText message={error && `因子列表 · ${error}`} retry={retry} />
      <div className="surface table-scroll" aria-busy={loading}>
        <table className="data-table factor-table" aria-label="因子列表">
          <thead><tr>{visibleColumns.map((col, index) => {
            const active = col.sort === filters.sort;
            const ariaSort = col.sort
              ? (active ? (filters.order === 'asc' ? 'ascending' : 'descending') : 'none')
              : undefined;
            return (
              <th key={index} scope="col" className={col.numeric ? 'numeric' : undefined} aria-sort={ariaSort}>
                {col.sort ? (
                  <button type="button" className={`sort-header ${active ? 'active' : ''}`}
                    onClick={() => toggleSort(col.sort!, col.defaultOrder ?? 'desc')}>
                    <span>{col.label}</span>
                    <span className="sort-indicator mono" aria-hidden="true">
                      {active ? (filters.order === 'asc' ? '↑' : '↓') : '↕'}
                    </span>
                  </button>
                ) : col.label}
              </th>
            );
          })}</tr></thead>
          <tbody>
            {!items.length && <tr><td colSpan={visibleColumns.length}><Empty>
              {screened && progress ? '等待诊断完成…' : loading ? '正在加载因子…' : error ? '因子列表暂不可用' : '暂无匹配的因子'}
            </Empty></td></tr>}
            {items.map(({ factor, eval: evaluation, segment_history, cne5 }) => (
              <tr key={factor.id} className={`clickable-row ${selected === factor.id ? 'factor-row-selected' : ''}`}
                onClick={() => setSelected(factor.id)}>
                <td className="numeric mono muted">#{factor.id}</td>
                <td className="factor-name">
                  <button type="button" className="text-button mono" aria-label={`查看因子 #${factor.id} ${factorName(factor.name)}`}
                    onClick={(event) => { event.stopPropagation(); setSelected(factor.id); }}>{factorName(factor.name)}</button>
                  {factor.description && <div className="muted truncate" title={factor.description}>{factor.description}</div>}
                </td>
                {screened && <Cne5Cells values={cne5} />}
                <td><FactorKindPill kind={factor.kind} /></td>
                {isGlobal ? (
                  <>
                    {factor.source === 'llm' && factor.source_model
                      ? <td className="mono muted nowrap" title={`LLM 挖掘 · ${factor.source_model}`}>{factor.source_model}</td>
                      : <td className="muted nowrap">{factorSources[factor.source]}</td>}
                    <td className="mono muted nowrap">{factor.discovery_end_date || '免检'}</td>
                    {isCrypto ? (() => {
                      const ts = parseTsEval(evaluation)?.metrics;
                      const sharpe = cryptoNetSharpe(ts, evaluation?.ir);
                      return (
                        <>
                          <td className={`numeric mono ${irTone(sharpe)}`}>{metric(sharpe)}</td>
                          <td className={`numeric mono ${evaluation?.max_drawdown != null ? 'red' : 'muted'}`}>{percent(ts?.max_drawdown ?? evaluation?.max_drawdown)}</td>
                          <td className="numeric mono">{percent(ts?.daily_turnover ?? evaluation?.one_sided_turnover)}</td>
                        </>
                      );
                    })() : (
                      <>
                        <td className={`numeric mono ${irTone(evaluation?.ir)}`}>{metric(evaluation?.ir)}</td>
                        <td className="numeric mono">{metric(evaluation?.fitness)}</td>
                        <td className={`numeric mono ${returnTone(evaluation?.ann_excess_return)}`}>{percent(evaluation?.ann_excess_return)}</td>
                      </>
                    )}
                    <td className="mono muted nowrap">
                      <time dateTime={factor.updated_at} title={factor.updated_at}>{dateLabel(factor.updated_at)}</time>
                    </td>
                  </>
                ) : (
                  <>
                    <td><FactorState status={factor.status} /></td>
                    <td className="mono muted nowrap">{factor.discovery_end_date || '免检'}</td>
                    {compare ? (
                      <SegmentComparisonCells market={effectiveMarket} segments={unlocked} history={segment_history} />
                    ) : isCrypto ? (() => {
                      const ts = parseTsEval(evaluation)?.metrics;
                      const sharpe = cryptoNetSharpe(ts, evaluation?.ir);
                      return <>
                        <td className={`numeric mono ${irTone(sharpe)}`}>{metric(sharpe)}</td>
                        <td className="numeric mono">{metric(ts?.net_sortino)}</td>
                        <td className="numeric mono">{metric(ts?.profit_factor)}</td>
                        <td className={`numeric mono ${evaluation?.max_drawdown != null ? 'red' : 'muted'}`}>{percent(ts?.max_drawdown ?? evaluation?.max_drawdown)}</td>
                        <td className="numeric mono">{percent(ts?.daily_turnover ?? evaluation?.one_sided_turnover)}</td>
                        <td className="numeric mono">{metric(ts?.net_bps_per_turnover ?? evaluation?.margin_bps, 1)}</td>
                        <td className="numeric mono">{percent(ts?.positive_subperiod_ratio ?? evaluation?.win_days_ratio)}</td>
                        {factor.source === 'llm' && factor.source_model
                          ? <td className="mono muted nowrap" title={`LLM 挖掘 · ${factor.source_model}`}>{factor.source_model}</td>
                          : <td className="muted nowrap">{factorSources[factor.source]}</td>}
                        <td className="mono muted nowrap"><time dateTime={factor.updated_at} title={factor.updated_at}>
                          {dateLabel(factor.updated_at)}
                        </time></td>
                      </>;
                    })() : <>
                      <td className="mono nowrap">{evaluation?.universe ?? '—'}</td>
                      <td className={`numeric mono ${irTone(evaluation?.ir)}`}>{metric(evaluation?.ir)}</td>
                      <td className="numeric mono">{metric(evaluation?.fitness)}</td>
                      <td className={`numeric mono ${irTone(evaluation?.rank_ic_ir)}`}>{metric(evaluation?.rank_ic_ir)}</td>
                      <td className={`numeric mono ${returnTone(evaluation?.ann_excess_return)}`}>{percent(evaluation?.ann_excess_return)}</td>
                      <td className={`numeric mono ${evaluation?.max_drawdown != null ? 'red' : 'muted'}`}>{percent(evaluation?.max_drawdown)}</td>
                      <td className="numeric mono">{percent(evaluation?.two_sided_turnover)}</td>
                      {factor.source === 'llm' && factor.source_model
                        ? <td className="mono muted nowrap" title={`LLM 挖掘 · ${factor.source_model}`}>{factor.source_model}</td>
                        : <td className="muted nowrap">{factorSources[factor.source]}</td>}
                      <td className="mono muted nowrap"><time dateTime={factor.updated_at} title={factor.updated_at}>
                        {dateLabel(factor.updated_at)}
                      </time></td>
                    </>}
                  </>
                )}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {data && <div className="toolbar">
        <span className="muted mono">
          {items.length ? `${filters.offset + 1}–${filters.offset + items.length} / ` : ''}共 {data.total} 项
        </span>
        <Pagination page={page} hasNext={filters.offset + pageSize < data.total}
          onChange={changePage} />
      </div>}
      {isGlobal && (
        <div className="muted" style={{ fontSize: 12 }}>
          人工单因子默认免打发现水印（经典先验）；如在新建时勾选「绑定靶场发现水印」，则同步参与下游课题时间防火墙校验。
        </div>
      )}
      {selected !== undefined && (() => {
        const activeRange = isGlobal && filters.mining_arena_id != null
          ? ranges.find((r) => r.id === filters.mining_arena_id)
          : undefined;
        return (
          <FactorDrawer
            study={study}
            studyId={study?.id}
            rangeContext={activeRange ? { arenaId: activeRange.id, arenaName: activeRange.name, icHorizon: activeRange.ic_horizon ?? 1 } : undefined}
            market={effectiveMarket}
            canEditStatus={canEditStatus}
            id={selected}
            notify={notify}
            onNavigate={setSelected}
            onClose={() => setSelected(undefined)}
            onUpdated={() => { setRevision((value) => value + 1); onMutated?.(); }}
          />
        );
      })()}
      {creating && isGlobal && (
        <NewGlobalFactorModal
          market={effectiveMarket}
          onClose={() => setCreating(false)}
          onCreated={(id) => {
            setCreating(false);
            setRevision((v) => v + 1);
            setSelected(id);
            notify(`已创建单因子 #${id}`, 'green');
          }}
        />
      )}
    </section>
  );
}
