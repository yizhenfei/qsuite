import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type {
  FactorEvalSummary,
  FactorListItem,
  FactorSort,
  HoldoutEvalStatus,
  MarketDomain,
  StudyRecord,
  StudySignalRole,
} from '../api/types';
import FactorDrawer, { FactorKindPill, factorName, metric, percent } from './FactorDrawer';
import { phaseSeq } from './study';
import { Empty, ErrorText, Pagination, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

const pageSize = 50;

function excessTone(market: MarketDomain | undefined, value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return 'muted';
  if (market === 'crypto') return value > 0 ? 'green' : value < 0 ? 'red' : '';
  return value > 0 ? 'red' : value < 0 ? 'green' : '';
}

function ddTone(market: MarketDomain | undefined, value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return 'muted';
  return market === 'crypto' ? 'red' : 'green';
}

function qualityTone(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return 'muted';
  if (value >= 1.5) return 'blue strong';
  return '';
}

function formatSignedPct(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  const body = `${(value * 100).toFixed(2)}%`;
  return value > 0 ? `+${body}` : body;
}

function referenceEval(
  study: StudyRecord,
  item: FactorListItem,
  role: StudySignalRole,
  holdoutSeq: number,
): { segmentName: string; eval?: FactorEvalSummary } {
  const segEvals = item.segment_history ?? [];
  const preferredSeq = role === 'models'
    ? phaseSeq(study, 'factor_combine')
    : (phaseSeq(study, 'factor_screening') ?? 1);
  if (preferredSeq != null && preferredSeq < holdoutSeq) {
    const matched = segEvals.find((e) => e.segment_seq === preferredSeq);
    const segName = study.segments.find((s) => s.seq === preferredSeq)?.name ?? matched?.segment_name ?? '定版段';
    if (matched) return { segmentName: segName, eval: matched.eval };
  }
  const fallback = [...segEvals]
    .filter((e) => e.segment_seq < holdoutSeq)
    .sort((a, b) => b.segment_seq - a.segment_seq)[0];
  if (fallback) {
    return { segmentName: fallback.segment_name, eval: fallback.eval };
  }
  const fallbackSeg = study.segments.find((s) => s.seq === (preferredSeq ?? 1));
  return { segmentName: fallbackSeg?.name ?? '定版段', eval: undefined };
}

function retentionCell(upstreamIr: number | null | undefined, holdoutIr: number | null | undefined) {
  if (upstreamIr == null || holdoutIr == null || !Number.isFinite(upstreamIr) || !Number.isFinite(holdoutIr) || upstreamIr <= 0) {
    return <span className="muted">—</span>;
  }
  const ratio = Math.round((holdoutIr / upstreamIr) * 100);
  const cls = ratio >= 80 ? 'blue strong' : ratio < 55 ? 'amber' : '';
  return <span className={`mono ${cls}`}>{ratio}%</span>;
}

export default function StudySignalAuditView({
  study,
  evalStatus,
  notify,
  onMutated,
}: {
  study: StudyRecord;
  evalStatus?: HoldoutEvalStatus;
  notify: Notify;
  onMutated: () => void;
}) {
  const holdoutSeq = phaseSeq(study, 'holdout_audit') ?? study.current_segment_seq;
  const holdoutSeg = study.segments.find((s) => s.seq === holdoutSeq) ?? study.segments[study.segments.length - 1];
  const hasCombine = phaseSeq(study, 'factor_combine') != null;
  const showModels = hasCombine || (evalStatus?.accepted_model_count ?? 0) > 0;

  const [role, setRole] = useState<StudySignalRole>(() => {
    if (!showModels) return 'factors';
    if ((evalStatus?.accepted_model_count ?? 1) === 0 && (evalStatus?.accepted_factor_count ?? 0) > 0) {
      return 'factors';
    }
    return 'models';
  });
  const [search, setSearch] = useState('');
  const [q, setQ] = useState<string>();
  const [sort, setSort] = useState<FactorSort>('ir');
  const [order, setOrder] = useState<'asc' | 'desc'>('desc');
  const [offset, setOffset] = useState(0);
  const [selected, setSelected] = useState<number>();
  const [submitting, setSubmitting] = useState(false);

  const effectiveRole: StudySignalRole = showModels ? role : 'factors';
  const activeEvalTasks = (evalStatus?.active_eval_task_count ?? 0) > 0;
  const missingModels = Math.max(0, (evalStatus?.accepted_model_count ?? 0) - (evalStatus?.evaluated_model_count ?? 0));
  const missingFactors = Math.max(0, (evalStatus?.accepted_factor_count ?? 0) - (evalStatus?.evaluated_factor_count ?? 0));
  const missingTotal = (showModels ? missingModels : 0) + missingFactors;

  useEffect(() => {
    const timer = window.setTimeout(() => {
      const trimmed = search.trim() || undefined;
      setQ((prev) => {
        if (prev !== trimmed) setOffset(0);
        return trimmed;
      });
    }, 250);
    return () => window.clearTimeout(timer);
  }, [search]);

  const list = useQuery(
    useCallback(
      (signal: AbortSignal) => api.factors({
        study_id: study.id,
        segment_seq: holdoutSeq,
        status: 'accepted',
        signal_role: effectiveRole,
        q,
        sort,
        order,
        limit: pageSize,
        offset,
      }, signal),
      [study.id, holdoutSeq, effectiveRole, q, sort, order, offset],
    ),
    { interval: activeEvalTasks ? 2500 : undefined },
  );

  useEffect(() => {
    if (!activeEvalTasks) return;
    const timer = window.setInterval(onMutated, 2500);
    return () => window.clearInterval(timer);
  }, [activeEvalTasks, onMutated]);

  const benchmark = useQuery(
    useCallback(
      (signal: AbortSignal) => api.singleFactorBenchmark(study.id, holdoutSeq, signal),
      [study.id, holdoutSeq],
    ),
  );
  const best = benchmark.data;
  const items = list.data?.items ?? [];

  function toggleSort(next: FactorSort) {
    setOffset(0);
    if (sort === next) {
      setOrder(order === 'desc' ? 'asc' : 'desc');
    } else {
      setSort(next);
      setOrder(next === 'id' ? 'asc' : 'desc');
    }
  }

  function sortHeader(key: FactorSort, label: string, numeric = true) {
    const current = sort === key;
    const asc = current && order === 'asc';
    return (
      <th key={key} className={numeric ? 'numeric' : undefined} aria-sort={current ? (asc ? 'ascending' : 'descending') : 'none'}>
        <button
          type="button"
          className={`sort-header ${current ? 'active' : ''}`}
          onClick={() => toggleSort(key)}
        >
          {label}
          <span className="sort-indicator">{current ? (asc ? '↑' : '↓') : '↕'}</span>
        </button>
      </th>
    );
  }

  async function submitMissingEvals() {
    if (submitting || activeEvalTasks || study.status !== 'active') return;
    setSubmitting(true);
    try {
      const res = await api.submitStudyHoldoutEvals(study.id);
      list.retry();
      onMutated();
      notify(
        res.enqueued_count > 0
          ? `已按上游锁定配置提交 ${res.enqueued_count} 项样本外评测任务`
          : '当前已采纳信号均已完成样本外评测',
        'green',
      );
    } catch (cause) {
      notify(`提交样本外评测失败 · ${errorMessage(cause)}`, 'red');
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <section className="view combine-view" aria-label="信号验收">
      <div className="toolbar">
        <div className="toolbar-actions study-tools">
          {showModels && (
            <div className="filter-list">
              <button
                type="button"
                className={`filter ${effectiveRole === 'models' ? 'selected' : ''}`}
                aria-pressed={effectiveRole === 'models'}
                onClick={() => { setRole('models'); setOffset(0); }}
              >
                组合模型
                <span className="mono muted">{evalStatus?.accepted_model_count ?? '—'}</span>
              </button>
              <button
                type="button"
                className={`filter ${effectiveRole === 'factors' ? 'selected' : ''}`}
                aria-pressed={effectiveRole === 'factors'}
                onClick={() => { setRole('factors'); setOffset(0); }}
              >
                已采纳单因子
                <span className="mono muted">{evalStatus?.accepted_factor_count ?? '—'}</span>
              </button>
            </div>
          )}
          <input
            type="search"
            aria-label="搜索定版信号"
            placeholder="搜索 ID、信号名称或描述"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </div>

        <div className="toolbar-actions">
          {best && (
            <span className="muted" title={best.name ?? undefined}>
              样本外最优单因子 <span className="mono">#{best.factor_id}</span> · IR <span className="mono">{metric(best.ir)}</span>
            </span>
          )}
          {activeEvalTasks ? (
            <span className="icon-label mono">
              <span className="dot blue live" aria-hidden="true" />
              正在补齐样本外评测…
            </span>
          ) : (
            missingTotal > 0 && study.status === 'active' && (
              <button
                type="button"
                className="button primary"
                disabled={submitting}
                onClick={() => void submitMissingEvals()}
              >
                {submitting ? '提交中…' : `补齐样本外评测 (+${missingTotal})`}
              </button>
            )
          )}
        </div>
      </div>

      <ErrorText message={list.error} retry={list.retry} />
      <ErrorText message={benchmark.error} retry={benchmark.retry} />

      <div className="surface table-scroll">
        <table className="data-table compact factor-table">
          <thead>
            <tr>
              {sortHeader('id', 'ID')}
              <th>信号名称 / 描述</th>
              <th>类型</th>
              {sortHeader('ir', `IR (定版 → ${holdoutSeg?.name ?? '样本外'})`)}
              <th className="numeric">IR 保持率</th>
              {sortHeader('rank_ic_ir', 'RankIC IR (定版 → 样本外)')}
              {sortHeader('ann_excess_return', '年化超额 (定版 → 样本外)')}
              {sortHeader('max_drawdown', '样本外最大回撤')}
              {sortHeader('two_sided_turnover', '双边换手')}
            </tr>
          </thead>
          <tbody>
            {items.map((item) => {
              const { factor: f, eval: oos } = item;
              const ref = referenceEval(study, item, effectiveRole, holdoutSeq);
              return (
                <tr
                  key={f.id}
                  className={`clickable-row ${selected === f.id ? 'factor-row-selected' : ''}`}
                  onClick={() => setSelected(f.id)}
                >
                  <td className="numeric mono muted">#{f.id}</td>
                  <td className="factor-name">
                    <button type="button" className="text-button mono">{factorName(f.name)}</button>
                    {f.description && <div className="muted truncate" title={f.description}>{f.description}</div>}
                  </td>
                  <td className="nowrap">
                    <FactorKindPill kind={f.kind} />
                    {f.parent_ids.length > 1 && <span className="muted mono"> · {f.parent_ids.length}维</span>}
                  </td>
                  <td className="numeric mono">
                    {oos ? (
                      <div className={qualityTone(oos.ir)}>{metric(oos.ir)}</div>
                    ) : (
                      <div className="amber">待评测</div>
                    )}
                    <div className="muted holdout-cell-sub">{ref.segmentName} {metric(ref.eval?.ir)}</div>
                  </td>
                  <td className="numeric">{retentionCell(ref.eval?.ir, oos?.ir)}</td>
                  <td className="numeric mono">
                    <div>{metric(oos?.rank_ic_ir)}</div>
                    <div className="muted holdout-cell-sub">{metric(ref.eval?.rank_ic_ir)}</div>
                  </td>
                  <td className="numeric mono">
                    <div className={excessTone(study.market, oos?.ann_excess_return)}>
                      {formatSignedPct(oos?.ann_excess_return)}
                    </div>
                    <div className="muted holdout-cell-sub">{formatSignedPct(ref.eval?.ann_excess_return)}</div>
                  </td>
                  <td className={`numeric mono ${oos?.max_drawdown != null ? ddTone(study.market, oos.max_drawdown) : 'muted'}`}>
                    {percent(oos?.max_drawdown)}
                  </td>
                  <td className="numeric mono muted">{percent(oos?.two_sided_turnover)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {!items.length && (
          <Empty>
            {list.loading
              ? '正在加载样本外信号…'
              : q
                ? '没有匹配搜索条件的定版信号'
                : effectiveRole === 'models'
                  ? '本课题尚未采纳任何组合模型'
                  : '本课题尚未采纳任何单因子'}
          </Empty>
        )}
      </div>

      <Pagination
        page={offset / pageSize}
        hasNext={offset + pageSize < (list.data?.total ?? 0)}
        onChange={(p) => setOffset(p * pageSize)}
      />

      {selected != null && (
        <FactorDrawer
          studyId={study.id}
          id={selected}
          notify={notify}
          canEditStatus={false}
          onNavigate={setSelected}
          onClose={() => setSelected(undefined)}
          onUpdated={() => { list.retry(); onMutated(); }}
        />
      )}
    </section>
  );
}
