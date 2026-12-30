import { useCallback, useMemo, useState } from 'react';
import { api } from '../api/client';
import type {
  GpEliteOutcome,
  GpGenerationStatRecord,
  GpMiningRunDetailResponse,
  GpSeedMode,
} from '../api/types';
import { AppLink } from './AppLink';
import { gpStages, qualityDiagnostics, statuses } from './ConsoleUI';
import FactorDrawer from './FactorDrawer';
import { Dialog, Empty, ErrorText, decimalText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

const seedModeLabels: Record<GpSeedMode, string> = {
  random: '纯随机',
  hybrid: '混合注入',
  seed_only: '纯种子',
};

const outcomeLabels: Record<GpEliteOutcome, string> = {
  accepted: '已采纳',
  val_failed: '盲测未过',
  gate1_failed: '质量未过',
  gate2_dup: '排斥圈重复',
  quota_exceeded: '配额已满',
  hash_dup: '哈希重复',
  window_probe_failed: '窗口探针未过',
  eval_failed: '评测失败',
};

function gpOutcomeTone(outcome: GpEliteOutcome): string {
  if (outcome === 'accepted') return 'green';
  if (outcome === 'val_failed' || outcome === 'eval_failed') return 'red';
  if (outcome === 'gate2_dup' || outcome === 'hash_dup') return 'amber';
  return 'muted';
}

function isActiveStatus(status: string): boolean {
  return status === 'queued' || status === 'running' || status === 'pausing' || status === 'cancelling';
}

function gpPollInterval(detail: GpMiningRunDetailResponse): number | undefined {
  return isActiveStatus(detail.run.status) ? 3000 : undefined;
}

function extractExpr(toml: string): string {
  const match = toml.match(/output\s*=\s*['"]([^'"]+)['"]/);
  return match ? match[1] : toml;
}

function EvolutionChart({
  generations,
  mode,
}: {
  generations: GpGenerationStatRecord[];
  mode: 'icir' | 'complexity';
}) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const w = 680;
  const h = 190;
  const pad = { top: 18, right: 20, bottom: 26, left: 48 };
  const iw = w - pad.left - pad.right;
  const ih = h - pad.top - pad.bottom;

  if (!generations.length) {
    return <Empty>等待首代演化指标回传…</Empty>;
  }

  const seriesA = generations.map((g) =>
    mode === 'icir' ? (g.best_train_icir ?? 0) : g.mean_ast_nodes,
  );
  const seriesB = generations.map((g) =>
    mode === 'icir' ? (g.median_train_icir ?? 0) : g.unique_skeletons,
  );
  const allVals = [...seriesA, ...seriesB];
  const minVal = Math.min(0, ...allVals);
  const maxVal = Math.max(1, ...allVals) * 1.1;
  const span = Math.max(1e-6, maxVal - minVal);
  const xAt = (i: number) =>
    pad.left + (generations.length === 1 ? iw / 2 : (i / (generations.length - 1)) * iw);
  const yAt = (v: number) => pad.top + ih - ((v - minVal) / span) * ih;
  const pathOf = (vals: number[]) =>
    vals.map((v, i) => `${i === 0 ? 'M' : 'L'}${xAt(i).toFixed(1)},${yAt(v).toFixed(1)}`).join(' ');

  const hovered = hoverIdx !== null ? generations[hoverIdx] : null;
  const labelA = mode === 'icir' ? '最佳 Train ICIR' : '平均 AST 节点';
  const labelB = mode === 'icir' ? '中位 Train ICIR' : '独立骨架数';
  const colorA = mode === 'icir' ? '#4C94FF' : '#9B7CFF';
  const colorB = mode === 'icir' ? '#00C278' : '#F5A623';

  return (
    <div style={{ position: 'relative' }}>
      <svg viewBox={`0 0 ${w} ${h}`} style={{ width: '100%', height: 'auto', display: 'block' }} role="img" aria-label="演化曲线">
        {[0, 0.25, 0.5, 0.75, 1].map((t) => {
          const val = minVal + t * span;
          const y = yAt(val);
          return (
            <g key={t}>
              <line x1={pad.left} x2={w - pad.right} y1={y} y2={y} stroke="rgba(255,255,255,0.06)" />
              <text x={pad.left - 8} y={y + 4} fill="#7E8394" fontSize="10" textAnchor="end" className="mono">
                {val.toFixed(1)}
              </text>
            </g>
          );
        })}
        <path d={pathOf(seriesB)} fill="none" stroke={colorB} strokeWidth="1.75" />
        <path d={pathOf(seriesA)} fill="none" stroke={colorA} strokeWidth="2.2" />
        {generations.map((g, i) => {
          const x = xAt(i);
          return (
            <g key={g.generation}>
              <circle cx={x} cy={yAt(seriesA[i])} r={hoverIdx === i ? 4 : 2.2} fill={colorA} />
              <rect
                x={x - Math.max(8, iw / Math.max(generations.length * 2, 1))}
                y={pad.top}
                width={Math.max(16, iw / Math.max(generations.length, 1))}
                height={ih}
                fill="transparent"
                onMouseEnter={() => setHoverIdx(i)}
                onMouseLeave={() => setHoverIdx(null)}
              />
            </g>
          );
        })}
        <text x={pad.left} y={h - 6} fill="#7E8394" fontSize="10" className="mono">
          Gen {generations[0].generation}
        </text>
        <text x={w - pad.right} y={h - 6} fill="#7E8394" fontSize="10" textAnchor="end" className="mono">
          Gen {generations[generations.length - 1].generation}
        </text>
      </svg>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', fontSize: 11, marginTop: 4, flexWrap: 'wrap', gap: 8 }}>
        <div style={{ display: 'flex', gap: 12 }}>
          <span style={{ color: colorA }}>— {labelA}</span>
          <span style={{ color: colorB }}>— {labelB}</span>
        </div>
        {hovered && (
          <span className="mono muted">
            Gen {hovered.generation} · {labelA} {mode === 'icir' ? (hovered.best_train_icir?.toFixed(2) ?? '—') : hovered.mean_ast_nodes.toFixed(1)} ·{' '}
            {labelB} {mode === 'icir' ? (hovered.median_train_icir?.toFixed(2) ?? '—') : hovered.unique_skeletons} ·{' '}
            评测 {hovered.evaluated_count} · 跳过 {hovered.dedup_skipped_count}
          </span>
        )}
      </div>
    </div>
  );
}

export default function GpRunDrawer({
  arenaId,
  id,
  onClose,
  onChanged,
  notify,
}: {
  arenaId: number;
  id: number;
  onClose: () => void;
  onChanged: () => void;
  notify: Notify;
}) {
  const read = useCallback(
    (signal: AbortSignal) => api.rangeGpRunDetail(arenaId, id, signal),
    [arenaId, id],
  );
  const query = useQuery(read, { interval: gpPollInterval });
  const detail = query.data;
  const run = detail?.run;
  const [chartMode, setChartMode] = useState<'icir' | 'complexity'>('icir');
  const [outcomeFilter, setOutcomeFilter] = useState<'all' | GpEliteOutcome>('all');
  const [selectedFactorId, setSelectedFactorId] = useState<number>();
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState<string>();

  const filteredElites = useMemo(() => {
    const elites = detail?.elites ?? [];
    if (outcomeFilter === 'all') return elites;
    return elites.filter((e) => e.outcome === outcomeFilter);
  }, [detail?.elites, outcomeFilter]);

  async function runAction(kind: 'pause' | 'resume' | 'cancel') {
    setBusy(true);
    setActionError(undefined);
    try {
      if (kind === 'pause') await api.pauseRangeGpRun(arenaId, id);
      else if (kind === 'resume') await api.resumeRangeGpRun(arenaId, id);
      else await api.cancelRangeGpRun(arenaId, id);
      notify(
        kind === 'pause'
          ? `已请求暂停 GP 任务 #${id}`
          : kind === 'resume'
            ? `已恢复 GP 任务 #${id}`
            : `已请求取消 GP 任务 #${id}`,
        kind === 'cancel' ? 'red' : 'muted',
      );
      query.retry();
      onChanged();
    } catch (cause) {
      setActionError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  const stageLabel = run?.stage && Object.hasOwn(gpStages, run.stage)
    ? gpStages[run.stage as keyof typeof gpStages]
    : (run?.stage ?? '—');

  return (
    <>
      <Dialog
        title={run ? `GP 演化 #${run.task_id}${run.name ? ` · ${run.name}` : ''}` : `GP 演化 #${id}`}
        onClose={onClose}
        drawer
        wide
      >
        <div className="drawer-body form-stack">
          <ErrorText message={query.error} retry={query.retry} />
          <ErrorText message={actionError} />
          {!run && query.loading && <Empty>正在加载 GP 演化详情…</Empty>}
          {run && detail && (
            <>
              <div className="toolbar">
                <div style={{ display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
                  <span className="factor-kind purple mono">GP</span>
                  <span className="strong">{statuses[run.status]}</span>
                  <span className="muted">· {stageLabel}</span>
                  <span className="muted">· {seedModeLabels[run.seed_mode]}</span>
                  <span className="muted mono">· seed {run.rng_seed}</span>
                  <AppLink className="text-button" href={`/tasks/${run.task_id}`}>任务详情</AppLink>
                </div>
                <div className="toolbar-actions">
                  {run.status === 'running' && (
                    <button type="button" className="button" disabled={busy} onClick={() => void runAction('pause')}>暂停</button>
                  )}
                  {run.status === 'paused' && (
                    <button type="button" className="button primary" disabled={busy} onClick={() => void runAction('resume')}>继续演化</button>
                  )}
                  {(run.status === 'queued' || run.status === 'running' || run.status === 'paused') && (
                    <button type="button" className="button danger" disabled={busy} onClick={() => void runAction('cancel')}>取消</button>
                  )}
                </div>
              </div>

              {run.error_message && (
                <div className="study-warning red">{run.error_message}</div>
              )}

              <div className="factor-grid">
                <dl className="surface factor-card">
                  <dt className="muted">代次进度</dt>
                  <dd className="mono">{run.generations_completed} / {run.generations_total}</dd>
                </dl>
                <dl className="surface factor-card">
                  <dt className="muted">已评测 / 去重跳过</dt>
                  <dd className="mono">{run.total_evaluated} / {run.total_dedup_skipped}</dd>
                </dl>
                <dl className="surface factor-card">
                  <dt className="muted">最佳 Train / Val ICIR</dt>
                  <dd className="mono">
                    {run.best_train_icir != null ? run.best_train_icir.toFixed(2) : '—'} /{' '}
                    {run.best_val_icir != null ? run.best_val_icir.toFixed(2) : '—'}
                  </dd>
                </dl>
                <dl className="surface factor-card">
                  <dt className="muted">名人堂 / 已采纳</dt>
                  <dd className="mono">
                    {run.hall_of_fame_size} / <span className="green">{run.total_accepted}</span>
                  </dd>
                </dl>
                <dl className="surface factor-card">
                  <dt className="muted">消耗核时</dt>
                  <dd className="mono">{decimalText(String(run.core_secs / 3600), 2)} 核时</dd>
                </dl>
              </div>

              <section className="surface" style={{ padding: 12, display: 'grid', gap: 8 }}>
                <div className="toolbar">
                  <strong style={{ fontSize: 13 }}>演化曲线</strong>
                  <div className="filter-list">
                    <button
                      type="button"
                      className={`filter ${chartMode === 'icir' ? 'selected' : ''}`}
                      onClick={() => setChartMode('icir')}
                    >
                      Rank ICIR
                    </button>
                    <button
                      type="button"
                      className={`filter ${chartMode === 'complexity' ? 'selected' : ''}`}
                      onClick={() => setChartMode('complexity')}
                    >
                      复杂度与多样性
                    </button>
                  </div>
                </div>
                <EvolutionChart generations={detail.generations} mode={chartMode} />
              </section>

              <section className="surface" style={{ padding: 12, display: 'grid', gap: 8 }}>
                <div className="toolbar">
                  <strong style={{ fontSize: 13 }}>精英审计 ({detail.elites.length})</strong>
                  <div className="filter-list" style={{ flexWrap: 'wrap' }}>
                    {(['all', 'accepted', 'val_failed', 'gate1_failed', 'gate2_dup', 'quota_exceeded', 'hash_dup', 'window_probe_failed', 'eval_failed'] as const).map((k) => (
                      <button
                        type="button"
                        key={k}
                        className={`filter ${outcomeFilter === k ? 'selected' : ''}`}
                        onClick={() => setOutcomeFilter(k)}
                      >
                        {k === 'all' ? '全部' : outcomeLabels[k]}
                      </button>
                    ))}
                  </div>
                </div>
                <div className="table-scroll">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th className="numeric">#</th>
                        <th>表达式</th>
                        <th className="numeric">节点/深</th>
                        <th className="numeric">Train ICIR</th>
                        <th className="numeric">Val ICIR</th>
                        <th className="numeric">最大相关</th>
                        <th>结果</th>
                      </tr>
                    </thead>
                    <tbody>
                      {filteredElites.map((elite) => {
                        const clickable = elite.outcome === 'accepted' && elite.factor_id != null;
                        return (
                          <tr
                            key={elite.id}
                            className={clickable ? 'clickable-row' : undefined}
                            onClick={() => { if (clickable) setSelectedFactorId(elite.factor_id!); }}
                          >
                            <td className="numeric mono muted">{elite.elite_index + 1}</td>
                            <td className="mono" style={{ maxWidth: 320 }}>
                              <div className="truncate" title={elite.expr_toml}>{extractExpr(elite.expr_toml)}</div>
                            </td>
                            <td className="numeric mono muted">{elite.ast_nodes}/{elite.ast_depth}</td>
                            <td className="numeric mono">{elite.train_icir != null ? elite.train_icir.toFixed(2) : '—'}</td>
                            <td className="numeric mono">{elite.val_icir != null ? elite.val_icir.toFixed(2) : '—'}</td>
                            <td className="numeric mono">{elite.max_range_corr != null ? elite.max_range_corr.toFixed(2) : '—'}</td>
                            <td className={`nowrap ${gpOutcomeTone(elite.outcome)}`}>
                              {outcomeLabels[elite.outcome]}
                              {elite.outcome === 'gate1_failed' && qualityDiagnostics(elite.diagnostic_json).map(reason =>
                                <div key={reason}>{reason}</div>)}
                            </td>
                          </tr>
                        );
                      })}
                      {!filteredElites.length && (
                        <tr>
                          <td colSpan={7}>
                            <Empty>{detail.elites.length ? '当前筛选下暂无精英记录' : '演化完成后展示名人堂精英审计'}</Empty>
                          </td>
                        </tr>
                      )}
                    </tbody>
                  </table>
                </div>
              </section>
            </>
          )}
        </div>
      </Dialog>
      {selectedFactorId !== undefined && (
        <FactorDrawer
          id={selectedFactorId}
          market="cn_a"
          rangeContext={{ arenaId, arenaName: run?.mining_arena_name ?? `靶场 #${arenaId}` }}
          onClose={() => setSelectedFactorId(undefined)}
          onNavigate={setSelectedFactorId}
          onUpdated={() => { query.retry(); onChanged(); }}
          notify={notify}
        />
      )}
    </>
  );
}
