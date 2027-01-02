import { useCallback, useEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import type { MarketDomain, PhaseKind, ServiceStatus, StudyDetail, StudySegment, TaskKind } from '../api/types';
import { barIntervalLabel, cryptoInstrumentLabel } from './crypto';
import { STUDY_FEE_INPUT_ATTRS, defaultStudyFeeBps, formatStudyFeeBps, parseStudyFeeBps } from './studyFee';
import { taskKinds } from './taskLabels';
import type { FactorTab, JobTab, StudyRoute, StudySubview } from '../routes';
import { Dialog, Empty, ErrorText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { canSyncStudyFactors, currentStep, phaseLabels, phaseSeq, resolveSubview, studyPhases } from './study';
import FactorSetsView from './FactorSetsView';
import CombineJobsView from './CombineJobsView';
import CombineModelsView from './CombineModelsView';
import CombineImportanceView from './CombineImportanceView';
import NewCombineModal from './NewCombineModal';
import type { CombineModalDraft } from './combine';
import type { StudyCombineRunRecord } from '../api/types';
import { useStudyLabels } from './studyLabels';
import FactorsView from './FactorsView';
import StudySeedsView, { isActiveSyncRun } from './StudySeedsView';
import StudyBacktestsView from './StudyBacktestsView';
import StudyBacktestCompareView from './StudyBacktestCompareView';
import StudySignalAuditView from './StudySignalAuditView';
import StudyBacktestAuditView from './StudyBacktestAuditView';

function Lock() {
  return <svg width="15" height="15" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="1.5" aria-hidden="true">
    <rect x="4" y="8" width="12" height="10" rx="2" />
    <path d="M6.5 8V5.5a3.5 3.5 0 0 1 7 0V8M10 12v2" />
  </svg>;
}

function range(segment: StudySegment) {
  return `${segment.start_date} ~ ${segment.end_date ?? '最新'}`;
}

function Overview({ detail, canSync, syncBusy, hasActiveSync, onSync, onVoid, onUpdated, notify }: {
  detail: StudyDetail;
  canSync: boolean;
  syncBusy: boolean;
  hasActiveSync: boolean;
  onSync: () => void;
  onVoid: () => void;
  onUpdated: (detail: StudyDetail) => void;
  notify: Notify;
}) {
  const { study } = detail;
  const labels = useStudyLabels();
  const canEditFee = detail.is_draft && study.status === 'active';
  const [editingFee, setEditingFee] = useState(false);
  const [feeInput, setFeeInput] = useState(String(study.fee_bps ?? defaultStudyFeeBps(study.market)));
  const [feeBusy, setFeeBusy] = useState(false);
  const [feeError, setFeeError] = useState<string>();

  useEffect(() => {
    setEditingFee(false);
    setFeeInput(String(study.fee_bps ?? defaultStudyFeeBps(study.market)));
    setFeeError(undefined);
  }, [study.id, study.fee_bps, study.market, detail.is_draft]);

  async function saveFee() {
    const parsed = parseStudyFeeBps(feeInput);
    if (!parsed.ok) {
      setFeeError(parsed.error);
      return;
    }
    setFeeBusy(true);
    setFeeError(undefined);
    try {
      const updated = await api.updateStudy(study.id, { fee_bps: parsed.value });
      setEditingFee(false);
      onUpdated(updated);
      notify(`已更新单边手续费率为 ${parsed.value} bps`, 'green');
    } catch (cause) {
      setFeeError(errorMessage(cause));
    } finally {
      setFeeBusy(false);
    }
  }

  const fields = study.market === 'crypto' ? [
    ['交易标的', cryptoInstrumentLabel(study.universe)],
    ['K 线周期', barIntervalLabel(study.bar_interval)],
    ['基准标的', cryptoInstrumentLabel(study.benchmark)],
    ['成交价口径', labels.exec_price(study.exec_price, 'crypto')],
  ] : [
    ['股票池', labels.universe(study.universe)],
    ['基准指数', labels.benchmark(study.benchmark)],
    ['中性化方式', labels.neutralize(study.neutralize)],
    ['成交价口径', labels.exec_price(study.exec_price, 'cn_a')],
  ];
  return <section className="view" aria-label="概览">
    {canSync && (
      <div className="toolbar">
        <span className="muted">
          课题原料池 <span className="mono">{detail.evaluated_expr_count}</span> 个公式因子
          {(detail.accepted_gru_count ?? 0) > 0 && <> · <span className="mono">{detail.accepted_gru_count}</span> 个 GRU 模型</>}
          {detail.pending_sync_count > 0 && <> · 待同步 <span className="mono">+{detail.pending_sync_count}</span></>}
          {(detail.firewall_blocked_count ?? 0) > 0 && <> · 时间防火墙已过滤 <span className="mono">{detail.firewall_blocked_count}</span> 项</>}
        </span>
        <button type="button" className="button primary" disabled={syncBusy || hasActiveSync} onClick={onSync}>
          {hasActiveSync ? '正在同步…' : syncBusy ? '启动中…' : detail.pending_sync_count > 0 ? `同步全局因子 (+${detail.pending_sync_count})` : '同步全局因子'}
        </button>
      </div>
    )}
    <div className="factor-grid">
      {fields.map(([label, value]) => <dl className="surface factor-card" key={label}>
        <dt className="muted">{label}</dt><dd className="mono">{value}</dd>
      </dl>)}
      <dl className="surface factor-card">
        <dt className="muted">单边手续费率</dt>
        <dd className="mono">
          {canEditFee && editingFee ? (
            <div className="form-stack">
              <input
                aria-label="单边手续费率 (bps)"
                className="mono"
                disabled={feeBusy}
                {...STUDY_FEE_INPUT_ATTRS}
                value={feeInput}
                onChange={(e) => setFeeInput(e.target.value)}
              />
              <div className="toolbar">
                <button type="button" className="button primary" disabled={feeBusy} onClick={() => void saveFee()}>
                  {feeBusy ? '保存中…' : '保存'}
                </button>
                <button type="button" className="button muted" disabled={feeBusy} onClick={() => {
                  setEditingFee(false);
                  setFeeInput(String(study.fee_bps ?? defaultStudyFeeBps(study.market)));
                  setFeeError(undefined);
                }}>取消</button>
              </div>
              <ErrorText message={feeError} />
            </div>
          ) : (
            <>
              {formatStudyFeeBps(study.fee_bps, study.market)}
              {canEditFee && (
                <>
                  {' '}
                  <button type="button" className="text-button muted" onClick={() => setEditingFee(true)}>修改</button>
                </>
              )}
            </>
          )}
        </dd>
      </dl>
    </div>
    <div className="surface table-scroll">
      <table className="data-table">
        <thead><tr><th>样本段</th><th>时间区间</th><th>绑定环节</th><th>状态</th></tr></thead>
        <tbody>{study.segments.map((s) => <tr key={s.seq}>
          <td>{s.name}</td><td className="mono nowrap">{range(s)}</td><td>{phaseLabels(study, s.seq)}</td>
          <td>{s.seq > study.current_segment_seq ? <span className="icon-label muted nowrap"><Lock />未开启</span>
            : s.seq === study.current_segment_seq && study.status === 'active'
              ? <span className="icon-label nowrap"><span className="dot blue" />当前样本段</span>
              : <span className="icon-label nowrap"><span className="dot green" />已定版</span>}</td>
        </tr>)}</tbody>
      </table>
    </div>
    {study.status === 'active' && <button className="text-button muted void-study" onClick={onVoid}>作废此课题…</button>}
  </section>;
}

type Action = 'advance' | 'completed' | 'voided';

function AdvanceStudyDialog({ detail, action, current, next, onClose, onSuccess }: {
  detail: StudyDetail;
  action: Action;
  current: StudySegment;
  next?: StudySegment;
  onClose: () => void;
  onSuccess: (detail: StudyDetail) => void;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const titles = { advance: '确认推进至下一阶段？', completed: '确认完成此课题？', voided: '确认作废此课题？' };
  const labels = { advance: '确认推进', completed: '完成课题', voided: '确认作废' };

  async function confirm() {
    setBusy(true);
    setError(undefined);
    try {
      onSuccess(action === 'advance' ? await api.advanceStudy(detail.study.id)
        : await api.updateStudy(detail.study.id, { status: action }));
    } catch (cause) {
      setError(errorMessage(cause));
      setBusy(false);
    }
  }

  const activeKinds: TaskKind[] = ['mining', 'seed', 'factor_set', 'factor_eval', 'segment_eval', 'combine', 'gru', 'backtest'];
  const affectedSummary = activeKinds
    .map((k) => [k, detail.active_task_counts?.[k] ?? 0] as const)
    .filter(([, count]) => count > 0)
    .map(([k, count]) => `${taskKinds[k]} ${count}`)
    .join('、');

  return <Dialog title={titles[action]} busy={busy} onClose={onClose}>
    <div className="dialog-body form-stack">
      {action === 'advance' && next && <>
        <p>「{current.name}」将定版，环节产出转为只读。推进后将开启「{next.name}」（{range(next)}）。此操作不可撤销。</p>
        {detail.advance_warnings.map((w) => <div key={w.code} className="study-warning amber">{w.message}</div>)}
      </>}
      {action === 'voided' && (
        <p>
          作废「{detail.study.name}」将异步取消受影响的课题在途任务
          {affectedSummary ? `（${affectedSummary}）` : '（当前无活跃任务）'}
          ，全局挖掘任务不受影响。此操作不可撤销。
        </p>
      )}
      {action === 'completed' && <>
        <p>完成后「{current.name}」将定版，课题转为只读。</p>
        {detail.complete_warnings?.map((w) => <div key={w.code} className="study-warning amber">{w.message}</div>)}
      </>}
      <ErrorText message={error} />
    </div>
    <footer className="dialog-footer">
      <button className="button muted" disabled={busy} onClick={onClose}>取消</button>
      <button className={action === 'voided' ? 'button danger' : 'button primary'} disabled={busy}
        onClick={confirm}>{busy ? '处理中…' : labels[action]}</button>
    </footer>
  </Dialog>;
}

interface Props {
  route: StudyRoute;
  openLibrary: () => void;
  onCompare: (ids: number[]) => void;
  onStudyLoaded: (name: string, market?: MarketDomain) => void;
  onSubviewChange: (view: StudySubview, options?: { replace: boolean }) => void;
  onJobTabChange: (tab: JobTab) => void;
  onFactorTabChange: (tab: FactorTab) => void;
  status?: ServiceStatus;
  pending: number;
  openMaintenance: () => void;
  notify: Notify;
  refreshStatus: () => void;
}

export default function StudyWorkspaceView({ route, onStudyLoaded, onSubviewChange,
  onFactorTabChange, notify, refreshStatus, openLibrary, onCompare }: Props) {
  const [draft, setDraft] = useState<CombineModalDraft>();
  const [submitted, setSubmitted] = useState<StudyCombineRunRecord>();
  const [openModel, setOpenModel] = useState<number>();
  const [importance, setImportance] = useState<number>();
  const [poll, setPoll] = useState(true);
  const [action, setAction] = useState<Action>();
  const [syncBusy, setSyncBusy] = useState(false);
  const [seedRevision, setSeedRevision] = useState(0);
  const [seedPoll, setSeedPoll] = useState(false);
  const prevActiveSyncIds = useRef<Set<number>>(new Set());
  const [expandedPhase, setExpandedPhase] = useState<PhaseKind | null>(null);

  const read = useCallback((signal: AbortSignal) => api.study(route.studyId, signal), [route.studyId]);
  const query = useQuery(read, { interval: poll ? 5000 : undefined });
  const detail = query.data;
  const study = detail?.study;
  const view = study && resolveSubview(study, route.subview);

  const readSeedRuns = useCallback(
    (signal: AbortSignal) => api.studySeedRuns(route.studyId, signal),
    [route.studyId],
  );
  const seedQuery = useQuery(readSeedRuns, {
    refresh: seedRevision,
    interval: seedPoll ? 2000 : undefined,
  });
  const seedRuns = seedQuery.data ?? [];
  const activeSyncRun = seedRuns.find(isActiveSyncRun);

  useEffect(() => {
    setSeedPoll(Boolean(activeSyncRun));
    const currentActive = new Set(seedRuns.filter(isActiveSyncRun).map((r) => r.id));
    let completedRun = undefined;
    for (const id of prevActiveSyncIds.current) {
      if (!currentActive.has(id)) {
        const finished = seedRuns.find((r) => r.id === id);
        if (finished?.status === 'completed') completedRun = finished;
      }
    }
    prevActiveSyncIds.current = currentActive;
    if (completedRun) {
      setSeedRevision((v) => v + 1);
      query.retry();
      refreshStatus();
      notify(
        completedRun.synced_count > 0
          ? `全局因子同步完成，新增同步 +${completedRun.synced_count} 项`
          : '全局因子同步完成，当前课题原料池已是最新',
        'green',
      );
    }
  }, [seedRuns, activeSyncRun, query, refreshStatus, notify]);

  useEffect(() => {
    if (study) {
      setPoll(study.status === 'active');
      onStudyLoaded(study.name, study.market);
    }
  }, [study?.name, study?.status, onStudyLoaded]);
  useEffect(() => {
    if (view && view !== route.subview) onSubviewChange(view, { replace: true });
  }, [view, route.subview, onSubviewChange]);
  useEffect(() => {
    if (!study) return;
    const parent = studyPhases(study).find((p) => p.views.length > 1 && p.views.some(([key]) => key === view));
    setExpandedPhase(parent?.kind ?? null);
  }, [study, view]);
  useEffect(() => {
    setAction(undefined);
    setDraft(undefined);
  }, [study?.current_segment_seq, study?.status]);

  useEffect(() => {
    if (view !== 'combine-models') setOpenModel(undefined);
    if (view !== 'combine-importance') setImportance(undefined);
    if (view !== 'combine-jobs') setSubmitted(undefined);
  }, [view]);

  if (!study || !detail || !view) return query.loading ? <Empty>正在加载课题…</Empty>
    : <ErrorText message={query.error} retry={query.retry} />;

  const current = study.segments.find((s) => s.seq === study.current_segment_seq)!;
  const next = study.segments.find((s) => s.seq === current.seq + 1);
  const active = study.status === 'active';
  const navPhases = studyPhases(study);
  const hasBacktestPhase = phaseSeq(study, 'strategy_backtest') != null;
  const hasScreeningPhase = phaseSeq(study, 'factor_screening') != null;
  const canSync = canSyncStudyFactors(study);
  const canManageSets = active && phaseSeq(study, 'factor_screening') === current.seq;
  const combineUnlocked = (phaseSeq(study, 'factor_combine') ?? Infinity) <= current.seq;
  const canCombine = active && phaseSeq(study, 'factor_combine') === current.seq;
  const combineProps = { study, canCombine, notify, onCreate: setDraft, onMutated: query.retry };

  function changed(updated: StudyDetail) {
    setAction(undefined);
    query.update(() => updated);
    query.retry();
    seedQuery.retry();
    refreshStatus();
    onSubviewChange(resolveSubview(updated.study), { replace: true });
    notify(updated.study.status === 'voided' ? '课题已作废' : updated.study.status === 'completed'
      ? '课题已完成' : `已推进至 ${next?.name}`);
  }

  async function startSync(openSyncTab: boolean) {
    if (!study || syncBusy || activeSyncRun) return;
    setSyncBusy(true);
    try {
      const run = await api.seedStudy(study.id, { auto_curate: true });
      setSeedRevision((v) => v + 1);
      seedQuery.retry();
      query.retry();
      refreshStatus();
      if (openSyncTab && hasScreeningPhase) onSubviewChange('screening-seeds');
      notify(`已启动全局因子同步任务 #${run.id}`, 'green');
    } catch (cause) {
      notify(`启动因子同步失败 · ${errorMessage(cause)}`, 'red');
    } finally {
      setSyncBusy(false);
    }
  }

  function refreshSeeds() {
    setSeedRevision((v) => v + 1);
    seedQuery.retry();
    query.retry();
    refreshStatus();
  }

  return <div className="study-workspace">
    <aside className="surface study-sidebar">
      <div className="study-stage">
        <span className="muted">当前阶段</span>
        <strong>{current.name}</strong>
        {active ? <button className="button" onClick={() => setAction(next ? 'advance' : 'completed')}>
          {next ? `推进至 ${next.name} →` : '完成课题'}
        </button> : <span className="icon-label"><span className={study.status === 'completed' ? 'dot green' : 'dot muted'} />
          {currentStep(study)}</span>}
      </div>
      <nav className="study-menu" aria-label="研究环节">
        <button aria-current={view === 'overview' ? 'page' : undefined} onClick={() => onSubviewChange('overview')}>概览</button>
        {navPhases.map(({ kind, label, views }) => {
          const seq = phaseSeq(study, kind);
          if (!seq) return null;
          const locked = seq > current.seq;
          const leaf = views.length === 1;
          const expanded = !locked && !leaf && expandedPhase === kind;
          const target = kind === 'holdout_audit' && hasBacktestPhase ? 'audit' : views[0][0];
          const segment = study.segments.find((s) => s.seq === seq)!;
          return <div key={kind} className="phase-group">
            <button disabled={locked} title={locked ? `推进至「${segment.name}」后开启` : undefined}
              aria-expanded={leaf || locked ? undefined : expanded}
              aria-current={views.some(([key]) => key === view) && !expanded ? 'page' : undefined}
              onClick={() => {
                if (expanded) return setExpandedPhase(null);
                setExpandedPhase(leaf ? null : kind);
                onSubviewChange(target);
              }}>
              {label}
              {locked ? <Lock /> : !leaf && <span aria-hidden="true" className="muted">{expanded ? '▾' : '▸'}</span>}
            </button>
            {expanded && views.map(([key, title]) => <button className="phase-child" key={key}
              aria-current={view === key ? 'page' : undefined} onClick={() => onSubviewChange(key)}>{title}</button>)}
          </div>;
        })}
      </nav>
    </aside>
    <div className="study-canvas view">
      <ErrorText message={query.error} retry={query.retry} />
      {view === 'overview' ? <Overview detail={detail} canSync={canSync} syncBusy={syncBusy}
        hasActiveSync={Boolean(activeSyncRun)} onSync={() => void startSync(true)} onVoid={() => setAction('voided')}
        onUpdated={(updated) => { query.update(() => updated); query.retry(); }} notify={notify} />
        : view === 'backtest-runs' ? <StudyBacktestsView key={current.seq} study={study} openLibrary={openLibrary} onCompare={onCompare} />
        : view === 'backtest-compare' ? <StudyBacktestCompareView study={study} compareIds={route.compareIds} />
        : view === 'screening-seeds' ? <StudySeedsView
          study={study} runs={seedRuns} loading={seedQuery.loading} error={seedQuery.error} onRetryQuery={seedQuery.retry}
          evaluatedExprCount={detail.evaluated_expr_count} pendingSyncCount={detail.pending_sync_count}
          firewallBlockedCount={detail.firewall_blocked_count ?? 0}
          canSync={canSync} syncBusy={syncBusy} onStartSync={() => void startSync(false)}
          onOpenFactorSets={hasScreeningPhase || combineUnlocked ? () => onSubviewChange('screening-sets') : undefined}
          onMutated={refreshSeeds} notify={notify} />
        : view === 'screening-factors' ? <FactorsView key={study.id} study={study} statusTab={route.factorTab === 'all' ? undefined : route.factorTab}
          onStatusTabChange={(tab) => onFactorTabChange(tab ?? 'all')}
          onSeed={canSync && !activeSyncRun && !syncBusy ? () => void startSync(true) : undefined}
          refreshKey={seedRevision} notify={notify} onMutated={query.retry} />
        : view === 'screening-sets' ? <FactorSetsView study={study}
          evaluatedExprCount={detail.evaluated_expr_count} acceptedExprCount={detail.accepted_expr_count}
          pendingSyncCount={detail.pending_sync_count}
          canManageSets={canManageSets} canSync={canSync}
          syncBusy={syncBusy} activeSyncRun={activeSyncRun} onStartSync={() => void startSync(false)}
          canCombine={canCombine} notify={notify} onMutated={query.retry}
          onStartCombine={(factorSetId) => setDraft({ factorSetId })} />
        : view === 'combine-jobs' ? <CombineJobsView {...combineProps} key={submitted?.id} submitted={submitted}
          onModel={(id) => { setOpenModel(id); onSubviewChange('combine-models'); }} />
        : view === 'combine-models' ? <CombineModelsView {...combineProps} key={current.seq} targetModelId={openModel}
          onImportance={(id) => { setImportance(id); onSubviewChange('combine-importance'); }} />
        : view === 'combine-importance' ? <CombineImportanceView {...combineProps} targetModelId={importance} />
        : view === 'audit-signals' ? <StudySignalAuditView study={study} evalStatus={detail.holdout_eval_status}
          notify={notify} onMutated={query.retry} />
        : view === 'audit' ? (hasBacktestPhase
          ? <StudyBacktestAuditView study={study} notify={notify} onMutated={query.retry} />
          : <StudySignalAuditView study={study} evalStatus={detail.holdout_eval_status}
              notify={notify} onMutated={query.retry} />)
        : <section className="surface"><Empty>暂未提供 Web 界面，请通过命令行工具执行（后续专项建设）</Empty></section>}
    </div>
    {draft && canCombine && <NewCombineModal study={study} draft={draft} onClose={() => setDraft(undefined)}
      onSubmitted={(run) => {
        setDraft(undefined);
        setSubmitted(run);
        query.retry();
        onSubviewChange('combine-jobs');
        notify(`已提交合成任务 #${run.id}`, 'green');
      }} />}
    {action && active && <AdvanceStudyDialog detail={detail} current={current} next={next} action={action}
      onClose={() => setAction(undefined)} onSuccess={changed} />}
  </div>;
}
