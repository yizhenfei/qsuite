import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { PhaseKind, ServiceStatus, StudyDetail, StudyRecord, StudySeedInput, StudySeedRunRecord, StudySegment } from '../api/types';
import type { FactorTab, JobTab, StudyRoute, StudySubview } from '../routes';
import { Dialog, Empty, ErrorText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { currentStep, phaseLabels, phases, phaseSeq, resolveSubview } from './study';
import CombineJobsView from './CombineJobsView';
import CombineModelsView from './CombineModelsView';
import CombineImportanceView from './CombineImportanceView';
import NewCombineModal from './NewCombineModal';
import type { CombineModalDraft } from './combine';
import type { StudyCombineRunRecord } from '../api/types';
import { useStudyLabels } from './studyLabels';
import JobsView from './JobsView';
import FactorsView from './FactorsView';
import StudySeedsView from './StudySeedsView';

function Lock() {
  return <svg width="15" height="15" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="1.5" aria-hidden="true">
    <rect x="4" y="8" width="12" height="10" rx="2" />
    <path d="M6.5 8V5.5a3.5 3.5 0 0 1 7 0V8M10 12v2" />
  </svg>;
}

function range(segment: StudySegment) {
  return `${segment.start_date} ~ ${segment.end_date ?? '最新'}`;
}

function Overview({ detail, canSeed, onSeed, onVoid }: {
  detail: StudyDetail;
  canSeed: boolean;
  onSeed: () => void;
  onVoid: () => void;
}) {
  const { study } = detail;
  const labels = useStudyLabels();
  const fields = [['股票池', labels.universe(study.universe)], ['基准指数', labels.benchmark(study.benchmark)],
    ['行业中性化', labels.neutralize(study.neutralize)], ['成交价口径', labels.exec_price(study.exec_price)]];
  return <section className="view" aria-label="概览">
    {canSeed && (
      <div className="toolbar">
        <span className="muted">
          当前已采纳 <span className="mono">{detail.accepted_expr_count}</span> 个公式因子（共 <span className="mono">{detail.total_factor_count}</span> 项）
        </span>
        <button type="button" className="button primary" onClick={onSeed}>导入存量种子</button>
      </div>
    )}
    <div className="factor-grid">
      {fields.map(([label, value]) => <dl className="surface factor-card" key={label}>
        <dt className="muted">{label}</dt><dd className="mono">{value}</dd>
      </dl>)}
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

  return <Dialog title={titles[action]} busy={busy} onClose={onClose}>
    <div className="dialog-body form-stack">
      {action === 'advance' && next && <>
        <p>「{current.name}」将定版，环节产出转为只读。推进后将开启「{next.name}」（{range(next)}）。此操作不可撤销。</p>
        {detail.advance_warnings.map((w) => <div key={w.code} className="study-warning amber">{w.message}</div>)}
      </>}
      {action === 'voided' && <p>作废「{detail.study.name}」将取消所有排队和运行中的挖掘与合成任务。此操作不可撤销。</p>}
      {action === 'completed' && <p>完成后「{current.name}」将定版，课题转为只读。</p>}
      <ErrorText message={error} />
    </div>
    <footer className="dialog-footer">
      <button className="button muted" disabled={busy} onClick={onClose}>取消</button>
      <button className={action === 'voided' ? 'button danger' : 'button primary'} disabled={busy}
        onClick={confirm}>{busy ? '处理中…' : labels[action]}</button>
    </footer>
  </Dialog>;
}

function SeedStudyDialog({ study, segment, onClose, onSuccess }: {
  study: StudyRecord;
  segment: StudySegment;
  onClose: () => void;
  onSuccess: (run: StudySeedRunRecord) => void;
}) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const [maxCorr, setMaxCorr] = useState('0.70');
  const [minFitness, setMinFitness] = useState('1.0');
  const [minRankIc, setMinRankIc] = useState('0.02');
  const [minAutocorr, setMinAutocorr] = useState('');
  const [autoFlipSign, setAutoFlipSign] = useState(true);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const corr = Number(maxCorr);
    const fitness = Number(minFitness);
    const rankIc = Number(minRankIc);
    if (!Number.isFinite(corr) || corr <= 0 || corr > 1) {
      setError('相关性上限需在 (0, 1] 区间内');
      return;
    }
    if (!Number.isFinite(fitness) || !Number.isFinite(rankIc) || rankIc < 0) {
      setError('请输入有效的最低 Fitness 与最低 RankIC 阈值');
      return;
    }
    let autocorr: number | null = null;
    if (minAutocorr.trim() !== '') {
      const parsed = Number(minAutocorr);
      if (!Number.isFinite(parsed) || parsed < -1 || parsed > 1) {
        setError('日秩自相关下限需在 [-1, 1] 区间内');
        return;
      }
      autocorr = parsed;
    }
    const input: StudySeedInput = {
      auto_curate: true,
      max_abs_rank_corr: corr,
      min_fitness: fitness,
      min_rank_ic_mean: rankIc,
      min_autocorr: autocorr,
      auto_flip_sign: autoFlipSign,
    };
    setBusy(true);
    setError(undefined);
    try {
      onSuccess(await api.seedStudy(study.id, input));
    } catch (cause) {
      setError(errorMessage(cause));
      setBusy(false);
    }
  }

  return (
    <Dialog title="导入存量种子因子" busy={busy} onClose={onClose}>
      <form className="dialog-form" onSubmit={(event) => void submit(event)}>
        <div className="dialog-body form-stack">
          <p className="muted">
            将从全局代表因子池筛选适配 <span className="mono">{study.universe}</span> 的候选种子，并在「{segment.name}」（<span className="mono">{range(segment)}</span>）内执行正交化回测准入，严禁跨越当前样本段边界。
          </p>
          <div className="field-grid two">
            <label>
              截面秩相关上限
              <input className="mono" type="number" step="0.01" min="0.05" max="1"
                disabled={busy} value={maxCorr} onChange={(e) => setMaxCorr(e.target.value)} />
            </label>
            <label>
              最低 Fitness
              <input className="mono" type="number" step="0.1"
                disabled={busy} value={minFitness} onChange={(e) => setMinFitness(e.target.value)} />
            </label>
            <label>
              最低 |RankIC|
              <input className="mono" type="number" step="0.005" min="0"
                disabled={busy} value={minRankIc} onChange={(e) => setMinRankIc(e.target.value)} />
            </label>
            <label>
              日秩自相关下限（选填）
              <input className="mono" type="number" step="0.05" min="-1" max="1" placeholder="如 0.85（控制低换手）"
                disabled={busy} value={minAutocorr} onChange={(e) => setMinAutocorr(e.target.value)} />
            </label>
          </div>
          <label className="check-label">
            <input type="checkbox" disabled={busy} checked={autoFlipSign}
              onChange={(e) => setAutoFlipSign(e.target.checked)} />
            <span>反向显著信号自动翻转符号后复评导入</span>
          </label>
          <ErrorText message={error} />
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
          <button type="submit" className="button primary" disabled={busy}>
            {busy ? '正在提交…' : '开始导入'}
          </button>
        </footer>
      </form>
    </Dialog>
  );
}

interface Props {
  route: StudyRoute;
  onStudyLoaded: (name: string) => void;
  onSubviewChange: (view: StudySubview, options?: { replace: boolean }) => void;
  onJobTabChange: (tab: JobTab) => void;
  onFactorTabChange: (tab: FactorTab) => void;
  status?: ServiceStatus;
  pending: number;
  openMaintenance: () => void;
  notify: Notify;
  refreshStatus: () => void;
}

export default function StudyWorkspaceView({ route, onStudyLoaded, onSubviewChange, onJobTabChange,
  onFactorTabChange, status, pending, openMaintenance, notify, refreshStatus }: Props) {
  const [draft, setDraft] = useState<CombineModalDraft>();
  const [submitted, setSubmitted] = useState<StudyCombineRunRecord>();
  const [openModel, setOpenModel] = useState<number>();
  const [importance, setImportance] = useState<number>();
  const [poll, setPoll] = useState(true);
  const [action, setAction] = useState<Action>();
  const [seeding, setSeeding] = useState(false);
  const [seedRevision, setSeedRevision] = useState(0);
  const [expandedPhase, setExpandedPhase] = useState<PhaseKind | null>(null);
  const read = useCallback((signal: AbortSignal) => api.study(route.studyId, signal), [route.studyId]);
  const query = useQuery(read, { interval: poll ? 5000 : undefined });
  const detail = query.data;
  const study = detail?.study;
  const view = study && resolveSubview(study, route.subview);

  useEffect(() => {
    if (study) {
      setPoll(study.status === 'active');
      onStudyLoaded(study.name);
    }
  }, [study?.name, study?.status, onStudyLoaded]);
  useEffect(() => {
    if (view && view !== route.subview) onSubviewChange(view, { replace: true });
  }, [view, route.subview, onSubviewChange]);
  useEffect(() => {
    const parent = phases.find((p) => p.views.length > 1 && p.views.some(([key]) => key === view));
    setExpandedPhase(parent?.kind ?? null);
  }, [view]);
  useEffect(() => {
    setAction(undefined);
    setSeeding(false);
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
  const canCreate = active && phaseSeq(study, 'factor_mining') === current.seq;

  const canCombine = active && phaseSeq(study, 'factor_combine') === current.seq;
  const combineProps = { study, canCombine, notify, onCreate: setDraft, onMutated: query.retry };

  function changed(updated: StudyDetail) {
    setAction(undefined);
    query.update(() => updated);
    query.retry();
    refreshStatus();
    onSubviewChange(resolveSubview(updated.study), { replace: true });
    notify(updated.study.status === 'voided' ? '课题已作废' : updated.study.status === 'completed'
      ? '课题已完成' : `已推进至 ${next?.name}`);
  }

  function seeded(run: StudySeedRunRecord) {
    setSeeding(false);
    setSeedRevision((v) => v + 1);
    query.retry();
    refreshStatus();
    onSubviewChange('mining-seeds');
    notify(`已启动种子导入任务 #${run.id}，可在「种子导入」查看实时进度`, 'green');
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
        {phases.map(({ kind, label, views }) => {
          const seq = phaseSeq(study, kind);
          if (!seq) return null;
          const locked = seq > current.seq;
          const leaf = views.length === 1;
          const expanded = !locked && !leaf && expandedPhase === kind;
          const target = views[0][0];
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
      {view === 'overview' ? <Overview detail={detail} canSeed={canCreate} onSeed={() => setSeeding(true)} onVoid={() => setAction('voided')} />
        : view === 'mining-jobs' ? <JobsView study={study} jobCounts={detail.job_counts} canCreate={canCreate}
          tab={route.jobTab} onTabChange={onJobTabChange} onMutated={query.retry} status={status} pending={pending}
          openMaintenance={openMaintenance} refreshStatus={refreshStatus} notify={notify} />
        : view === 'mining-seeds' ? <StudySeedsView study={study} canCreate={canCreate} refreshKey={seedRevision}
          onStartSeed={() => setSeeding(true)} onMutated={() => { setSeedRevision((v) => v + 1); query.retry(); refreshStatus(); }}
          notify={notify} />
        : view === 'mining-factors' ? <FactorsView study={study} statusTab={route.factorTab === 'all' ? undefined : route.factorTab}
          onStatusTabChange={(tab) => onFactorTabChange(tab ?? 'all')} onSeed={canCreate ? () => setSeeding(true) : undefined}
          refreshKey={seedRevision} notify={notify} onMutated={query.retry} />
        : view === 'combine-jobs' ? <CombineJobsView {...combineProps} key={submitted?.id} submitted={submitted}
          onModel={(id) => { setOpenModel(id); onSubviewChange('combine-models'); }} />
        : view === 'combine-models' ? <CombineModelsView {...combineProps} key={current.seq} targetModelId={openModel}
          onImportance={(id) => { setImportance(id); onSubviewChange('combine-importance'); }} />
        : view === 'combine-importance' ? <CombineImportanceView {...combineProps} targetModelId={importance} />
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
    {seeding && canCreate && <SeedStudyDialog study={study} segment={current}
      onClose={() => setSeeding(false)} onSuccess={seeded} />}
  </div>;
}
