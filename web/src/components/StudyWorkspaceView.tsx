import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { PhaseKind, ServiceStatus, StudyDetail, StudyRecord, StudySeedInput, StudySeedRunRecord, StudySegment } from '../api/types';
import type { FactorTab, JobTab, StudyRoute, StudySubview } from '../routes';
import { Dialog, Empty, ErrorText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { currentStep, phaseLabels, phases, phaseSeq, resolveSubview } from './study';
import JobsView from './JobsView';
import FactorsView from './FactorsView';
import StudySeedsView from './StudySeedsView';
import StudyBacktestsView from './StudyBacktestsView';
import StudyBacktestCompareView from './StudyBacktestCompareView';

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
  const fields = [['股票池', study.universe], ['基准指数', study.benchmark],
    ['行业中性化', study.neutralize], ['成交价口径', study.exec_price]];
  return <section className="view" aria-label="概览">
    {canSeed && (
      <div className="toolbar">
        <span className="muted">
          当前已采纳 <span className="mono">{detail.accepted_expr_count}</span> 个公式因子（共 <span className="mono">{detail.total_factor_count}</span> 项）
        </span>
        <button type="button" className="button primary" onClick={onSeed}>导入存量因子</button>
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
      {action === 'voided' && <p>作废「{detail.study.name}」将取消所有排队和运行中的挖掘任务。此操作不可撤销。</p>}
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
  const [minIr, setMinIr] = useState('0.80');
  const [minFitness, setMinFitness] = useState('0.25');
  const [minRankIc, setMinRankIc] = useState('0.015');
  const [maxTurnover, setMaxTurnover] = useState('1.20');
  const [maxCorr, setMaxCorr] = useState('0.60');
  const [minPositiveYearRatio, setMinPositiveYearRatio] = useState('0.60');
  const [minAutocorr, setMinAutocorr] = useState('');
  const [autoFlipSign, setAutoFlipSign] = useState(true);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const optionalNumber = (value: string) => value.trim() ? Number(value) : null;
    const ir = optionalNumber(minIr);
    const fitness = Number(minFitness);
    const rankIc = Number(minRankIc);
    const turnover = optionalNumber(maxTurnover);
    const corr = Number(maxCorr);
    const ratio = optionalNumber(minPositiveYearRatio);
    const autocorr = optionalNumber(minAutocorr);
    if (ir !== null && !Number.isFinite(ir)) {
      setError('请输入有效的最低 IR');
      return;
    }
    if (!minFitness.trim() || !Number.isFinite(fitness)) {
      setError('请输入有效的最低 Fitness');
      return;
    }
    if (!minRankIc.trim() || !Number.isFinite(rankIc) || rankIc < 0) {
      setError('最低 |RankIC| 需为非负数');
      return;
    }
    if (turnover !== null && (!Number.isFinite(turnover) || turnover < 0)) {
      setError('最大双边换手需为非负数');
      return;
    }
    if (!Number.isFinite(corr) || corr <= 0 || corr > 1) {
      setError('截面秩相关上限需在 (0, 1] 区间内');
      return;
    }
    if (ratio !== null && (!Number.isFinite(ratio) || ratio < 0 || ratio > 1)) {
      setError('正收益年份占比需在 [0, 1] 区间内');
      return;
    }
    if (autocorr !== null && (!Number.isFinite(autocorr) || autocorr < -1 || autocorr > 1)) {
      setError('日秩自相关下限需在 [-1, 1] 区间内');
      return;
    }
    const input: StudySeedInput = {
      auto_curate: true,
      min_ir: ir,
      max_two_sided_turnover: turnover,
      min_positive_year_ratio: ratio,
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
    <Dialog title="导入存量因子" busy={busy} onClose={onClose}>
      <form className="dialog-form" onSubmit={(event) => void submit(event)}>
        <div className="dialog-body form-stack">
          <p className="muted">
            将从全局代表因子池筛选适配 <span className="mono">{study.universe}</span> 的候选因子，并在「{segment.name}」（<span className="mono">{range(segment)}</span>）内执行正交化回测准入，严禁跨越当前样本段边界。
          </p>
          <div className="field-grid two">
            <label>
              最低 IR
              <input className="mono" type="number" step="any"
                disabled={busy} value={minIr} onChange={(e) => setMinIr(e.target.value)} />
            </label>
            <label>
              最低 Fitness
              <input className="mono" type="number" step="any" required
                disabled={busy} value={minFitness} onChange={(e) => setMinFitness(e.target.value)} />
            </label>
            <label>
              最低 |RankIC|
              <input className="mono" type="number" step="any" required min="0"
                disabled={busy} value={minRankIc} onChange={(e) => setMinRankIc(e.target.value)} />
            </label>
            <label>
              最大双边换手
              <input className="mono" type="number" step="any" min="0" placeholder="不限"
                disabled={busy} value={maxTurnover} onChange={(e) => setMaxTurnover(e.target.value)} />
            </label>
            <label>
              截面秩相关上限
              <input className="mono" type="number" step="any" required min="0" max="1"
                disabled={busy} value={maxCorr} onChange={(e) => setMaxCorr(e.target.value)} />
            </label>
            <label>
              正收益年份占比
              <input className="mono" type="number" step="any" min="0" max="1" placeholder="不限"
                disabled={busy} value={minPositiveYearRatio} onChange={(e) => setMinPositiveYearRatio(e.target.value)} />
            </label>
            <label>
              日秩自相关下限
              <input className="mono" type="number" step="any" min="-1" max="1" placeholder="如 0.85（不限）"
                disabled={busy} value={minAutocorr} onChange={(e) => setMinAutocorr(e.target.value)} />
            </label>
            <label className="check-label">
              <input type="checkbox" disabled={busy} checked={autoFlipSign}
                onChange={(e) => setAutoFlipSign(e.target.checked)} />
              <span>反向显著信号自动翻转符号后复评导入</span>
            </label>
          </div>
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
  openLibrary: () => void;
  onCompare: (ids: number[]) => void;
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
  onFactorTabChange, status, pending, openMaintenance, notify, refreshStatus, openLibrary, onCompare }: Props) {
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
  }, [study?.current_segment_seq, study?.status]);

  if (!study || !detail || !view) return query.loading ? <Empty>正在加载课题…</Empty>
    : <ErrorText message={query.error} retry={query.retry} />;

  const current = study.segments.find((s) => s.seq === study.current_segment_seq)!;
  const next = study.segments.find((s) => s.seq === current.seq + 1);
  const active = study.status === 'active';
  const canCreate = active && phaseSeq(study, 'factor_mining') === current.seq;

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
    notify(`已启动因子导入任务 #${run.id}，可在「因子导入」查看实时进度`, 'green');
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
        : view === 'backtest-runs' ? <StudyBacktestsView key={current.seq} study={study} openLibrary={openLibrary} onCompare={onCompare} />
        : view === 'backtest-compare' ? <StudyBacktestCompareView study={study} compareIds={route.compareIds} />
        : view === 'mining-jobs' ? <JobsView study={study} jobCounts={detail.job_counts} canCreate={canCreate}
          tab={route.jobTab} onTabChange={onJobTabChange} onMutated={query.retry} status={status} pending={pending}
          openMaintenance={openMaintenance} refreshStatus={refreshStatus} notify={notify} />
        : view === 'mining-seeds' ? <StudySeedsView study={study} canCreate={canCreate} refreshKey={seedRevision}
          onStartSeed={() => setSeeding(true)} onMutated={() => { setSeedRevision((v) => v + 1); query.retry(); refreshStatus(); }}
          notify={notify} />
        : view === 'mining-factors' ? <FactorsView study={study} statusTab={route.factorTab === 'all' ? undefined : route.factorTab}
          onStatusTabChange={(tab) => onFactorTabChange(tab ?? 'all')} onSeed={canCreate ? () => setSeeding(true) : undefined}
          refreshKey={seedRevision} notify={notify} onMutated={query.retry} />
        : <section className="surface"><Empty>暂未提供 Web 界面，请通过命令行工具执行（后续专项建设）</Empty></section>}
    </div>
    {action && active && <AdvanceStudyDialog detail={detail} current={current} next={next} action={action}
      onClose={() => setAction(undefined)} onSuccess={changed} />}
    {seeding && canCreate && <SeedStudyDialog study={study} segment={current}
      onClose={() => setSeeding(false)} onSuccess={seeded} />}
  </div>;
}
