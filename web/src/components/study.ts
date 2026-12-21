import type { PhaseKind, StudyRecord } from '../api/types';
import type { StudySubview } from '../routes';
import { phaseKindLabels } from './ConsoleUI';

export type StudyPhaseNav = { kind: PhaseKind; label: string; views: [StudySubview, string][] };

export const phases: StudyPhaseNav[] = [
  { kind: 'factor_screening', label: phaseKindLabels.factor_screening, views: [['screening-seeds', '因子同步'], ['screening-factors', '候选因子'], ['screening-sets', '因子集']] },
  { kind: 'factor_combine', label: phaseKindLabels.factor_combine, views: [['combine-jobs', '合成任务'], ['combine-models', '组合模型'], ['combine-importance', '特征重要性']] },
  { kind: 'strategy_backtest', label: phaseKindLabels.strategy_backtest, views: [['backtest-runs', '回测记录'], ['backtest-compare', '回测对比']] },
  { kind: 'holdout_audit', label: phaseKindLabels.holdout_audit, views: [['audit-signals', '信号验收'], ['audit', '策略验收']] },
];

export function studyPhases(study: StudyRecord): StudyPhaseNav[] {
  const hasBacktest = phaseSeq(study, 'strategy_backtest') != null;
  return phases.map((p) => (
    p.kind === 'holdout_audit' && !hasBacktest
      ? { ...p, views: [['audit', '样本外验收']] }
      : p
  ));
}

export function phaseSeq(study: StudyRecord, kind: PhaseKind) {
  return study.phases.find((p) => p.phase_kind === kind)?.segment_seq;
}

export function canSyncStudyFactors(study: StudyRecord) {
  if (study.status !== 'active') return false;
  const screeningSeq = phaseSeq(study, 'factor_screening');
  if (screeningSeq != null) return screeningSeq === study.current_segment_seq;
  return phaseSeq(study, 'factor_combine') === study.current_segment_seq;
}

export function phaseLabels(study: StudyRecord, seq: number) {
  return phases.filter((p) => phaseSeq(study, p.kind) === seq).map((p) => p.label).join(' · ');
}

export function currentStepParts(study: StudyRecord): { segment: string; phases?: string; closed?: string } {
  const name = study.segments.find((s) => s.seq === study.current_segment_seq)!.name;
  if (study.status === 'completed') return { segment: name, closed: '已完成全部阶段' };
  if (study.status === 'voided') return { segment: name, closed: '作废于' + name };
  return { segment: name, phases: phaseLabels(study, study.current_segment_seq) };
}

export function currentStep(study: StudyRecord) {
  const parts = currentStepParts(study);
  if (parts.closed) return parts.closed;
  return parts.segment + ' · ' + (parts.phases ?? '');
}

export function resolveSubview(study: StudyRecord, requested?: StudySubview): StudySubview {
  if (requested === 'overview') return requested;
  const nav = studyPhases(study);
  if (requested === 'audit-signals' && phaseSeq(study, 'strategy_backtest') == null) {
    const holdoutSeq = phaseSeq(study, 'holdout_audit');
    if (holdoutSeq && holdoutSeq <= study.current_segment_seq) return 'audit';
  }
  const parent = nav.find((p) => p.views.some(([key]) => key === requested));
  const seq = parent && phaseSeq(study, parent.kind);
  if (requested && seq && seq <= study.current_segment_seq) return requested;
  if (study.status === 'voided') return 'overview';
  if (study.status === 'completed') return phaseSeq(study, 'holdout_audit') ? 'audit' : 'overview';
  const activePhase = nav.find((p) => phaseSeq(study, p.kind) === study.current_segment_seq);
  if (!activePhase) return 'overview';
  if (activePhase.kind === 'holdout_audit') return 'audit';
  return activePhase.views[0][0];
}
