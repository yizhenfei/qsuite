import type { PhaseKind, StudyRecord } from '../api/types';
import type { StudySubview } from '../routes';

export const phases: { kind: PhaseKind; label: string; views: [StudySubview, string][] }[] = [
  { kind: 'factor_mining', label: '因子挖掘', views: [['mining-jobs', '挖掘任务'], ['mining-seeds', '因子同步'], ['mining-factors', '公式因子']] },
  { kind: 'factor_combine', label: '因子合成', views: [['combine-sets', '因子集'], ['combine-jobs', '合成任务'], ['combine-models', '组合模型'], ['combine-importance', '特征重要性']] },
  { kind: 'strategy_backtest', label: '策略回测', views: [['backtest-runs', '回测记录'], ['backtest-compare', '回测对比']] },
  { kind: 'holdout_audit', label: '样本外验收', views: [['audit', '样本外验收']] },
];

export function phaseSeq(study: StudyRecord, kind: PhaseKind) {
  return study.phases.find((p) => p.phase_kind === kind)?.segment_seq;
}

export function canSyncStudyFactors(study: StudyRecord) {
  if (study.status !== 'active') return false;
  const miningSeq = phaseSeq(study, 'factor_mining');
  if (miningSeq != null) return miningSeq === study.current_segment_seq;
  return phaseSeq(study, 'factor_combine') === study.current_segment_seq;
}

export function phaseLabels(study: StudyRecord, seq: number) {
  return phases.filter((p) => phaseSeq(study, p.kind) === seq).map((p) => p.label).join(' · ');
}

export function currentStep(study: StudyRecord) {
  const name = study.segments.find((s) => s.seq === study.current_segment_seq)!.name;
  if (study.status === 'completed') return '已完成全部阶段';
  if (study.status === 'voided') return '作废于' + name;
  return name + ' · ' + phaseLabels(study, study.current_segment_seq);
}

export function resolveSubview(study: StudyRecord, requested?: StudySubview): StudySubview {
  if (requested === 'overview') return requested;
  const parent = phases.find((p) => p.views.some(([key]) => key === requested));
  const seq = parent && phaseSeq(study, parent.kind);
  if (requested && seq && seq <= study.current_segment_seq) return requested;
  if (study.status === 'voided') return 'overview';
  if (study.status === 'completed') return phaseSeq(study, 'holdout_audit') ? 'audit' : 'overview';
  return phases.find((p) => phaseSeq(study, p.kind) === study.current_segment_seq)?.views[0][0] ?? 'overview';
}
