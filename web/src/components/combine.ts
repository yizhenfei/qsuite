import { api } from '../api/client';
import type { CombineConfig, FactorListItem, StudyRecord } from '../api/types';
import type { Notify } from './ui';

export const targets = { cs_rank: '截面收益排名', excess_return: '截面超额收益' };
export const preprocessing = { cs_zscore: '缩尾标准化', cs_rank: '截面排名', none: '不处理（原始值）' };
export const windows = { rolling: '滚动窗口', expanding: '扩展窗口' };
export const objectives = { regression: '均方误差', huber: '抗噪回归 (Huber)' };

export interface CombineModalDraft {
  baseFactorId?: number | null;
  baseFactorFeatureIds?: number[];
  initialFeatureIds?: number[];
  initialConfig?: CombineConfig;
  initialName?: string;
  initialDescription?: string;
}

export interface CombineViewProps {
  study: StudyRecord;
  canCombine: boolean;
  onCreate: (draft: CombineModalDraft) => void;
  notify: Notify;
  onMutated: () => void;
}

export async function loadFactors(studyId: number, kind: 'expr' | 'lgbm', signal: AbortSignal) {
  const rows: FactorListItem[] = [];
  do {
    const page = await api.factors({
      study_id: studyId, kind, status: kind === 'expr' ? 'accepted' : undefined,
      sort: 'ir', order: 'desc', limit: 200, offset: rows.length,
    }, signal);
    rows.push(...page.items);
    if (!page.items.length || rows.length >= page.total) break;
  } while (!signal.aborted);
  return rows;
}

export function toggleId(ids: Set<number>, id: number) {
  const next = new Set(ids);
  if (next.has(id)) next.delete(id);
  else next.add(id);
  return next;
}
