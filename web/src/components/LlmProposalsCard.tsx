import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { ApiRequestError, api } from '../api/client';
import type { LlmMiningProposalRecord } from '../api/types';
import { Dialog, ErrorText, dateLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

export function formatProposalModel(proposal: LlmMiningProposalRecord): string {
  if (!proposal.requested_model_display_name) return '模型已失效';
  const provider = proposal.requested_provider_name?.trim();
  const base = provider
    ? `${provider} · ${proposal.requested_model_display_name}`
    : proposal.requested_model_display_name;
  return proposal.requested_model_id == null ? `${base}（默认）` : base;
}

export function formatReasoningEffort(proposal: LlmMiningProposalRecord): string {
  if (proposal.reasoning_effort) return proposal.reasoning_effort;
  if (proposal.effective_reasoning_effort) return `${proposal.effective_reasoning_effort}（默认）`;
  return '—';
}

export function formatTemperature(proposal: LlmMiningProposalRecord): string {
  if (proposal.temperature != null) return String(proposal.temperature);
  if (proposal.effective_temperature != null) return `${proposal.effective_temperature}（默认）`;
  return '不支持';
}

export function formatBatchSize(proposal: LlmMiningProposalRecord): string {
  if (proposal.batch_size != null) return String(proposal.batch_size);
  return `${proposal.effective_batch_size}（默认）`;
}

export function formatRounds(proposal: LlmMiningProposalRecord): string {
  if (proposal.max_rounds != null) return `${proposal.effective_max_rounds} 轮`;
  return `自动（${proposal.effective_max_rounds} 轮）`;
}

export function formatConstraints(proposal: LlmMiningProposalRecord): string | null {
  const turnover = proposal.effective_max_two_sided_turnover ?? proposal.max_two_sided_turnover;
  const nodes = proposal.effective_max_ast_nodes ?? proposal.max_ast_nodes;
  const depth = proposal.effective_max_ast_depth ?? proposal.max_ast_depth;
  const autoFlipDisabled = proposal.effective_auto_flip_sign === false || proposal.auto_flip_sign === false;
  const minCorrVol = proposal.effective_min_corr_vol ?? proposal.min_corr_vol;
  const minCorrSize = proposal.effective_min_corr_size ?? proposal.min_corr_size;
  const parts = [
    turnover != null ? `换手 <= ${turnover}` : null,
    nodes != null ? `节点 <= ${nodes}` : null,
    depth != null ? `深度 <= ${depth}` : null,
    autoFlipDisabled ? '禁自动翻号' : null,
    minCorrVol != null ? `corr_vol >= ${minCorrVol}` : null,
    minCorrSize != null ? `corr_size >= ${minCorrSize}` : null,
  ].filter(Boolean);
  return parts.length ? parts.join(' · ') : null;
}

export function resolveLiveReviewingProposal(
  reviewingId: number | undefined,
  pending: LlmMiningProposalRecord[],
  fallback?: LlmMiningProposalRecord,
): LlmMiningProposalRecord | undefined {
  if (reviewingId === undefined) return undefined;
  return pending.find((item) => item.id === reviewingId) ?? fallback;
}

export interface ModalReviewState {
  modelUnavailable: boolean;
  unavailableReason?: string;
  configChanged: boolean;
  reviewedConfigHash: string;
  alertMessage?: string;
}

/**
 * Separates the reviewer's frozen snapshot (`reviewedProposal`) from background 5s polling
 * (`liveProposal`):
 * - Real-time unavailability (`!liveProposal.model_available`) immediately disables Approve and
 *   surfaces `model_unavailable_reason` without letting any 409/drift banner overwrite it.
 * - Background config changes (`liveProposal.effective_config_hash !== reviewedProposal.effective_config_hash`)
 *   NEVER silently replace `reviewedConfigHash`; instead they surface a drift notice with an
 *   explicit reload-and-reconfirm action while keeping the old `reviewedConfigHash` on Approve.
 */
export function evaluateModalReviewState(
  reviewedProposal: LlmMiningProposalRecord,
  liveProposal: LlmMiningProposalRecord,
  actionError?: string,
): ModalReviewState {
  const modelUnavailable = !liveProposal.model_available || !liveProposal.requested_model_display_name;
  const unavailableReason = liveProposal.model_unavailable_reason
    ?? (modelUnavailable ? '该申请所选模型已不可用，请驳回后由研究侧重新提交' : undefined);
  const configChanged = !modelUnavailable
    && liveProposal.effective_config_hash !== reviewedProposal.effective_config_hash;
  const reviewedConfigHash = reviewedProposal.effective_config_hash;
  return {
    modelUnavailable,
    unavailableReason,
    configChanged,
    reviewedConfigHash,
    alertMessage: modelUnavailable ? (unavailableReason ?? actionError) : actionError,
  };
}

export function applyApproveConflict(
  reviewedProposal: LlmMiningProposalRecord,
  currentLatest: LlmMiningProposalRecord,
  fetchedLatest?: LlmMiningProposalRecord,
): {
  reviewedProposal: LlmMiningProposalRecord;
  latestProposal: LlmMiningProposalRecord;
  error?: string;
} {
  const nextLatest = fetchedLatest ?? currentLatest;
  const unavailable = !nextLatest.model_available || !nextLatest.requested_model_display_name;
  // NEVER replace reviewedProposal on 409 — only explicit "载入最新配置并重新确认" updates it!
  return {
    reviewedProposal,
    latestProposal: nextLatest,
    error: unavailable ? undefined : '提案有效配置已发生变化，请核对最新参数后重新确认',
  };
}

export function resolveModalAlertMessage(
  proposal: LlmMiningProposalRecord,
  actionError?: string,
): { modelUnavailable: boolean; message?: string } {
  const state = evaluateModalReviewState(proposal, proposal, actionError);
  return { modelUnavailable: state.modelUnavailable, message: state.alertMessage };
}

export function ProposalReviewModal({
  proposal,
  liveProposal,
  onClose,
  onResolved,
  onRefresh,
}: {
  proposal: LlmMiningProposalRecord;
  liveProposal?: LlmMiningProposalRecord;
  onClose: () => void;
  onResolved: (message: string, tone: 'green' | 'red') => void;
  onRefresh?: () => void;
}) {
  const [reviewedProposal, setReviewedProposal] = useState<LlmMiningProposalRecord>(proposal);
  const [latestProposal, setLatestProposal] = useState<LlmMiningProposalRecord>(liveProposal ?? proposal);
  const [note, setNote] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  const incomingLive = liveProposal ?? proposal;

  useEffect(() => {
    if (incomingLive.id !== reviewedProposal.id) {
      setReviewedProposal(incomingLive);
      setLatestProposal(incomingLive);
      setError(undefined);
      return;
    }
    // Background 5s polling updates live availability/drift state ONLY — never silently overwrites
    // reviewedProposal or its frozen effective_config_hash!
    setLatestProposal(incomingLive);
    if (!incomingLive.model_available || !incomingLive.requested_model_display_name) {
      setError(undefined);
    }
  }, [incomingLive, reviewedProposal.id]);

  const reviewState = evaluateModalReviewState(reviewedProposal, latestProposal, error);
  const { modelUnavailable, configChanged, reviewedConfigHash, alertMessage } = reviewState;
  const constraints = formatConstraints(reviewedProposal);

  async function fetchLatest(): Promise<LlmMiningProposalRecord | undefined> {
    try {
      const latest = await api.llmProposal(reviewedProposal.id);
      setLatestProposal(latest);
      onRefresh?.();
      return latest;
    } catch {
      onRefresh?.();
      return undefined;
    }
  }

  function reloadLatestAndReconfirm() {
    setReviewedProposal(latestProposal);
    setError(undefined);
  }

  async function approve(event: FormEvent) {
    event.preventDefault();
    if (modelUnavailable) {
      return;
    }
    setBusy(true);
    setError(undefined);
    try {
      // Always submit the frozen reviewedConfigHash so background polling can never silently bypass review.
      const updated = await api.approveLlmProposal(reviewedProposal.id, {
        review_note: note.trim() || undefined,
        expected_config_hash: reviewedConfigHash,
      });
      onResolved(`已批准定向挖掘申请 #${reviewedProposal.id}（任务 #${updated.job_id ?? '—'}）`, 'green');
    } catch (err) {
      if (err instanceof ApiRequestError && err.status === 409) {
        const latest = await fetchLatest();
        const next = applyApproveConflict(reviewedProposal, latestProposal, latest);
        setLatestProposal(next.latestProposal);
        setError(next.error);
      } else if (err instanceof ApiRequestError && err.status === 400) {
        const latest = await fetchLatest();
        if (latest && (!latest.model_available || !latest.requested_model_display_name)) {
          setError(undefined);
        } else {
          setError(errorMessage(err));
        }
      } else {
        setError(errorMessage(err));
      }
    } finally {
      setBusy(false);
    }
  }

  async function reject() {
    if (!note.trim()) {
      setError('驳回申请时请填写审批备注说明理由');
      return;
    }
    setBusy(true);
    setError(undefined);
    try {
      await api.rejectLlmProposal(reviewedProposal.id, { review_note: note.trim() });
      onResolved(`已驳回定向挖掘申请 #${reviewedProposal.id}`, 'red');
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title={`审批定向挖掘申请 #${reviewedProposal.id}`} onClose={onClose} busy={busy}>
      <form className="dialog-form flex flex-1 min-h-0 flex-col overflow-hidden" onSubmit={approve}>
        <div className="dialog-body flex-1 min-h-0 overflow-y-auto break-words">
          {configChanged && (
            <div
              role="alert"
              style={{
                marginBottom: 12,
                padding: '10px 12px',
                borderRadius: 6,
                border: '1px solid rgb(245 166 35 / 35%)',
                background: 'rgb(245 166 35 / 10%)',
                display: 'flex',
                flexWrap: 'wrap',
                alignItems: 'center',
                justifyContent: 'space-between',
                gap: 8,
              }}
            >
              <span className="break-words">检测到模型/靶场/站点有效配置已变更，请核对最新配置并重新确认后再批准</span>
              <button
                type="button"
                className="button"
                onClick={reloadLatestAndReconfirm}
                disabled={busy}
              >
                载入最新配置并重新确认
              </button>
            </div>
          )}
          <div className="detail-grid" style={{ marginBottom: 12 }}>
            <div>
              <span className="muted">目标靶场</span>
              <strong className="break-words">{reviewedProposal.mining_arena_name || `#${reviewedProposal.mining_arena_id}`}</strong>
            </div>
            <div>
              <span className="muted">提交人</span>
              <span className="mono break-words">{reviewedProposal.submitted_by_subject}</span>
            </div>
            <div style={{ gridColumn: '1 / -1' }}>
              <span className="muted">执行模型</span>
              <div className="break-words">
                <strong>{formatProposalModel(reviewedProposal)}</strong>
                {reviewedProposal.requested_model_api_name && (
                  <span className="mono muted" style={{ marginLeft: 8 }}>{reviewedProposal.requested_model_api_name}</span>
                )}
              </div>
            </div>
            <div>
              <span className="muted">推理档位</span>
              <span className="mono">{formatReasoningEffort(reviewedProposal)}</span>
            </div>
            <div>
              <span className="muted">温度</span>
              <span className="mono">{formatTemperature(reviewedProposal)}</span>
            </div>
            <div>
              <span className="muted">单轮批大小</span>
              <span className="mono">{formatBatchSize(reviewedProposal)}</span>
            </div>
            <div>
              <span className="muted">最大候选数</span>
              <span className="mono">{reviewedProposal.max_candidates}</span>
            </div>
            <div>
              <span className="muted">最大轮次</span>
              <span className="mono">{formatRounds(reviewedProposal)}</span>
            </div>
            <div>
              <span className="muted">总费用上限</span>
              <span className="mono">{reviewedProposal.max_total_cost ? `${reviewedProposal.max_total_cost} USD` : '不限'}</span>
            </div>
            <div>
              <span className="muted">输出 Token 上限</span>
              <span className="mono">
                {reviewedProposal.max_total_output_tokens != null
                  ? reviewedProposal.max_total_output_tokens.toLocaleString()
                  : '不限'}
              </span>
            </div>
            <div>
              <span className="muted">偏好字段族系</span>
              <span className="mono break-words">
                {reviewedProposal.preferred_field_groups.length ? reviewedProposal.preferred_field_groups.join(', ') : '不限'}
              </span>
            </div>
            {reviewedProposal.excluded_field_groups.length > 0 && (
              <div>
                <span className="muted">禁用字段族系</span>
                <span className="mono break-words">{reviewedProposal.excluded_field_groups.join(', ')}</span>
              </div>
            )}
            {constraints && (
              <div style={{ gridColumn: '1 / -1' }}>
                <span className="muted">生效约束</span>
                <div className="mono break-words">{constraints}</div>
              </div>
            )}
            {reviewedProposal.title && (
              <div style={{ gridColumn: '1 / -1' }}>
                <span className="muted">标题</span>
                <div className="break-words">{reviewedProposal.title}</div>
              </div>
            )}
            <div style={{ gridColumn: '1 / -1' }}>
              <span className="muted">研究主题</span>
              <div className="break-words max-h-40 overflow-y-auto" style={{ overflowWrap: 'anywhere', whiteSpace: 'pre-wrap' }}>
                {reviewedProposal.topic}
              </div>
            </div>
            {reviewedProposal.guidance_notes && (
              <div style={{ gridColumn: '1 / -1' }}>
                <span className="muted">补充说明</span>
                <div className="break-words max-h-48 overflow-y-auto" style={{ overflowWrap: 'anywhere', whiteSpace: 'pre-wrap' }}>
                  {reviewedProposal.guidance_notes}
                </div>
              </div>
            )}
          </div>
          <label className="field">
            <span>审批备注</span>
            <input
              type="text"
              value={note}
              placeholder="批准时可留空，驳回时必填理由"
              onChange={(e) => setNote(e.target.value)}
              disabled={busy}
            />
          </label>
          <div className="break-words" style={{ overflowWrap: 'anywhere' }}>
            <ErrorText message={alertMessage} />
          </div>
        </div>
        <footer className="dialog-footer shrink-0 border-t">
          <button type="button" className="button" onClick={onClose} disabled={busy}>取消</button>
          <button type="button" className="button danger" onClick={reject} disabled={busy}>驳回</button>
          <button type="submit" className="button primary" disabled={busy || modelUnavailable}>批准并启动</button>
        </footer>
      </form>
    </Dialog>
  );
}

export default function LlmProposalsCard({
  arenaFilter,
  revision,
  onChanged,
  notify,
}: {
  arenaFilter?: number;
  revision: number;
  onChanged: () => void;
  notify: Notify;
}) {
  const [reviewingId, setReviewingId] = useState<number>();
  const [openedProposal, setOpenedProposal] = useState<LlmMiningProposalRecord>();
  const readProposals = useCallback(
    (signal: AbortSignal) => api.llmProposals({ status: 'pending', arena: arenaFilter, limit: 50 }, signal),
    [arenaFilter],
  );
  const query = useQuery(readProposals, { refresh: revision, interval: 5000 });
  const pending = query.data ?? [];
  const liveReviewing = resolveLiveReviewingProposal(reviewingId, pending, openedProposal);

  if (pending.length === 0 && !openedProposal) return null;

  return (
    <>
      {pending.length > 0 && (
        <div className="surface" style={{ marginBottom: 14, padding: '12px 16px' }} aria-label="定向挖掘审批">
          <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: 8 }}>
            <strong>定向挖掘审批</strong>
            <span className="muted mono">{pending.length} 条待审批</span>
          </div>
          <table className="data-table" aria-label="待审批定向挖掘申请">
            <thead>
              <tr>
                <th scope="col">主题</th>
                <th scope="col">靶场</th>
                <th scope="col">执行模型</th>
                <th scope="col" className="numeric">预算与参数</th>
                <th scope="col">提交人</th>
                <th scope="col" className="row-action numeric">操作</th>
              </tr>
            </thead>
            <tbody>
              {pending.map((p) => (
                <tr key={p.id}>
                  <td style={{ maxWidth: 320, overflowWrap: 'anywhere', wordBreak: 'break-word' }}>
                    <div className="break-words">{p.title ? `${p.title} · ${p.topic}` : p.topic}</div>
                    <time className="mono muted" dateTime={p.created_at}>{dateLabel(p.created_at)}</time>
                  </td>
                  <td>{p.mining_arena_name || `#${p.mining_arena_id}`}</td>
                  <td>
                    <div>
                      {formatProposalModel(p)}
                      {!p.model_available && <span className="muted" style={{ marginLeft: 6 }}>（不可用）</span>}
                    </div>
                    <div className="mono muted">
                      {[
                        p.effective_reasoning_effort ? `推理 ${p.effective_reasoning_effort}` : null,
                        `批 ${p.effective_batch_size}`,
                      ].filter(Boolean).join(' · ')}
                    </div>
                  </td>
                  <td className="numeric mono">
                    {p.max_candidates} 候选
                    {` · ${p.effective_max_rounds} 轮`}
                    {p.max_total_cost ? ` · ${p.max_total_cost} USD` : ''}
                    {p.max_total_output_tokens != null ? ` · ${p.max_total_output_tokens.toLocaleString()} tok` : ''}
                  </td>
                  <td className="mono">{p.submitted_by_subject}</td>
                  <td className="row-action numeric">
                    <button
                      type="button"
                      className="button primary"
                      onClick={() => {
                        setReviewingId(p.id);
                        setOpenedProposal(p);
                      }}
                    >
                      审批
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {openedProposal && (
        <ProposalReviewModal
          proposal={openedProposal}
          liveProposal={liveReviewing}
          onClose={() => {
            setReviewingId(undefined);
            setOpenedProposal(undefined);
          }}
          onRefresh={onChanged}
          onResolved={(msg, tone) => {
            setReviewingId(undefined);
            setOpenedProposal(undefined);
            notify(msg, tone);
            onChanged();
          }}
        />
      )}
    </>
  );
}
