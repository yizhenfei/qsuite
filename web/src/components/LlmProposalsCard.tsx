import { useCallback, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { LlmMiningProposalRecord } from '../api/types';
import { ModelOptions } from './LlmOptions';
import { Dialog, ErrorText, dateLabel, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

function ProposalReviewModal({
  proposal,
  onClose,
  onResolved,
}: {
  proposal: LlmMiningProposalRecord;
  onClose: () => void;
  onResolved: (message: string, tone: 'green' | 'red') => void;
}) {
  const providers = useQuery(api.providers);
  const models = useQuery(api.models);
  const [modelId, setModelId] = useState<number | undefined>(proposal.requested_model_id ?? undefined);
  const [maxCandidates, setMaxCandidates] = useState(String(proposal.max_candidates));
  const [maxRounds, setMaxRounds] = useState(proposal.max_rounds != null ? String(proposal.max_rounds) : '');
  const [maxTotalCost, setMaxTotalCost] = useState(proposal.max_total_cost ?? '');
  const [maxOutputTokens, setMaxOutputTokens] = useState(
    proposal.max_total_output_tokens != null ? String(proposal.max_total_output_tokens) : '',
  );
  const [note, setNote] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  const selectedModel = modelId === undefined
    ? models.data?.[0]
    : models.data?.find((m) => m.id === modelId);

  async function approve(event: FormEvent) {
    event.preventDefault();
    const candidatesNum = Number(maxCandidates);
    if (!Number.isInteger(candidatesNum) || candidatesNum < 1 || candidatesNum > 1000) {
      setError('候选总数上限需为 1..1000 之间的整数');
      return;
    }
    let roundsNum: number | undefined;
    if (maxRounds.trim()) {
      roundsNum = Number(maxRounds);
      if (!Number.isInteger(roundsNum) || roundsNum < 1) {
        setError('最大轮次需为正整数');
        return;
      }
    }
    let tokensNum: number | undefined;
    if (maxOutputTokens.trim()) {
      tokensNum = Number(maxOutputTokens);
      if (!Number.isInteger(tokensNum) || tokensNum < 1) {
        setError('输出 Token 上限需为正整数');
        return;
      }
    }
    setBusy(true);
    setError(undefined);
    try {
      const updated = await api.approveLlmProposal(proposal.id, {
        model_id: selectedModel?.id,
        max_candidates: candidatesNum,
        max_rounds: roundsNum,
        max_total_cost: maxTotalCost.trim() || undefined,
        max_total_output_tokens: tokensNum,
        review_note: note.trim() || undefined,
      });
      onResolved(`已批准定向挖掘申请 #${proposal.id}（任务 #${updated.job_id ?? '—'}）`, 'green');
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setBusy(false);
    }
  }

  async function reject() {
    setBusy(true);
    setError(undefined);
    try {
      await api.rejectLlmProposal(proposal.id, { review_note: note.trim() || undefined });
      onResolved(`已驳回定向挖掘申请 #${proposal.id}`, 'red');
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title={`审批定向挖掘申请 #${proposal.id}`} onClose={onClose}>
      <form onSubmit={approve}>
        <div className="dialog-body">
          <div className="detail-grid" style={{ marginBottom: 12 }}>
            <div><span className="muted">靶场</span><strong>{proposal.mining_arena_name || `#${proposal.mining_arena_id}`}</strong></div>
            <div><span className="muted">提交人</span><span className="mono">{proposal.submitted_by_subject}</span></div>
            <div style={{ gridColumn: '1 / -1' }}><span className="muted">研究主题</span><div>{proposal.topic}</div></div>
            {proposal.preferred_field_groups.length > 0 && (
              <div style={{ gridColumn: '1 / -1' }}>
                <span className="muted">偏好字段族系</span>
                <div className="mono">{proposal.preferred_field_groups.join(', ')}</div>
              </div>
            )}
            {proposal.guidance_notes && (
              <div style={{ gridColumn: '1 / -1' }}><span className="muted">补充说明</span><div>{proposal.guidance_notes}</div></div>
            )}
            {(proposal.max_two_sided_turnover != null || proposal.max_ast_nodes != null || proposal.max_ast_depth != null) && (
              <div style={{ gridColumn: '1 / -1' }}>
                <span className="muted">约束收紧</span>
                <div className="mono">
                  {[
                    proposal.max_two_sided_turnover != null ? `换手 <= ${proposal.max_two_sided_turnover}` : null,
                    proposal.max_ast_nodes != null ? `节点 <= ${proposal.max_ast_nodes}` : null,
                    proposal.max_ast_depth != null ? `深度 <= ${proposal.max_ast_depth}` : null,
                  ].filter(Boolean).join(' · ')}
                </div>
              </div>
            )}
          </div>
          <label className="field">
            <span>执行模型</span>
            <select
              value={selectedModel?.id ?? ''}
              onChange={(e) => setModelId(e.target.value ? Number(e.target.value) : undefined)}
              disabled={busy || !models.data?.length}
            >
              <ModelOptions models={models.data ?? []} providers={providers.data ?? []} />
            </select>
          </label>
          <div className="form-row">
            <label className="field">
              <span>最大候选数</span>
              <input type="number" min={1} max={1000} value={maxCandidates} onChange={(e) => setMaxCandidates(e.target.value)} disabled={busy} />
            </label>
            <label className="field">
              <span>最大轮次（可选）</span>
              <input type="number" min={1} value={maxRounds} placeholder="自动按候选数推导" onChange={(e) => setMaxRounds(e.target.value)} disabled={busy} />
            </label>
          </div>
          <div className="form-row">
            <label className="field">
              <span>总费用上限（可选）</span>
              <input type="text" value={maxTotalCost} placeholder="如 5.00" onChange={(e) => setMaxTotalCost(e.target.value)} disabled={busy} />
            </label>
            <label className="field">
              <span>输出 Token 上限（可选）</span>
              <input type="number" min={1} value={maxOutputTokens} placeholder="留空不限" onChange={(e) => setMaxOutputTokens(e.target.value)} disabled={busy} />
            </label>
          </div>
          <label className="field">
            <span>审批备注</span>
            <input type="text" value={note} placeholder="可选，驳回时建议填写原因" onChange={(e) => setNote(e.target.value)} disabled={busy} />
          </label>
          <ErrorText message={error} />
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button" onClick={onClose} disabled={busy}>取消</button>
          <button type="button" className="button danger" onClick={reject} disabled={busy}>驳回</button>
          <button type="submit" className="button primary" disabled={busy || !selectedModel}>批准并启动</button>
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
  const [reviewing, setReviewing] = useState<LlmMiningProposalRecord>();
  const readProposals = useCallback(
    (signal: AbortSignal) => api.llmProposals({ status: 'pending', arena: arenaFilter, limit: 50 }, signal),
    [arenaFilter],
  );
  const query = useQuery(readProposals, { refresh: revision, interval: 5000 });
  const pending = query.data ?? [];

  if (pending.length === 0) return null;

  return (
    <>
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
              <th scope="col">偏好族系</th>
              <th scope="col" className="numeric">预算上限</th>
              <th scope="col">提交人</th>
              <th scope="col" className="row-action numeric">操作</th>
            </tr>
          </thead>
          <tbody>
            {pending.map((p) => (
              <tr key={p.id}>
                <td>
                  <div>{p.title ? `${p.title} · ${p.topic}` : p.topic}</div>
                  <time className="mono muted" dateTime={p.created_at}>{dateLabel(p.created_at)}</time>
                </td>
                <td>{p.mining_arena_name || `#${p.mining_arena_id}`}</td>
                <td className="mono muted">{p.preferred_field_groups.length ? p.preferred_field_groups.join(', ') : '不限'}</td>
                <td className="numeric mono">
                  {p.max_candidates} 候选{p.max_total_cost ? ` · ${p.max_total_cost}` : ''}
                </td>
                <td className="mono">{p.submitted_by_subject}</td>
                <td className="row-action numeric">
                  <button type="button" className="button primary" onClick={() => setReviewing(p)}>审批</button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {reviewing && (
        <ProposalReviewModal
          proposal={reviewing}
          onClose={() => setReviewing(undefined)}
          onResolved={(msg, tone) => {
            setReviewing(undefined);
            notify(msg, tone);
            onChanged();
          }}
        />
      )}
    </>
  );
}
