import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { createServer } from 'vite';
import type { LlmMiningProposalRecord } from '../api/types.ts';

function sampleProposal(overrides: Partial<LlmMiningProposalRecord> = {}): LlmMiningProposalRecord {
  return {
    id: 42,
    mining_arena_id: 3,
    mining_arena_name: 'cn_a_2020_2024',
    status: 'pending',
    submitted_by_subject: 'research-bot',
    title: '低换手盈利成长',
    topic: '低换手盈利成长与业绩超预期',
    preferred_field_groups: ['fundamental', 'event'],
    excluded_field_groups: [],
    guidance_notes: '优先关注单季营收加速与换手控制',
    max_two_sided_turnover: 0.6,
    max_ast_nodes: 32,
    max_ast_depth: 6,
    auto_flip_sign: null,
    min_corr_vol: null,
    min_corr_size: null,
    max_candidates: 40,
    max_rounds: 6,
    max_total_cost: '5.00',
    max_total_output_tokens: 100000,
    requested_model_id: 2,
    requested_model_display_name: 'DeepSeek Reasoner',
    requested_provider_name: 'DeepSeek 官方',
    requested_model_api_name: 'deepseek-reasoner',
    approved_model_id: null,
    approved_model_display_name: null,
    reasoning_effort: 'high',
    temperature: null,
    batch_size: 6,
    effective_reasoning_effort: 'high',
    effective_temperature: null,
    effective_batch_size: 6,
    effective_max_rounds: 6,
    effective_max_two_sided_turnover: 0.6,
    effective_max_ast_nodes: 32,
    effective_max_ast_depth: 6,
    effective_auto_flip_sign: true,
    effective_min_corr_vol: null,
    effective_min_corr_size: null,
    model_available: true,
    model_unavailable_reason: null,
    effective_config_hash: 'hash_old_0000000000000000000000000000000000000000000000000000000',
    job_id: null,
    task_id: null,
    reviewer_subject: null,
    review_note: null,
    reviewed_at: null,
    created_at: '2026-12-27T08:00:00Z',
    updated_at: '2026-12-27T08:00:00Z',
    ...overrides,
  };
}

test('ProposalReviewModal freezes reviewedConfigHash across 5s polling, warns on drift, and preserves unavailability priority', async (context) => {
  const vite = await createServer({
    root: new URL('../..', import.meta.url).pathname,
    configFile: false,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true },
    esbuild: { jsx: 'automatic' },
  });
  context.after(() => vite.close());
  const mod = await vite.ssrLoadModule('/src/components/LlmProposalsCard.tsx');
  const {
    ProposalReviewModal,
    applyApproveConflict,
    evaluateModalReviewState,
    resolveLiveReviewingProposal,
    resolveModalAlertMessage,
  } = mod;

  const html = renderToStaticMarkup(
    createElement(ProposalReviewModal, {
      proposal: sampleProposal(),
      onClose: () => {},
      onResolved: () => {},
    }),
  );

  // Zero <select> elements and only ONE <input> (the optional review note)
  assert.doesNotMatch(html, /<select\b/);
  const inputs = html.match(/<input\b/g) ?? [];
  assert.equal(inputs.length, 1, `expected only review note input, got ${inputs.length}: ${html}`);

  // Enforce 3-part pinned-footer flex layout classes so long notes never push buttons off-screen
  assert.match(html, /class="dialog-panel max-h-\[85vh\] flex flex-col overflow-hidden"/);
  assert.match(html, /<header class="dialog-header shrink-0">/);
  assert.match(html, /<form class="dialog-form flex flex-1 min-h-0 flex-col overflow-hidden">/);
  assert.match(html, /<div class="dialog-body flex-1 min-h-0 overflow-y-auto break-words">/);
  assert.match(html, /<footer class="dialog-footer shrink-0 border-t">/);

  // All locked parameters are rendered read-only
  assert.match(html, /cn_a_2020_2024/);
  assert.match(html, /DeepSeek 官方 · DeepSeek Reasoner/);
  assert.match(html, /deepseek-reasoner/);
  assert.match(html, /推理档位.*high/);
  assert.match(html, /温度.*不支持/);
  assert.match(html, /单轮批大小.*6/);
  assert.match(html, /最大候选数.*40/);
  assert.match(html, /最大轮次.*6 轮/);
  assert.match(html, /5\.00 USD/);
  assert.match(html, /100,000/);
  assert.match(html, /换手 &lt;= 0\.6 · 节点 &lt;= 32 · 深度 &lt;= 6/);
  assert.doesNotMatch(html, /禁用字段族系|禁自动翻号|corr_vol|corr_size/);
  assert.match(html, /批准并启动/);
  assert.match(html, /驳回/);

  // Guarded proposal renders excluded field groups, no-auto-flip, and style correlation floors cleanly
  const guardedHtml = renderToStaticMarkup(
    createElement(ProposalReviewModal, {
      proposal: sampleProposal({
        excluded_field_groups: ['fundamental', 'ownership'],
        auto_flip_sign: false,
        effective_auto_flip_sign: false,
        min_corr_vol: -0.15,
        effective_min_corr_vol: -0.15,
        min_corr_size: -0.25,
        effective_min_corr_size: -0.25,
      }),
      onClose: () => {},
      onResolved: () => {},
    }),
  );
  assert.match(guardedHtml, /禁用字段族系.*fundamental, ownership/);
  assert.match(guardedHtml, /禁自动翻号/);
  assert.match(guardedHtml, /corr_vol &gt;= -0\.15/);
  assert.match(guardedHtml, /corr_size &gt;= -0\.25/);

  // Effective AST clamp (requested 32, site clamped to 14): UI MUST display 14, NOT 32!
  const clampedHtml = renderToStaticMarkup(
    createElement(ProposalReviewModal, {
      proposal: sampleProposal({ max_ast_nodes: 32, effective_max_ast_nodes: 14 }),
      onClose: () => {},
      onResolved: () => {},
    }),
  );
  assert.match(clampedHtml, /节点 &lt;= 14/);
  assert.doesNotMatch(clampedHtml, /节点 &lt;= 32/);

  // 5s polling returns a changed effective_config_hash (e.g. default_max_tokens 2048 -> 8192):
  // MUST retain old reviewedConfigHash, surface drift banner + reload button, and NEVER silently swap hash!
  const opened = sampleProposal({
    effective_config_hash: 'hash_old_2048',
  });
  const polledChanged = sampleProposal({
    effective_config_hash: 'hash_new_8192',
  });
  const driftState = evaluateModalReviewState(opened, polledChanged);
  assert.equal(driftState.configChanged, true);
  assert.equal(driftState.modelUnavailable, false);
  assert.equal(
    driftState.reviewedConfigHash,
    'hash_old_2048',
    '5s polling must NEVER silently replace reviewedConfigHash with hash_new_8192',
  );

  // Render modal with opened snapshot + changed polled liveProposal: drift alert + reload button rendered!
  const driftHtml = renderToStaticMarkup(
    createElement(ProposalReviewModal, {
      proposal: opened,
      liveProposal: polledChanged,
      onClose: () => {},
      onResolved: () => {},
    }),
  );
  assert.match(driftHtml, /检测到模型\/靶场\/站点有效配置已变更，请核对最新配置并重新确认后再批准/);
  assert.match(driftHtml, /载入最新配置并重新确认/);

  // Simulate 409 conflict (e.g. rapid double-click on Approve before explicit reconfirm):
  // reviewedProposal MUST stay frozen at opened (old hash), reload button MUST stay visible,
  // and a second Approve click MUST STILL send hash_old_2048 (zero accidental job creation)!
  const afterFirst409 = applyApproveConflict(opened, opened, polledChanged);
  assert.equal(afterFirst409.reviewedProposal.effective_config_hash, 'hash_old_2048');
  assert.equal(afterFirst409.latestProposal.effective_config_hash, 'hash_new_8192');
  assert.equal(afterFirst409.error, '提案有效配置已发生变化，请核对最新参数后重新确认');
  const stateAfterFirst409 = evaluateModalReviewState(
    afterFirst409.reviewedProposal,
    afterFirst409.latestProposal,
    afterFirst409.error,
  );
  assert.equal(stateAfterFirst409.configChanged, true);
  assert.equal(stateAfterFirst409.reviewedConfigHash, 'hash_old_2048');

  // Second consecutive click without clicking "载入最新配置并重新确认" still hits 409 with old hash!
  const afterSecond409 = applyApproveConflict(
    afterFirst409.reviewedProposal,
    afterFirst409.latestProposal,
    polledChanged,
  );
  assert.equal(afterSecond409.reviewedProposal.effective_config_hash, 'hash_old_2048');
  const htmlAfter409 = renderToStaticMarkup(
    createElement(ProposalReviewModal, {
      proposal: afterSecond409.reviewedProposal,
      liveProposal: afterSecond409.latestProposal,
      onClose: () => {},
      onResolved: () => {},
    }),
  );
  assert.match(htmlAfter409, /载入最新配置并重新确认/);

  // After user explicitly clicks "载入最新配置并重新确认", reviewedProposal becomes polledChanged -> new hash active!
  const reconfirmedState = evaluateModalReviewState(polledChanged, polledChanged);
  assert.equal(reconfirmedState.configChanged, false);
  assert.equal(reconfirmedState.reviewedConfigHash, 'hash_new_8192');

  // Long guidance notes & topic stay wrapped and scrollable inside middle body before pinned footer
  const longText = '超长研究主题与补充说明'.repeat(400);
  const longHtml = renderToStaticMarkup(
    createElement(ProposalReviewModal, {
      proposal: sampleProposal({ topic: longText, guidance_notes: longText }),
      onClose: () => {},
      onResolved: () => {},
    }),
  );
  assert.match(longHtml, /break-words max-h-40 overflow-y-auto/);
  assert.match(longHtml, /break-words max-h-48 overflow-y-auto/);
  const bodyIdx = longHtml.indexOf('dialog-body');
  const footerIdx = longHtml.indexOf('dialog-footer shrink-0 border-t');
  assert.ok(bodyIdx > 0 && footerIdx > bodyIdx, 'footer must remain outside scrolling dialog-body');

  // Live sync while modal is open: list refreshes to model_available=false -> Approve immediately disabled
  const refreshedUnavailable = sampleProposal({
    model_available: false,
    model_unavailable_reason: '所选模型所属供应商凭据未配置或已清空，请先恢复凭据或驳回该申请',
    effective_config_hash: 'hash_unavailable',
  });
  const synced = resolveLiveReviewingProposal(42, [refreshedUnavailable], opened);
  assert.equal(synced?.model_available, false);
  assert.equal(synced?.model_unavailable_reason, refreshedUnavailable.model_unavailable_reason);

  // Unavailable reason strictly takes priority over configChanged and any 409 banner!
  const unavailState = evaluateModalReviewState(
    opened,
    refreshedUnavailable,
    '提案有效配置已发生变化，请核对最新参数后重新确认',
  );
  assert.equal(unavailState.modelUnavailable, true);
  assert.equal(unavailState.configChanged, false);
  assert.equal(unavailState.alertMessage, refreshedUnavailable.model_unavailable_reason);

  const alertState = resolveModalAlertMessage(
    refreshedUnavailable,
    '提案有效配置已发生变化，请核对最新参数后重新确认',
  );
  assert.equal(alertState.modelUnavailable, true);
  assert.equal(alertState.message, refreshedUnavailable.model_unavailable_reason);

  const liveUnavailHtml = renderToStaticMarkup(
    createElement(ProposalReviewModal, {
      proposal: opened,
      liveProposal: refreshedUnavailable,
      onClose: () => {},
      onResolved: () => {},
    }),
  );
  assert.match(liveUnavailHtml, /所选模型所属供应商凭据未配置或已清空/);
  assert.doesNotMatch(liveUnavailHtml, /载入最新配置并重新确认/);
  assert.match(liveUnavailHtml, /<button type="submit"[^>]*disabled=""[^>]*>批准并启动<\/button>/);
  assert.match(liveUnavailHtml, /<button type="button" class="button danger">驳回<\/button>/);

  // Deleted model (requested_model_display_name=null) also disables approve
  const missingHtml = renderToStaticMarkup(
    createElement(ProposalReviewModal, {
      proposal: sampleProposal({
        model_available: false,
        model_unavailable_reason: null,
        requested_model_display_name: null,
        requested_provider_name: null,
        requested_model_api_name: null,
      }),
      onClose: () => {},
      onResolved: () => {},
    }),
  );
  assert.match(missingHtml, /模型已失效/);
  assert.match(missingHtml, /该申请所选模型已不可用/);
  assert.match(missingHtml, /<button type="submit"[^>]*disabled=""[^>]*>批准并启动<\/button>/);
});
