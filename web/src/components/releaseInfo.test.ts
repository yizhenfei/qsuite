import test from 'node:test';
import assert from 'node:assert/strict';
import type { CurrentReleaseInfo, ReleasesResponse, ReleaseStage } from '../api/types.ts';
import {
  ACTIVE_RELEASE_STAGES,
  formatActiveReleaseText,
  formatReleaseFlags,
  isActiveFreshRelease,
  RELEASE_ERROR_RETRY_MS,
  releaseActionLabels,
  releaseFallbackState,
  releasePollIntervalMs,
  releaseResultLabel,
  releaseStageLabels,
  shortBuildLabel,
} from './releaseInfo.ts';

function sampleRelease(overrides: Partial<CurrentReleaseInfo> = {}): CurrentReleaseInfo {
  return {
    release_id: 'rel-80',
    action: 'deploy',
    stage: 'observing',
    target_short: '3af67b33a489',
    target_build_id: '3af67b33a489-linux-x86_64',
    from_short: 'a61eca55fc87',
    has_migration: false,
    started_at: '2026-12-27T06:30:00Z',
    updated_at: '2026-12-27T06:36:00Z',
    finished_at: null,
    stale: false,
    observation: { round: 6, total_rounds: 12, last_verdict: 'healthy' },
    summary: null,
    ...overrides,
  };
}

test('releaseStageLabels covers every stage with plain Chinese labels', () => {
  const allStages: ReleaseStage[] = [
    'preflight',
    'building',
    'backing_up',
    'cutting_over',
    'observing',
    'cli_updating',
    'succeeded',
    'rolled_back',
    'halted',
  ];
  assert.equal(Object.keys(releaseStageLabels).length, allStages.length);
  for (const stage of allStages) {
    assert.ok(releaseStageLabels[stage].length > 0);
    assert.notEqual(releaseStageLabels[stage], stage);
  }
  assert.equal(releaseActionLabels.deploy, '发布');
  assert.equal(releaseActionLabels.rollback, '回滚');
  assert.equal(releaseResultLabel('succeeded'), '成功');
  assert.equal(releaseResultLabel('failed'), '失败');
  assert.equal(releaseResultLabel('other'), '未知');
});

test('isActiveFreshRelease hides terminal and stale releases and drives poll interval', () => {
  const active = sampleRelease();
  assert.equal(isActiveFreshRelease(active), true);
  assert.equal(isActiveFreshRelease(sampleRelease({ stale: true })), false);
  assert.equal(isActiveFreshRelease(sampleRelease({ stage: 'succeeded' })), false);
  assert.equal(isActiveFreshRelease(sampleRelease({ stage: 'rolled_back' })), false);
  assert.equal(isActiveFreshRelease(sampleRelease({ stage: 'halted' })), false);
  assert.equal(isActiveFreshRelease(null), false);

  for (const stage of ACTIVE_RELEASE_STAGES) {
    assert.equal(isActiveFreshRelease(sampleRelease({ stage })), true);
  }

  const baseResp: ReleasesResponse = {
    live: {
      version: '0.1.0',
      build_id: '3af67b33a489-linux-x86_64',
      short_sha: '3af67b33a489',
      protocol_version: 24,
    },
    current_release: active,
    history: [],
  };
  assert.equal(releasePollIntervalMs(baseResp), 5000);
  assert.equal(releasePollIntervalMs({ ...baseResp, current_release: sampleRelease({ stale: true }) }), 30000);
  assert.equal(releasePollIntervalMs({ ...baseResp, current_release: null }), 30000);
  assert.equal(releasePollIntervalMs(undefined), 30000);
});

test('formatActiveReleaseText avoids duplicate healthy labels and shows review warning', () => {
  assert.equal(
    formatActiveReleaseText(sampleRelease()),
    '发布后观察（第 6 / 12 轮） · a61eca55fc87 → 3af67b33a489',
  );
  assert.equal(
    formatActiveReleaseText(
      sampleRelease({
        observation: { round: 4, total_rounds: 12, last_verdict: 'needs_review' },
      }),
    ),
    '发布后观察（第 4 / 12 轮 · 待复核） · a61eca55fc87 → 3af67b33a489',
  );
  assert.equal(
    formatActiveReleaseText(
      sampleRelease({
        stage: 'building',
        observation: null,
        from_short: null,
      }),
    ),
    '构建镜像 · 3af67b33a489',
  );
});

test('shortBuildLabel and formatReleaseFlags format concise metadata', () => {
  assert.equal(shortBuildLabel('3af67b33a489-linux-x86_64', '0.1.0'), '3af67b33a489');
  assert.equal(shortBuildLabel(undefined, '0.1.0'), 'v0.1.0');
  assert.equal(formatReleaseFlags({ has_migration: false, ci_verified: true }), '');
  assert.equal(formatReleaseFlags({ has_migration: true, ci_verified: true }), '含迁移');
  assert.equal(formatReleaseFlags({ has_migration: true, ci_verified: false }), '含迁移 · 未验 CI');
});

test('releaseFallbackState distinguishes error, loading and empty states with short error retry', () => {
  assert.ok(RELEASE_ERROR_RETRY_MS >= 2000 && RELEASE_ERROR_RETRY_MS <= 5000);
  assert.equal(releaseFallbackState({ loading: false, error: 'HTTP 503' }), 'error');
  assert.equal(releaseFallbackState({ loading: true, error: 'HTTP 503' }), 'error');
  assert.equal(releaseFallbackState({ loading: true, error: undefined }), 'loading');
  assert.equal(releaseFallbackState({ loading: false, error: undefined }), 'empty');
});
