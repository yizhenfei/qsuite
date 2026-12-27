import type {
  CurrentReleaseInfo,
  ReleaseAction,
  ReleaseHistoryItem,
  ReleasesResponse,
  ReleaseStage,
} from '../api/types';

export const ACTIVE_RELEASE_STAGES: readonly ReleaseStage[] = [
  'preflight',
  'building',
  'backing_up',
  'cutting_over',
  'observing',
  'cli_updating',
];

export const releaseStageLabels: Record<ReleaseStage, string> = {
  preflight: '发布前校验',
  building: '构建镜像',
  backing_up: '迁移前热备',
  cutting_over: '切换服务',
  observing: '发布后观察',
  cli_updating: '同步命令行工具',
  succeeded: '发布成功',
  rolled_back: '已回滚',
  halted: '已中止待复核',
};

export const releaseActionLabels: Record<ReleaseAction, string> = {
  deploy: '发布',
  rollback: '回滚',
};

export function releaseResultLabel(result: string): string {
  if (result === 'succeeded') return '成功';
  if (result === 'failed') return '失败';
  return '未知';
}

export function isActiveFreshRelease(
  current: CurrentReleaseInfo | null | undefined,
): current is CurrentReleaseInfo {
  return Boolean(current && !current.stale && ACTIVE_RELEASE_STAGES.includes(current.stage));
}

export const RELEASE_ERROR_RETRY_MS = 3000;

export function releasePollIntervalMs(data: ReleasesResponse | undefined): number {
  return isActiveFreshRelease(data?.current_release) ? 5000 : 30000;
}

export function releaseFallbackState({
  loading,
  error,
}: {
  loading: boolean;
  error?: string;
}): 'loading' | 'error' | 'empty' {
  if (error) return 'error';
  if (loading) return 'loading';
  return 'empty';
}

export function shortBuildLabel(
  buildId?: string | null,
  fallbackVersion?: string,
): string | undefined {
  const trimmed = buildId?.trim();
  if (trimmed) {
    return trimmed.split('-')[0] || trimmed;
  }
  return fallbackVersion ? `v${fallbackVersion}` : undefined;
}

export function formatActiveReleaseText(current: CurrentReleaseInfo): string {
  let label = releaseStageLabels[current.stage];
  if (current.stage === 'observing' && current.observation) {
    const { round, total_rounds, last_verdict } = current.observation;
    const suffix = last_verdict && last_verdict !== 'healthy' ? ' · 待复核' : '';
    label = `${label}（第 ${round} / ${total_rounds} 轮${suffix}）`;
  }
  if (current.from_short && current.target_short) {
    return `${label} · ${current.from_short} → ${current.target_short}`;
  }
  if (current.target_short) {
    return `${label} · ${current.target_short}`;
  }
  return label;
}

export function formatReleaseFlags(item: Pick<ReleaseHistoryItem, 'has_migration' | 'ci_verified'>): string {
  const flags: string[] = [];
  if (item.has_migration) flags.push('含迁移');
  if (!item.ci_verified) flags.push('未验 CI');
  return flags.join(' · ');
}
