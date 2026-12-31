import type { EventStatus, FactorSortOrder, FactorStatus, StudySortField, StudyStatus } from './api/types';

export type JobTab = 'running' | 'queued' | 'ended';
export type FactorTab = 'all' | FactorStatus;
export type MaintenanceTab = EventStatus | 'all';
export type TaskTab = 'all' | 'active' | 'paused' | 'completed' | 'failed' | 'cancelled';

export type FactorLibraryTab = 'research' | 'mining' | 'arenas' | 'curation';
export type MiningKindFilter = 'all' | 'llm' | 'gru' | 'gp';
export type MiningArenaSubview = 'overview' | 'factors' | 'models';

const factorLibraryTabs: readonly FactorLibraryTab[] = ['research', 'mining', 'arenas', 'curation'];
const miningArenaSubviews: readonly MiningArenaSubview[] = ['overview', 'factors', 'models'];

const studySubviews = [
  'overview',
  'screening-seeds',
  'screening-factors',
  'screening-sets',
  'combine-jobs',
  'combine-models',
  'combine-importance',
  'backtest-runs',
  'backtest-compare',
  'audit-signals',
  'audit',
] as const;
export type StudySubview = typeof studySubviews[number];
export type StudyFilter = StudyStatus | 'all';
export type StrategyFilter = 'all' | 'ready' | 'failed' | 'never';
export type StudyRoute = {
  view: 'study';
  studyId: number;
  subview?: StudySubview;
  jobTab: JobTab;
  factorTab: FactorTab;
  compareIds?: number[];
};

export type FactorLibraryRoute = {
  view: 'factor-library';
  tab: FactorLibraryTab;
  miningKind?: MiningKindFilter;
  jobTab?: JobTab;
  arenaId?: number;
  jobId?: number;
  runId?: number;
  gpId?: number;
  curationTab?: TaskTab;
};

export type MiningArenaRoute = {
  view: 'mining-arena';
  arenaId: number;
  subview: MiningArenaSubview;
};

export type StudiesRoute = {
  view: 'studies';
  status: StudyFilter;
  q?: string;
  universe?: string;
  sort?: StudySortField;
  order?: FactorSortOrder;
  page?: number;
};
export type AppRoute =
  | { view: 'strategies'; status: StrategyFilter }
  | { view: 'strategy'; strategyId: number }
  | StudiesRoute
  | StudyRoute
  | FactorLibraryRoute
  | MiningArenaRoute
  | { view: 'tasks'; id?: number }
  | { view: 'workers'; id?: string }
  | { view: 'autoscaler' | 'alerts' }
  | { view: 'maintenance'; tab: MaintenanceTab }
  | { view: 'pricing' }
  | { view: 'settings' };

export type View = AppRoute['view'];

const taskTabs: readonly TaskTab[] = ['all', 'active', 'paused', 'completed', 'failed', 'cancelled'];
const maintenanceTabs: readonly MaintenanceTab[] = [
  'pending', 'verified', 'approved', 'rejected', 'superseded', 'resolved', 'all',
];

function parsePositiveId(raw?: string): number | undefined {
  if (!raw || !/^[1-9]\d*$/.test(raw)) return undefined;
  const value = Number(raw);
  return Number.isSafeInteger(value) ? value : undefined;
}

function normalizeStudySubview(raw?: string): StudySubview | undefined {
  if (!raw) return undefined;
  if (raw === 'mining-seeds') return 'screening-seeds';
  if (raw === 'mining-factors') return 'screening-factors';
  if (raw === 'combine-sets') return 'screening-sets';
  return studySubviews.find((item) => item === raw);
}

export function parseRoute(pathname: string, search = ''): AppRoute {
  const parts = pathname.replace(/^\/+|\/+$/g, '').split('/').filter(Boolean);
  const [head, sub, third, fourth] = parts;
  const params = new URLSearchParams(search);
  switch (head) {
    case 'strategies': {
      const id = parsePositiveId(sub);
      if (id !== undefined) return { view: 'strategy', strategyId: id };
      return { view: 'strategies', status: sub === 'ready' || sub === 'failed' || sub === 'never' ? sub : 'all' };
    }
    case 'studies': {
      const id = parsePositiveId(sub);
      if (id !== undefined) {
        return {
          view: 'study',
          studyId: id,
          subview: normalizeStudySubview(third),
          jobTab: 'running',
          factorTab: 'all',
        };
      }
      const status: StudyFilter = sub === 'completed' || sub === 'voided' || sub === 'all' ? sub : 'active';
      const q = params.get('q')?.trim() || undefined;
      const universe = params.get('universe')?.trim() || undefined;
      const rawSort = params.get('sort');
      const sort: StudySortField | undefined =
        rawSort === 'updated_at' || rawSort === 'id' || rawSort === 'factors' ? rawSort : undefined;
      const rawOrder = params.get('order');
      const order: FactorSortOrder | undefined =
        rawOrder === 'asc' || rawOrder === 'desc' ? rawOrder : undefined;
      const parsedPage = parsePositiveId(params.get('page') ?? undefined);
      const page = parsedPage && parsedPage > 1 ? parsedPage : undefined;
      return {
        view: 'studies',
        status,
        ...(q ? { q } : {}),
        ...(universe ? { universe } : {}),
        ...(sort && sort !== 'updated_at' ? { sort } : {}),
        ...(order && order !== 'desc' ? { order } : {}),
        ...(page ? { page } : {}),
      };
    }
    case 'factor-library': {
      if (sub === 'arenas') {
        const arenaId = parsePositiveId(third);
        if (arenaId !== undefined) {
          const subview = miningArenaSubviews.find((item) => item === fourth) ?? 'overview';
          return { view: 'mining-arena', arenaId, subview };
        }
        return { view: 'factor-library', tab: 'arenas' };
      }
      if (sub === 'curation') {
        return {
          view: 'factor-library',
          tab: 'curation',
          curationTab: taskTabs.find((t) => t === third) ?? 'all',
        };
      }
      if (sub === 'mining') {
        const rawTab = params.get('tab');
        const miningKind: MiningKindFilter = rawTab === 'gru' || rawTab === 'llm' || rawTab === 'gp' ? rawTab : 'all';
        const rawStatus = params.get('status');
        const jobTab: JobTab = rawStatus === 'queued' || rawStatus === 'ended' ? rawStatus : 'running';
        const gpId = parsePositiveId(params.get('gp') ?? undefined);
        return {
          view: 'factor-library',
          tab: 'mining',
          miningKind,
          jobTab,
          arenaId: parsePositiveId(params.get('arena') ?? undefined),
          jobId: parsePositiveId(params.get('job') ?? undefined),
          runId: parsePositiveId(params.get('run') ?? undefined),
          ...(gpId !== undefined ? { gpId } : {}),
        };
      }
      const tab = factorLibraryTabs.find((t) => t === sub) ?? 'research';
      return {
        view: 'factor-library',
        tab,
        arenaId: parsePositiveId(params.get('arena') ?? undefined),
      };
    }
    case 'workers': return { view: head, id: sub };
    case 'alerts':
    case 'autoscaler': return { view: head };
    case 'tasks':
      if (!sub || /^\d+$/.test(sub)) return { view: head, id: Number(sub) || undefined };
      return { view: 'factor-library', tab: 'curation', curationTab: taskTabs.find((t) => t === sub) ?? 'all' };
    case 'curation':
      return {
        view: 'factor-library',
        tab: 'curation',
        curationTab: taskTabs.find((t) => t === sub) ?? 'all',
      };
    case 'maintenance':
      return {
        view: 'maintenance',
        tab: maintenanceTabs.includes(sub as MaintenanceTab) ? (sub as MaintenanceTab) : 'pending',
      };
    case 'pricing':
      return { view: 'pricing' };
    case 'settings':
      return { view: 'settings' };
    default:
      return { view: 'studies', status: 'active' };
  }
}

export function routePath(route: AppRoute): string {
  switch (route.view) {
    case 'strategies': return route.status === 'all' ? '/strategies' : '/strategies/' + route.status;
    case 'strategy': return '/strategies/' + route.strategyId;
    case 'studies': {
      const base = route.status === 'active' ? '/studies' : `/studies/${route.status}`;
      const query = new URLSearchParams();
      if (route.q?.trim()) query.set('q', route.q.trim());
      if (route.universe?.trim()) query.set('universe', route.universe.trim());
      if (route.sort && route.sort !== 'updated_at') query.set('sort', route.sort);
      if (route.order && route.order !== 'desc') query.set('order', route.order);
      if (route.page && route.page > 1) query.set('page', String(route.page));
      const qs = query.toString();
      return qs ? `${base}?${qs}` : base;
    }
    case 'study':
      return `/studies/${route.studyId}${route.subview ? '/' + route.subview : ''}`;
    case 'factor-library': {
      if (route.tab === 'curation') {
        const sub = route.curationTab && route.curationTab !== 'all' ? `/${route.curationTab}` : '';
        return `/factor-library/curation${sub}`;
      }
      const query = new URLSearchParams();
      if (route.tab === 'mining') {
        if (route.miningKind && route.miningKind !== 'all') query.set('tab', route.miningKind);
        if (route.jobTab && route.jobTab !== 'running') query.set('status', route.jobTab);
        if (route.arenaId) query.set('arena', String(route.arenaId));
        if (route.jobId) query.set('job', String(route.jobId));
        if (route.runId) query.set('run', String(route.runId));
        if (route.gpId) query.set('gp', String(route.gpId));
      } else if (route.tab === 'research' && route.arenaId) {
        query.set('arena', String(route.arenaId));
      }
      const qs = query.toString();
      return `/factor-library/${route.tab}${qs ? '?' + qs : ''}`;
    }
    case 'mining-arena':
      return `/factor-library/arenas/${route.arenaId}/${route.subview}`;
    case 'alerts':
    case 'autoscaler': return '/' + route.view;
    case 'workers':
    case 'tasks': return '/' + route.view + (route.id ? '/' + route.id : '');
    case 'maintenance':
      return `/maintenance/${route.tab}`;
    case 'pricing':
      return '/pricing';
    case 'settings':
      return '/settings';
  }
}

export function defaultRouteForView(view: View): AppRoute {
  switch (view) {
    case 'strategy':
    case 'strategies': return { view: 'strategies', status: 'all' };
    case 'study':
    case 'studies': return { view: 'studies', status: 'active' };
    case 'factor-library':
    case 'mining-arena': return { view: 'factor-library', tab: 'research' };
    case 'alerts':
    case 'workers':
    case 'autoscaler':
    case 'tasks': return { view };
    case 'maintenance': return { view: 'maintenance', tab: 'pending' };
    case 'pricing': return { view: 'pricing' };
    case 'settings': return { view: 'settings' };
  }
}
