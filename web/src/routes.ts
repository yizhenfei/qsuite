import type { EventStatus, FactorStatus, StudyStatus } from './api/types';

export type JobTab = 'running' | 'queued' | 'ended';
export type FactorTab = 'all' | FactorStatus;
export type MaintenanceTab = EventStatus | 'all';
export type TaskTab = 'all' | 'active' | 'paused' | 'completed' | 'failed' | 'cancelled';

const studySubviews = ['overview', 'mining-jobs', 'mining-seeds', 'mining-factors', 'combine-sets', 'combine-jobs', 'combine-models',
  'combine-importance', 'backtest-runs', 'backtest-compare', 'audit'] as const;
export type StudySubview = typeof studySubviews[number];
export type StudyFilter = StudyStatus | 'all';
export type StrategyFilter = 'all' | 'ready' | 'failed' | 'never';
export type StudyRoute = { view: 'study'; studyId: number; subview?: StudySubview; jobTab: JobTab; factorTab: FactorTab; compareIds?: number[] };

export type AppRoute =
  | { view: 'strategies'; status: StrategyFilter }
  | { view: 'strategy'; strategyId: number }
  | { view: 'studies'; status: StudyFilter }
  | StudyRoute
  | { view: 'tasks'; tab: TaskTab }
  | { view: 'maintenance'; tab: MaintenanceTab }
  | { view: 'pricing' }
  | { view: 'settings' };

export type View = AppRoute['view'];

const taskTabs: readonly TaskTab[] = ['all', 'active', 'paused', 'completed', 'failed', 'cancelled'];
const maintenanceTabs: readonly MaintenanceTab[] = [
  'pending', 'verified', 'approved', 'rejected', 'superseded', 'resolved', 'all',
];

export function parseRoute(pathname: string): AppRoute {
  const parts = pathname.replace(/^\/+|\/+$/g, '').split('/').filter(Boolean);
  const [head, sub, page] = parts;
  switch (head) {
    case 'strategies':
      if (/^[1-9]\d*$/.test(sub) && Number.isSafeInteger(Number(sub))) {
        return { view: 'strategy', strategyId: Number(sub) };
      }
      return { view: 'strategies', status: sub === 'ready' || sub === 'failed' || sub === 'never' ? sub : 'all' };
    case 'studies':
      if (/^[1-9][0-9]*$/.test(sub) && Number.isSafeInteger(Number(sub))) {
        return { view: 'study', studyId: Number(sub), subview: studySubviews.find((item) => item === page),
          jobTab: 'running', factorTab: 'all' };
      }
      return { view: 'studies', status: sub === 'completed' || sub === 'voided' || sub === 'all' ? sub : 'active' };
    case 'tasks':
      return {
        view: 'tasks',
        tab: taskTabs.includes(sub as TaskTab) ? (sub as TaskTab) : 'all',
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
    case 'studies':
      return route.status === 'active' ? '/studies' : `/studies/${route.status}`;
    case 'study':
      return `/studies/${route.studyId}${route.subview ? '/' + route.subview : ''}`;
    case 'tasks':
      return route.tab === 'all' ? '/tasks' : `/tasks/${route.tab}`;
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
    case 'tasks': return { view: 'tasks', tab: 'all' };
    case 'maintenance': return { view: 'maintenance', tab: 'pending' };
    case 'pricing': return { view: 'pricing' };
    case 'settings': return { view: 'settings' };
  }
}
