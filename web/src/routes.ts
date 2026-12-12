import type { EventStatus, FactorStatus } from './api/types';

export type JobTab = 'running' | 'queued' | 'ended';
export type FactorTab = 'all' | FactorStatus;
export type MaintenanceTab = EventStatus | 'all';

export type AppRoute =
  | { view: 'jobs'; tab: JobTab }
  | { view: 'factors'; tab: FactorTab }
  | { view: 'maintenance'; tab: MaintenanceTab }
  | { view: 'pricing' }
  | { view: 'settings' };

export type View = AppRoute['view'];

const jobTabs: readonly JobTab[] = ['running', 'queued', 'ended'];
const factorTabs: readonly FactorStatus[] = ['accepted', 'evaluated', 'draft', 'rejected'];
const maintenanceTabs: readonly MaintenanceTab[] = [
  'pending', 'verified', 'approved', 'rejected', 'superseded', 'resolved', 'all',
];

export function parseRoute(pathname: string): AppRoute {
  const parts = pathname.replace(/^\/+|\/+$/g, '').split('/').filter(Boolean);
  const [head, sub] = parts;
  switch (head) {
    case 'jobs':
      return { view: 'jobs', tab: jobTabs.includes(sub as JobTab) ? (sub as JobTab) : 'running' };
    case 'factors':
      return { view: 'factors', tab: factorTabs.includes(sub as FactorStatus) ? (sub as FactorStatus) : 'all' };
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
      return { view: 'jobs', tab: 'running' };
  }
}

export function routePath(route: AppRoute): string {
  switch (route.view) {
    case 'jobs':
      return `/jobs/${route.tab}`;
    case 'factors':
      return route.tab === 'all' ? '/factors' : `/factors/${route.tab}`;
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
    case 'jobs': return { view: 'jobs', tab: 'running' };
    case 'factors': return { view: 'factors', tab: 'all' };
    case 'maintenance': return { view: 'maintenance', tab: 'pending' };
    case 'pricing': return { view: 'pricing' };
    case 'settings': return { view: 'settings' };
  }
}
