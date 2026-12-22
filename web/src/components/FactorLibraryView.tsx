import type { MarketDomain, ServiceStatus } from '../api/types';
import type { FactorLibraryRoute, FactorLibraryTab } from '../routes';
import BackgroundTasksView from './BackgroundTasksView';
import FactorsView from './FactorsView';
import JobsView from './JobsView';
import MiningArenasView from './MiningArenasView';
import type { Notify } from './ui';

const tabs: [FactorLibraryTab, string][] = [
  ['research', '因子研究'],
  ['mining', '挖掘任务'],
  ['arenas', '挖掘靶场'],
  ['curation', '因子治理'],
];

export default function FactorLibraryView({
  route,
  market,
  onRouteChange,
  onOpenRange,
  status,
  pending,
  openMaintenance,
  notify,
  refreshStatus,
}: {
  route: FactorLibraryRoute;
  market: MarketDomain;
  onRouteChange: (next: FactorLibraryRoute, options?: { replace?: boolean }) => void;
  onOpenRange: (id: number) => void;
  status?: ServiceStatus;
  pending: number;
  openMaintenance: () => void;
  notify: Notify;
  refreshStatus: () => void;
}) {
  return (
    <section className="view" aria-label="因子库">
      <div className="sub-tabs" role="tablist" aria-label="因子库子视图">
        {tabs.map(([key, label]) => {
          const selected = route.tab === key;
          return (
            <button
              type="button"
              key={key}
              role="tab"
              aria-selected={selected}
              className={`sub-tab ${selected ? 'selected' : ''}`}
              onClick={() => onRouteChange({
                view: 'factor-library',
                tab: key,
                curationTab: key === 'curation' ? (route.curationTab ?? 'all') : undefined,
                jobTab: key === 'mining' ? 'running' : undefined,
                miningKind: key === 'mining' ? 'all' : undefined,
              })}
            >
              {label}
            </button>
          );
        })}
      </div>

      {route.tab === 'research' && (
        <FactorsView
          market={market}
          initialRangeId={route.arenaId}
          onStatusTabChange={() => undefined}
          notify={notify}
        />
      )}
      {route.tab === 'mining' && (
        <JobsView
          market={market}
          initialRangeId={route.arenaId}
          initialKind={route.miningKind}
          initialJobId={route.jobId}
          initialRunId={route.runId}
          initialGpId={route.gpId}
          tab={route.jobTab ?? 'running'}
          onTabChange={(jobTab) => onRouteChange({ ...route, jobTab })}
          onOpenRange={onOpenRange}
          status={status}
          pending={pending}
          openMaintenance={openMaintenance}
          notify={notify}
          refreshStatus={refreshStatus}
        />
      )}
      {route.tab === 'arenas' && (
        <MiningArenasView
          market={market}
          onOpenRange={onOpenRange}
          notify={notify}
        />
      )}
      {route.tab === 'curation' && (
        <BackgroundTasksView
          tab={route.curationTab ?? 'all'}
          onTabChange={(curationTab) => onRouteChange({ view: 'factor-library', tab: 'curation', curationTab })}
          notify={notify}
          refreshStatus={refreshStatus}
        />
      )}
    </section>
  );
}
