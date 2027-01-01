import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import LoginView from './components/LoginView';
import type { AuthState, MarketDomain } from './api/types';
import { marketLabels } from './components/crypto';
import { api, setUnauthorizedHandler } from './api/client';
import StudiesView from './components/StudiesView';
import StrategiesView from './components/StrategiesView';
import StrategyWorkspaceView from './components/StrategyWorkspaceView';
import StudyWorkspaceView from './components/StudyWorkspaceView';
import { TaskCenter, Alerts } from './components/TaskCenter';
import { Cluster, Autoscaler } from './components/Compute';
import FactorLibraryView from './components/FactorLibraryView';
import MiningArenaDetailView from './components/MiningArenaDetailView';
import MaintenanceView from './components/MaintenanceView';
import PricingView from './components/PricingView';
import SiteSettingsView from './components/SiteSettingsView';
import { BrandMark, ErrorText, errorMessage, useQuery } from './components/ui';
import type { Notify } from './components/ui';
import { defaultRouteForView, parseRoute, routePath } from './routes';
import type { AppRoute, View } from './routes';
import { NavigationContext } from './components/AppLink';

const factorLibraryTabLabels = {
  research: '因子研究',
  mining: '挖掘任务',
  arenas: '挖掘靶场',
  curation: '因子治理',
} as const;

const views: Record<View, string> = {
  strategies: '策略库',
  strategy: '策略库',
  studies: '研究课题',
  study: '研究课题',
  'factor-library': '因子库',
  'mining-arena': '挖掘靶场',
  tasks: '全局任务中心', workers: '算力集群', autoscaler: '自动扩缩容', alerts: '后台告警',
  maintenance: '维护事件',
  pricing: '模型配置',
  settings: '全站配置',
};

type NavGroup = 'research' | 'maintenance' | 'compute';
const navGroups: { id: NavGroup; label: string; items: View[] }[] = [
  { id: 'research', label: '研究', items: ['studies', 'factor-library', 'strategies'] },
  { id: 'compute', label: '任务与算力', items: ['tasks', 'workers', 'autoscaler', 'alerts'] },
  { id: 'maintenance', label: '维护任务', items: ['maintenance', 'pricing', 'settings'] },
];

function initialMarket(): MarketDomain {
  const fromUrl = new URLSearchParams(window.location.search).get('market');
  if (fromUrl === 'cn_a' || fromUrl === 'crypto') return fromUrl;
  try {
    const saved = window.localStorage.getItem('qsuite.market');
    if (saved === 'cn_a' || saved === 'crypto') return saved;
  } catch { /* ignore */ }
  return 'cn_a';
}

export default function App() {
  const [route, setRoute] = useState<AppRoute>(() => parseRoute(window.location.pathname, window.location.search));
  const [market, setMarket] = useState<MarketDomain>(initialMarket);
  const view = route.view;
  const [loadedStrategy, setLoadedStrategy] = useState<{ id: number; name: string; market?: MarketDomain }>();
  const strategyId = route.view === 'strategy' ? route.strategyId : undefined;
  const strategyName = loadedStrategy && loadedStrategy.id === strategyId ? loadedStrategy.name : '#' + strategyId;
  const strategyMarket = loadedStrategy && loadedStrategy.id === strategyId ? loadedStrategy.market : market;
  const onStrategyLoaded = useCallback((name: string, m?: MarketDomain) => {
    if (strategyId) setLoadedStrategy({ id: strategyId, name, market: m });
  }, [strategyId]);
  const [loaded, setLoaded] = useState<{ id: number; name: string; market?: MarketDomain }>();
  const studyId = route.view === 'study' ? route.studyId : undefined;
  const studyName = loaded && loaded.id === studyId ? loaded.name : `#${studyId}`;
  const studyMarket = loaded && loaded.id === studyId ? loaded.market : market;
  const onStudyLoaded = useCallback((name: string, m?: MarketDomain) => {
    if (studyId) setLoaded({ id: studyId, name, market: m });
  }, [studyId]);
  const [loadedRange, setLoadedRange] = useState<{ id: number; name: string; market?: MarketDomain }>();
  const arenaId = route.view === 'mining-arena' ? route.arenaId : undefined;
  const arenaName = loadedRange && loadedRange.id === arenaId ? loadedRange.name : `#${arenaId}`;
  const rangeMarket = loadedRange && loadedRange.id === arenaId ? loadedRange.market : market;
  const onRangeLoaded = useCallback((name: string, m?: MarketDomain) => {
    if (arenaId) setLoadedRange({ id: arenaId, name, market: m });
  }, [arenaId]);
  const changeMarket = useCallback((next: MarketDomain) => {
    setMarket(next);
    try { window.localStorage.setItem('qsuite.market', next); } catch { /* ignore */ }
    const url = new URL(window.location.href);
    url.searchParams.set('market', next);
    window.history.replaceState(null, '', url.pathname + url.search);
  }, []);
  const [openGroup, setOpenGroup] = useState<NavGroup | null>(null);
  const navRef = useRef<HTMLElement>(null);
  const [revision, setRevision] = useState(0);
  const [toast, setToast] = useState<{ message: string; tone: NonNullable<Parameters<Notify>[1]> }>();
  const [auth, setAuth] = useState<AuthState>();
  const [expired, setExpired] = useState(false);
  const [checking, setChecking] = useState(true);
  const [checkError, setCheckError] = useState('');
  const [loggingOut, setLoggingOut] = useState(false);

  const navigate = useCallback((next: AppRoute, options?: { replace?: boolean }) => {
    let target = routePath(next);
    if (next.view === 'studies' || next.view === 'strategies' || next.view === 'factor-library') {
      const currentMarket = new URLSearchParams(window.location.search).get('market');
      if (currentMarket === 'cn_a' || currentMarket === 'crypto') {
        const url = new URL(target, window.location.origin);
        if (!url.searchParams.has('market')) {
          url.searchParams.set('market', currentMarket);
          target = `${url.pathname}${url.search}`;
        }
      }
    }
    const current = window.location.pathname + window.location.search;
    if (current !== target) {
      window.history[options?.replace ? 'replaceState' : 'pushState'](null, '', target);
    }
    setRoute(next);
  }, []);

  const navigateHref = useCallback((href: string, options?: { replace?: boolean }) => {
    const url = new URL(href, window.location.origin);
    const target = `${url.pathname}${url.search}${url.hash}`;
    const current = `${window.location.pathname}${window.location.search}${window.location.hash}`;
    if (current !== target) {
      window.history[options?.replace ? 'replaceState' : 'pushState'](null, '', target);
    }
    setRoute(parseRoute(url.pathname, url.search));
  }, []);

  useEffect(() => {
    const canonical = routePath(route);
    const current = window.location.pathname + window.location.search;
    if (current !== canonical && route.view !== 'studies' && route.view !== 'strategies' && route.view !== 'factor-library') {
      window.history.replaceState(null, '', canonical);
    } else if (window.location.pathname !== canonical.split('?')[0]) {
      window.history.replaceState(null, '', `${canonical.split('?')[0]}${window.location.search}`);
    }
    const title = route.view === 'factor-library'
      ? `${factorLibraryTabLabels[route.tab]} · 因子库`
      : views[route.view];
    document.title = `${title} · QSuite`;
  }, [route]);

  useEffect(() => {
    const onPopState = () => setRoute(parseRoute(window.location.pathname, window.location.search));
    window.addEventListener('popstate', onPopState);
    return () => window.removeEventListener('popstate', onPopState);
  }, []);

  useEffect(() => {
    if (!checking) return;
    const controller = new AbortController();
    api.authMe(controller.signal).then((state) => {
      if (!controller.signal.aborted) setAuth(state);
    }).catch((error) => {
      if (!controller.signal.aborted) setCheckError(errorMessage(error));
    }).finally(() => {
      if (!controller.signal.aborted) setChecking(false);
    });
    return () => controller.abort();
  }, [checking]);

  const enabled = !!auth && (auth.enabled === false || auth.authenticated);

  function signedOut(sessionExpired: boolean) {
    setExpired(sessionExpired);
    setOpenGroup(null);
    setToast(undefined);
    setAuth({ enabled: true, authenticated: false, username: null, role: null, via_token: false });
  }

  useLayoutEffect(() => {
    if (enabled) return setUnauthorizedHandler(() => signedOut(true));
  }, [enabled]);

  const status = useQuery(api.status, { enabled, refresh: revision, interval: view === 'study' ? 3000 : 15000 });
  const pending = status.data?.pending_maintenance_events ?? 0;
  const pendingPricing = status.data?.pending_pricing_changes ?? 0;
  const openLibrary = () => navigate(defaultRouteForView('strategies'));
  const activeGroup = navGroups.find((group) => group.items.includes(defaultRouteForView(view).view));
  const pendingBadge = pending > 0 && (
    <span className="pending-badge mono" aria-label={`${pending} 条待确认`}>{pending}</span>
  );
  const refreshStatus = () => setRevision((value) => value + 1);
  const notify: Notify = (message, tone = 'green') => setToast({ message, tone });

  useEffect(() => {
    if (!toast) return;
    const id = window.setTimeout(() => setToast(undefined), 3500);
    return () => window.clearTimeout(id);
  }, [toast]);

  useEffect(() => {
    if (!openGroup) return;

    const closeOnOutsidePointer = (event: PointerEvent) => {
      if (event.target instanceof Node && !navRef.current?.contains(event.target)) {
        setOpenGroup(null);
      }
    };
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return;
      const nav = navRef.current;
      if (nav?.contains(document.activeElement)) {
        nav.querySelector<HTMLButtonElement>('button[aria-expanded="true"]')?.focus();
      }
      setOpenGroup(null);
    };

    document.addEventListener('pointerdown', closeOnOutsidePointer);
    document.addEventListener('keydown', closeOnEscape);
    return () => {
      document.removeEventListener('pointerdown', closeOnOutsidePointer);
      document.removeEventListener('keydown', closeOnEscape);
    };
  }, [openGroup]);

  async function logout() {
    setLoggingOut(true);
    try {
      await api.logout();
      signedOut(false);
    } catch (error) {
      notify(errorMessage(error), 'red');
    } finally {
      setLoggingOut(false);
    }
  }

  if (!auth) {
    return <main className="auth-screen">
      {checking ? <span className="muted" role="status">加载中…</span>
        : <ErrorText message={checkError} retry={() => setChecking(true)} />}
    </main>;
  }
  if (!enabled) {
    return <LoginView expired={expired} onLogin={() => {
      setExpired(false);
      setCheckError('');
      setAuth(undefined);
      setChecking(true);
    }} />;
  }

  return (
    <NavigationContext.Provider value={navigateHref}>
      <header className="topbar">
        <div className="brand">
          <BrandMark size={20} />
          <span className="brand-divider" aria-hidden="true" />
          <span className="brand-name">QSUITE</span>
        </div>
        {view !== 'study' && view !== 'strategy' && view !== 'mining-arena' && (
          <div className="mode-switch market-switch" role="group" aria-label="市场域切换">
            {(['cn_a', 'crypto'] as const).map((m) => (
              <button type="button" key={m} className={market === m ? 'active' : ''}
                aria-pressed={market === m} onClick={() => changeMarket(m)}>
                {marketLabels[m]}
              </button>
            ))}
          </div>
        )}
        <nav className="top-nav" aria-label="主导航" ref={navRef}>
          {navGroups.map((group) => {
            const isOpen = openGroup === group.id;
            return (
              <div className="nav-group" key={group.id}>
                <button type="button"
                  id={`nav-trigger-${group.id}`}
                  className={`nav-tab ${isOpen || activeGroup === group ? 'selected' : ''}`}
                  aria-haspopup="menu" aria-expanded={isOpen}
                  onClick={() => setOpenGroup(isOpen ? null : group.id)}>
                  {group.label}
                  {group.id === 'maintenance' && pendingBadge}
                  <svg className={`nav-chevron ${isOpen ? 'open' : ''}`} aria-hidden="true"
                    width="12" height="12" viewBox="0 0 12 12" fill="none">
                    <path d="M3 4.5 6 7.5 9 4.5" stroke="currentColor" strokeWidth="1.5"
                      strokeLinecap="round" strokeLinejoin="round" />
                  </svg>
                </button>
                {isOpen && (
                  <div className="nav-dropdown" role="menu" aria-labelledby={`nav-trigger-${group.id}`}>
                    {group.items.map((item) => (
                      <button type="button" key={item} className="nav-dropdown-item" role="menuitem"
                        aria-current={defaultRouteForView(view).view === item ? 'page' : undefined}
                        onClick={() => {
                          navigate(defaultRouteForView(item));
                          setOpenGroup(null);
                        }}>
                        {views[item]}
                        {item === 'maintenance' && pendingBadge}
                      </button>
                    ))}
                  </div>
                )}
              </div>
            );
          })}
        </nav>
        <div className={activeGroup?.id === 'research' ? 'topbar-breadcrumb research-path' : 'topbar-breadcrumb'}>
          {view === 'strategy' ? <>
            <span className="muted">{marketLabels[strategyMarket ?? 'cn_a']}</span>
            <span className="muted" aria-hidden="true">/</span>
            <button className="breadcrumb-link" onClick={() => { if (strategyMarket) changeMarket(strategyMarket); openLibrary(); }}>策略库</button>
            <span className="muted" aria-hidden="true">/</span>
            <span className="truncate" title={strategyName}>{strategyName}</span>
          </> : view === 'study' ? <>
            <span className="muted">{marketLabels[studyMarket ?? 'cn_a']}</span>
            <span className="muted" aria-hidden="true">/</span>
            <button type="button" className="breadcrumb-link" onClick={() => { if (studyMarket) changeMarket(studyMarket); navigate({ view: 'studies', status: 'active' }); }}>研究课题</button>
            <span className="muted" aria-hidden="true">/</span>
            <span className="truncate" title={studyName}>{studyName}</span>
          </> : route.view === 'mining-arena' ? <>
            <span className="muted">{marketLabels[rangeMarket ?? 'cn_a']}</span>
            <span className="muted" aria-hidden="true">/</span>
            <button className="breadcrumb-link" onClick={() => { if (rangeMarket) changeMarket(rangeMarket); navigate({ view: 'factor-library', tab: 'research' }); }}>因子库</button>
            <span className="muted" aria-hidden="true">/</span>
            <button className="breadcrumb-link" onClick={() => { if (rangeMarket) changeMarket(rangeMarket); navigate({ view: 'factor-library', tab: 'arenas' }); }}>挖掘靶场</button>
            <span className="muted" aria-hidden="true">/</span>
            <span className="truncate" title={arenaName}>{arenaName}</span>
          </> : route.view === 'factor-library' ? <>
            <span className="muted">研究</span>
            <span className="muted" aria-hidden="true">/</span>
            <button className="breadcrumb-link" onClick={() => navigate({ view: 'factor-library', tab: 'research' })}>因子库</button>
            <span className="muted" aria-hidden="true">/</span>
            <span>{factorLibraryTabLabels[route.tab]}</span>
          </> : <>
            <span className="muted">{activeGroup?.label}</span>
            <span className="muted" aria-hidden="true">/</span>
            <span>{views[view]}</span>
          </>}
        </div>
        {auth.enabled && (
          <div className="topbar-account">
            <span title={auth.username ?? undefined}>{auth.username}</span>
            <button type="button" className="text-button muted" disabled={loggingOut} onClick={logout}>退出</button>
          </div>
        )}
      </header>
      <main className="console">
        <ErrorText message={status.error && `服务状态 · ${status.error}`} retry={status.retry} />
        {route.view === 'studies' && <StudiesView market={market} route={route}
          authRole={auth.enabled ? auth.role : 'admin'}
          onRouteChange={(next, options) => navigate(next, options)}
          onOpen={(studyId) => navigate({ view: 'study', studyId, jobTab: 'running', factorTab: 'all' })} />}
        {route.view === 'strategies' && <StrategiesView market={market} status={route.status}
          onStatusChange={(status) => navigate({ view: 'strategies', status })}
          onOpen={(strategyId) => navigate({ view: 'strategy', strategyId })} />}
        {route.view === 'strategy' && <StrategyWorkspaceView key={route.strategyId} id={route.strategyId}
          onLoaded={onStrategyLoaded} onDeleted={openLibrary} />}
        {route.view === 'study' && <StudyWorkspaceView key={route.studyId} route={route}
          openLibrary={openLibrary} onCompare={(compareIds) => navigate({ ...route, subview: 'backtest-compare', compareIds })}
          onStudyLoaded={onStudyLoaded} onSubviewChange={(subview, options) => navigate({ ...route, subview }, options)}
          onJobTabChange={(jobTab) => navigate({ ...route, jobTab })}
          onFactorTabChange={(factorTab) => navigate({ ...route, factorTab })}
          status={status.data} pending={pendingPricing}
          openMaintenance={() => navigate({ view: 'maintenance', tab: 'pending' })}
          notify={notify} refreshStatus={refreshStatus} />}
        {route.view === 'factor-library' && <FactorLibraryView route={route} market={market}
          onRouteChange={(next, options) => navigate(next, options)}
          onOpenRange={(id) => navigate({ view: 'mining-arena', arenaId: id, subview: 'overview' })}
          status={status.data} pending={pendingPricing}
          openMaintenance={() => navigate({ view: 'maintenance', tab: 'pending' })}
          notify={notify} refreshStatus={refreshStatus} />}
        {route.view === 'mining-arena' && <MiningArenaDetailView key={route.arenaId} route={route}
          onLoaded={onRangeLoaded}
          onSubviewChange={(subview, options) => navigate({ ...route, subview }, options)}
          onOpenMiningJobs={(miningKind) => navigate({ view: 'factor-library', tab: 'mining', arenaId: route.arenaId, miningKind, jobTab: 'running' })}
          status={status.data} pending={pendingPricing}
          openMaintenance={() => navigate({ view: 'maintenance', tab: 'pending' })}
          notify={notify} refreshStatus={refreshStatus} />}
        {route.view === 'tasks' && <TaskCenter id={route.id}
          open={(id) => navigate({ view: 'tasks', id })}
          onOpenRoute={(href) => {
            const url = new URL(href, window.location.origin);
            navigate(parseRoute(url.pathname, url.search));
          }} />}
        {route.view === 'workers' && <Cluster id={route.id} open={id => navigate({ view: 'workers', id })} />}
        {route.view === 'alerts' && <Alerts />}
        {route.view === 'autoscaler' && <Autoscaler />}
        {route.view === 'maintenance' && <MaintenanceView tab={route.tab}
          onTabChange={(tab) => navigate({ view: 'maintenance', tab })}
          notify={notify} refreshStatus={refreshStatus} />}
        {route.view === 'pricing' && <PricingView notify={notify} refreshStatus={refreshStatus} />}
        {route.view === 'settings' && <SiteSettingsView status={status.data} notify={notify} refreshStatus={refreshStatus} />}
      </main>
      {toast && <div className="toast" role="status"><span className={`dot ${toast.tone}`} />{toast.message}</div>}
    </NavigationContext.Provider>
  );
}
