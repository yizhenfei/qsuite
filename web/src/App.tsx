import { useEffect, useState } from 'react';
import { api } from './api/client';
import JobsView from './components/JobsView';
import MaintenanceView from './components/MaintenanceView';
import PricingView from './components/PricingView';
import { BrandMark, ErrorText, useQuery } from './components/ui';
import type { Notify } from './components/ui';

const views = {
  jobs: '挖掘任务',
  maintenance: '维护事件',
  pricing: '模型报价',
};
type View = keyof typeof views;

export default function App() {
  const [view, setView] = useState<View>('jobs');
  const [revision, setRevision] = useState(0);
  const [toast, setToast] = useState<{ message: string; tone: NonNullable<Parameters<Notify>[1]> }>();
  const status = useQuery(api.status, { refresh: revision, interval: view === 'jobs' ? 3000 : 15000 });
  const pending = status.data?.pending_maintenance_events ?? 0;
  const refreshStatus = () => setRevision((value) => value + 1);
  const notify: Notify = (message, tone = 'green') => setToast({ message, tone });

  useEffect(() => {
    if (!toast) return;
    const id = window.setTimeout(() => setToast(undefined), 3500);
    return () => window.clearTimeout(id);
  }, [toast]);

  return (
    <>
      <header className="topbar">
        <div className="brand">
          <BrandMark size={20} />
          <span className="brand-divider" aria-hidden="true" />
          <span className="brand-name">QSUITE</span>
        </div>
        <nav className="top-nav" aria-label="主导航">
          {(Object.keys(views) as View[]).map((item) => (
            <button type="button" key={item} aria-current={view === item ? 'page' : undefined}
              className={`nav-tab ${view === item ? 'selected' : ''}`} onClick={() => setView(item)}>
              {views[item]}
              {item === 'maintenance' && pending > 0 && (
                <span className="pending-badge mono" aria-label={`${pending} 条待确认`}>{pending}</span>
              )}
            </button>
          ))}
        </nav>
      </header>
      <main className="console">
        <ErrorText message={status.error && `服务状态 · ${status.error}`} retry={status.retry} />
        {view === 'jobs' && <JobsView status={status.data} pending={pending}
          openMaintenance={() => setView('maintenance')} notify={notify} refreshStatus={refreshStatus} />}
        {view === 'maintenance' && <MaintenanceView notify={notify} refreshStatus={refreshStatus} />}
        {view === 'pricing' && <PricingView notify={notify} refreshStatus={refreshStatus} />}
      </main>
      {toast && <div className="toast" role="status"><span className={`dot ${toast.tone}`} />{toast.message}</div>}
    </>
  );
}
