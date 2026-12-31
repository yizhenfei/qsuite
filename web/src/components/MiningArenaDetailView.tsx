import { periodGateEntries } from './periodGates';
import { styleConstraints } from './styleGate';
import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type {
  FactorKind,
  MarketDomain,
  MiningArenaDetail,
  MiningArenaFactorOrigin,
  MiningArenaFactorStatus,
  ServiceStatus,
} from '../api/types';
import type { MiningArenaRoute, MiningArenaSubview } from '../routes';
import {
  miningArenaFactorOriginLabels,
  miningArenaFactorStatusLabels,
  miningArenaStatusLabels,
} from './ConsoleUI';
import { barIntervalLabel, cryptoInstrumentLabel, factorSharpeOrIr } from './crypto';
import FactorDrawer, { FactorKindPill, factorName, metric, percent } from './FactorDrawer';
import MiningArenaModal from './MiningArenaModal';
import NewGpRunModal from './NewGpRunModal';
import NewGruRunModal from './NewGruRunModal';
import NewJobModal from './NewJobModal';
import { execPriceLabel, neutralizeLabel, useStudyLabels } from './studyLabels';
import { DEFAULT_USD_TO_CNY, Dialog, Empty, ErrorText, Pagination, decimalText, errorMessage, money, useQuery } from './ui';
import type { Notify } from './ui';

const navItems: [MiningArenaSubview, string][] = [
  ['overview', '靶场概览'],
  ['factors', '排斥圈因子'],
  ['models', '模型效率对比'],
];

const factorPageSize = 50;

function RangeOverview({
  detail,
  onEdit,
  onToggleArchive,
  onNewJob,
  onNewGru,
  onNewGp,
}: {
  detail: MiningArenaDetail;
  onEdit: () => void;
  onToggleArchive: () => void;
  onNewJob: () => void;
  onNewGru: () => void;
  onNewGp: () => void;
}) {
  const r = detail.arena;
  const labels = useStudyLabels();
  const isCrypto = r.market === 'crypto';
  const cards = isCrypto
    ? [
        ['交易标的', cryptoInstrumentLabel(r.universe)],
        ['K 线周期', barIntervalLabel(r.bar_interval)],
        ['基准标的', cryptoInstrumentLabel(r.benchmark)],
        ['单边手续费率', `${r.fee_bps} bps`],
      ]
    : [
        ['股票池', labels.universe(r.universe)],
        ['基准指数', labels.benchmark(r.benchmark)],
        ['中性化方式', neutralizeLabel(r.neutralize)],
        ['成交价口径', execPriceLabel(r.exec_price, r.market)],
      ];

  const gateEntries: [string, string][] = [];
  const primaryHorizon = r.ic_horizon ?? 1;
  if (!isCrypto && primaryHorizon !== 1) {
    gateEntries.push(['主准入周期', `${primaryHorizon}d`]);
  }
  if (r.min_rank_ic != null) {
    gateEntries.push([`最低 ${primaryHorizon}d RankIC`, `>= ${r.min_rank_ic}`]);
  }
  if (r.min_rank_ic_ann_ir != null) {
    gateEntries.push([`最低 ${primaryHorizon}d 年化 RankIC IR`, `>= ${r.min_rank_ic_ann_ir}`]);
  }
  if (r.max_two_sided_turnover != null) {
    gateEntries.push(['最大双边换手', `<= ${r.max_two_sided_turnover}`]);
  }
  if (r.min_margin_bps != null) {
    gateEntries.push(['最低单位换手收益', `>= ${r.min_margin_bps} bps`]);
  }
  if (r.min_rank_autocorr_1d != null) {
    gateEntries.push(['最低 1 日秩自相关', `>= ${r.min_rank_autocorr_1d}`]);
  }

  if (!isCrypto) gateEntries.push(...periodGateEntries(r));
  const style = styleConstraints(r);
  if (style.length) gateEntries.push(['风格准入', style.join(' · ')]);

  return (
    <section className="view" aria-label="靶场概览">
      <div className="toolbar">
        <span className="muted">
          闭合挖掘窗 <span className="mono strong" style={{ color: 'var(--text)' }}>{r.start_date} ~ {r.end_date}</span>
          {r.status === 'archived' && ' · 已归档（只读）'}
        </span>
        <div className="toolbar-actions">
          <button type="button" className="button" onClick={onEdit}>
            {detail.is_locked ? '编辑名称/说明' : '编辑靶场'}
          </button>
          {r.status === 'active' && (
            <>
              {!isCrypto && (
                <button type="button" className="button" onClick={onNewGp}>发起 GP 挖掘</button>
              )}
              <button type="button" className="button" onClick={onNewGru}>发起 GRU 挖掘</button>
              <button type="button" className="button primary" onClick={onNewJob}>发起 LLM 挖掘</button>
            </>
          )}
        </div>
      </div>

      <div className="factor-grid">
        {cards.map(([k, v]) => (
          <dl className="surface factor-card" key={k}>
            <dt className="muted">{k}</dt>
            <dd className="mono">{v}</dd>
          </dl>
        ))}
      </div>

      {gateEntries.length > 0 && (
        <div className="factor-grid">
          {gateEntries.map(([k, v]) => (
            <dl className="surface factor-card" key={k}>
              <dt className="muted">{k}</dt>
              <dd className="mono">{v}</dd>
            </dl>
          ))}
        </div>
      )}

      <div className="field-grid two">
        <dl className="surface factor-card">
          <dt className="muted">排斥圈因子（accepted）</dt>
          <dd className="mono">{detail.accepted_factor_count} 项（已淘汰 {detail.rejected_factor_count}）</dd>
        </dl>
        <dl className="surface factor-card">
          <dt className="muted">累计挖掘任务</dt>
          <dd className="mono">
            LLM {detail.job_count} · GRU {detail.gru_run_count}
            {(!isCrypto || (detail.gp_run_count ?? 0) > 0) && ` · GP ${detail.gp_run_count ?? 0}`}
            {detail.active_task_count > 0 && <span className="green">（{detail.active_task_count} 进行中）</span>}
          </dd>
        </dl>
      </div>

      <div className="surface factor-card" style={{ display: 'grid', gap: 6 }}>
        <span className="muted">用途说明</span>
        <div>{r.description || '—'}</div>
        {detail.is_locked && (
          <div className="muted" style={{ fontSize: 12 }}>
            靶场已产生任务或因子记录，口径与闭合区间锁定只读，保障跨模型对比公平与发现水印一致。
          </div>
        )}
      </div>

      <button type="button" className="text-button muted void-study" onClick={onToggleArchive}>
        {r.status === 'active' ? '归档此靶场…' : '重新启用此靶场…'}
      </button>
    </section>
  );
}

function RangeFactors({
  detail,
  onMutated,
  notify,
}: {
  detail: MiningArenaDetail;
  onMutated: () => void;
  notify: Notify;
}) {
  const r = detail.arena;
  const isCrypto = r.market === 'crypto';
  const [statusFilter, setStatusFilter] = useState<MiningArenaFactorStatus | 'all'>('all');
  const [kindFilter, setKindFilter] = useState<FactorKind | ''>('');
  const [originFilter, setOriginFilter] = useState<MiningArenaFactorOrigin | ''>('');
  const [search, setSearch] = useState('');
  const [q, setQ] = useState('');
  const [offset, setOffset] = useState(0);
  const [selected, setSelected] = useState<number>();
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      const trimmed = search.trim();
      setQ((prev) => (prev === trimmed ? prev : trimmed));
      setOffset(0);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [search]);

  const read = useCallback(
    (signal: AbortSignal) => api.miningArenaFactors(r.id, {
      status: statusFilter === 'all' ? undefined : statusFilter,
      kind: kindFilter || undefined,
      origin: originFilter || undefined,
      q: q || undefined,
      limit: factorPageSize,
      offset,
    }, signal),
    [r.id, statusFilter, kindFilter, originFilter, q, offset],
  );
  const query = useQuery(read, { refresh: revision });
  const items = query.data?.items ?? [];

  return (
    <section className="view" aria-label="排斥圈因子">
      <div className="toolbar">
        <div className="filter-list">
          {(['all', 'accepted', 'rejected'] as const).map((key) => {
            const count = key === 'all'
              ? (query.data ? query.data.accepted_count + query.data.rejected_count : undefined)
              : key === 'accepted' ? query.data?.accepted_count : query.data?.rejected_count;
            return (
              <button
                type="button"
                key={key}
                className={`filter ${statusFilter === key ? 'selected' : ''}`}
                aria-pressed={statusFilter === key}
                onClick={() => { setStatusFilter(key); setOffset(0); }}
              >
                {key === 'all' ? '全部' : key === 'accepted' ? '已采纳（排斥圈内）' : '已淘汰'}
                <span className="mono muted">{count ?? '—'}</span>
              </button>
            );
          })}
        </div>
        <div className="toolbar-actions">
          <input
            type="search"
            style={{ width: 180 }}
            placeholder="搜索 ID 或名称"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          <select value={kindFilter} onChange={(e) => { setKindFilter(e.target.value as FactorKind | ''); setOffset(0); }}>
            <option value="">全部类型</option>
            <option value="expr">EXPR</option>
            <option value="gru">GRU</option>
          </select>
          <select value={originFilter} onChange={(e) => { setOriginFilter(e.target.value as MiningArenaFactorOrigin | ''); setOffset(0); }}>
            <option value="">全部来源</option>
            {(['llm', 'gru', 'gp', 'import'] as const).map((o) => (
              <option key={o} value={o}>{miningArenaFactorOriginLabels[o]}</option>
            ))}
          </select>
        </div>
      </div>

      <ErrorText message={query.error} retry={query.retry} />

      <div className="surface table-scroll">
        <table className="data-table">
          <thead>
            <tr>
              <th className="numeric">ID</th>
              <th>因子名称</th>
              <th>类型</th>
              <th>来源</th>
              {statusFilter === 'all' && <th>状态</th>}
              <th className="numeric">{isCrypto ? '扣费净夏普' : 'IR'}</th>
              <th className="numeric">{isCrypto ? '收益回撤比' : 'Fitness'}</th>
              <th className="numeric">{isCrypto ? '日均换手' : '双边换手'}</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => (
              <tr key={item.factor_id} className="clickable-row" onClick={() => setSelected(item.factor_id)}>
                <td className="numeric mono muted">#{item.factor_id}</td>
                <td className="mono">{factorName(item.name)}</td>
                <td><FactorKindPill kind={item.kind} /></td>
                <td className="muted">{miningArenaFactorOriginLabels[item.origin]}</td>
                {statusFilter === 'all' && (
                  <td className={item.status === 'accepted' ? 'green' : 'muted'}>
                    {miningArenaFactorStatusLabels[item.status]}
                  </td>
                )}
                <td className="numeric mono">{metric(factorSharpeOrIr(r.market, item.eval))}</td>
                <td className="numeric mono">{metric(item.eval.fitness)}</td>
                <td className="numeric mono">{percent(item.eval.two_sided_turnover)}</td>
              </tr>
            ))}
            {!items.length && (
              <tr>
                <td colSpan={statusFilter === 'all' ? 8 : 7}>
                  <Empty>{query.loading ? '正在加载排斥圈因子…' : '本靶场暂无符合条件的因子'}</Empty>
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>

      <Pagination
        page={offset / factorPageSize}
        hasNext={offset + factorPageSize < (query.data?.total ?? 0)}
        onChange={(p) => setOffset(p * factorPageSize)}
      />

      {selected != null && (
        <FactorDrawer
          id={selected}
          market={r.market}
          rangeContext={{ arenaId: r.id, arenaName: r.name, icHorizon: r.ic_horizon ?? 1 }}
          notify={notify}
          onNavigate={setSelected}
          onClose={() => setSelected(undefined)}
          onUpdated={() => { setRevision((v) => v + 1); onMutated(); }}
        />
      )}
    </section>
  );
}

function RangeModelStats({ detail }: { detail: MiningArenaDetail }) {
  const r = detail.arena;
  const read = useCallback((signal: AbortSignal) => api.miningArenaModelStats(r.id, signal), [r.id]);
  const query = useQuery(read);
  const rows = query.data ?? [];

  return (
    <section className="view" aria-label="模型效率对比">
      <div className="muted" style={{ fontSize: 12 }}>
        以下模型均在同一靶场（<span className="mono">{r.name}</span> · <span className="mono">{r.start_date} ~ {r.end_date}</span>）下执行，可直接横向对比挖掘效率与单因子成本。
      </div>
      <ErrorText message={query.error} retry={query.retry} />
      <div className="surface table-scroll">
        <table className="data-table">
          <thead>
            <tr>
              <th>模型 / 服务商</th>
              <th className="numeric">任务数</th>
              <th className="numeric">总轮次</th>
              <th className="numeric">总生成</th>
              <th className="numeric">总有效</th>
              <th className="numeric">通过率</th>
              <th className="numeric">单因子均摊成本</th>
              <th className="numeric">Fitness 成本</th>
              <th className="numeric">累计消耗</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row, idx) => (
              <tr key={`${row.model_id ?? 'none'}-${row.pricing_model}-${idx}`}>
                <td>
                  <div className="mono strong">{row.model_display_name || row.pricing_model}</div>
                  {row.provider_name && <div className="muted" style={{ fontSize: 11 }}>{row.provider_name}</div>}
                </td>
                <td className="numeric mono">{row.job_count}</td>
                <td className="numeric mono">{row.total_rounds}</td>
                <td className="numeric mono">{row.total_generated}</td>
                <td className="numeric mono">{row.total_accepted}</td>
                <td className="numeric mono green">
                  {row.pass_rate != null ? `${(row.pass_rate * 100).toFixed(1)}%` : '—'}
                </td>
                <td className="numeric mono strong">
                  {row.cost_per_factor != null
                    ? (row.currency === 'CORE_H' ? `${decimalText(row.cost_per_factor, 2)} 核时` : money(row.cost_per_factor, row.currency, 4))
                    : '—'}
                </td>
                <td className="numeric mono">
                  {row.fitness_cost != null
                    ? (row.currency === 'CORE_H' ? `${decimalText(row.fitness_cost, 2)} 核时` : money(row.fitness_cost, row.currency, 4))
                    : '—'}
                </td>
                <td className="numeric mono">
                  {row.currency === 'CORE_H' ? `${decimalText(row.total_cost, 2)} 核时` : money(row.total_cost, row.currency, 4)}
                </td>
              </tr>
            ))}
            {!rows.length && (
              <tr>
                <td colSpan={9}>
                  <Empty>{query.loading ? '正在统计模型效率…' : '暂无可对比的挖掘记录'}</Empty>
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </section>
  );
}

export default function MiningArenaDetailView({
  route,
  onLoaded,
  onSubviewChange,
  onOpenMiningJobs,
  status,
  notify,
  refreshStatus,
}: {
  route: MiningArenaRoute;
  onLoaded: (name: string, market?: MarketDomain) => void;
  onSubviewChange: (subview: MiningArenaSubview, options?: { replace?: boolean }) => void;
  onOpenMiningJobs: (kind: 'llm' | 'gru' | 'gp') => void;
  status?: ServiceStatus;
  pending: number;
  openMaintenance: () => void;
  notify: Notify;
  refreshStatus: () => void;
}) {
  const [revision, setRevision] = useState(0);
  const [editing, setEditing] = useState(false);
  const [confirmToggle, setConfirmToggle] = useState(false);
  const [toggleBusy, setToggleBusy] = useState(false);
  const [toggleError, setToggleError] = useState<string>();
  const [creatingJob, setCreatingJob] = useState(false);
  const [creatingGru, setCreatingGru] = useState(false);
  const [creatingGp, setCreatingGp] = useState(false);

  const read = useCallback((signal: AbortSignal) => api.miningArena(route.arenaId, signal), [route.arenaId]);
  const query = useQuery(read, { refresh: revision });
  const detail = query.data;
  const r = detail?.arena;

  useEffect(() => {
    if (r) onLoaded(r.name, r.market);
  }, [r?.name, r?.market, onLoaded]);

  if (!detail || !r) {
    return query.loading ? <Empty>正在加载挖掘靶场…</Empty> : <ErrorText message={query.error} retry={query.retry} />;
  }

  const nextStatus = r.status === 'active' ? 'archived' : 'active';

  async function toggleStatus() {
    setToggleBusy(true);
    setToggleError(undefined);
    try {
      const updated = await api.updateMiningArena(r!.id, { status: nextStatus });
      query.update(() => updated);
      setConfirmToggle(false);
      refreshStatus();
      notify(nextStatus === 'archived' ? `已归档靶场「${r!.name}」` : `已重新启用靶场「${r!.name}」`, nextStatus === 'archived' ? 'muted' : 'green');
    } catch (cause) {
      setToggleError(errorMessage(cause));
    } finally {
      setToggleBusy(false);
    }
  }

  return (
    <div className="study-workspace">
      <aside className="surface study-sidebar">
        <div className="study-stage">
          <span className="muted">闭合挖掘窗</span>
          <strong className="mono">{r.start_date}<br />~ {r.end_date}</strong>
          <span className="muted" style={{ fontSize: 12 }}>
            {r.market === 'crypto'
              ? `${cryptoInstrumentLabel(r.universe)} · ${barIntervalLabel(r.bar_interval)}`
              : `${r.universe} · ${neutralizeLabel(r.neutralize)}`}
          </span>
          {r.status === 'archived' && <span className="muted" style={{ fontSize: 12 }}>{miningArenaStatusLabels.archived}（只读）</span>}
        </div>
        <nav className="study-menu" aria-label="挖掘靶场导航">
          {navItems.map(([key, title]) => (
            <button
              type="button"
              key={key}
              aria-current={route.subview === key ? 'page' : undefined}
              onClick={() => onSubviewChange(key)}
            >
              {title}
            </button>
          ))}
        </nav>
      </aside>
      <div className="study-canvas view">
        <ErrorText message={query.error} retry={query.retry} />
        {route.subview === 'overview' && (
          <RangeOverview
            detail={detail}
            onEdit={() => setEditing(true)}
            onToggleArchive={() => { setToggleError(undefined); setConfirmToggle(true); }}
            onNewJob={() => setCreatingJob(true)}
            onNewGru={() => setCreatingGru(true)}
            onNewGp={() => setCreatingGp(true)}
          />
        )}
        {route.subview === 'factors' && (
          <RangeFactors detail={detail} onMutated={() => setRevision((v) => v + 1)} notify={notify} />
        )}
        {route.subview === 'models' && <RangeModelStats detail={detail} />}
      </div>

      {editing && (
        <MiningArenaModal
          market={r.market}
          existing={detail}
          onClose={() => setEditing(false)}
          onSaved={() => {
            setEditing(false);
            setRevision((v) => v + 1);
            notify('已更新靶场信息', 'green');
          }}
        />
      )}

      {creatingJob && (
        <NewJobModal
          range={r}
          usdToCny={status?.usd_to_cny ?? DEFAULT_USD_TO_CNY}
          onClose={() => setCreatingJob(false)}
          onCreated={(job) => {
            setCreatingJob(false);
            setRevision((v) => v + 1);
            refreshStatus();
            notify(`已提交 LLM 挖掘任务 #${job.id}`, 'green');
            onOpenMiningJobs('llm');
          }}
        />
      )}

      {creatingGru && (
        <NewGruRunModal
          range={r}
          onClose={() => setCreatingGru(false)}
          onCreated={(run) => {
            setCreatingGru(false);
            setRevision((v) => v + 1);
            refreshStatus();
            notify(`已提交 GRU 挖掘任务 #${run.id}`, 'green');
            onOpenMiningJobs('gru');
          }}
        />
      )}

      {creatingGp && (
        <NewGpRunModal
          range={r}
          onClose={() => setCreatingGp(false)}
          onCreated={(run) => {
            setCreatingGp(false);
            setRevision((v) => v + 1);
            refreshStatus();
            notify(`已提交 GP 演化任务 #${run.task_id}`, 'green');
            onOpenMiningJobs('gp');
          }}
        />
      )}

      {confirmToggle && (
        <Dialog
          title={nextStatus === 'archived' ? '确认归档此靶场？' : '确认重新启用此靶场？'}
          busy={toggleBusy}
          onClose={() => setConfirmToggle(false)}
        >
          <div className="dialog-body form-stack">
            {nextStatus === 'archived' ? (
              <>
                <p>归档「{r.name}」后将转为只读，不再允许提交新的挖掘任务或单因子评测。</p>
                {detail.active_task_count > 0 && (
                  <div className="study-warning amber">
                    归档将自动取消 {detail.active_task_count} 个运行中或排队中的任务（LLM 挖掘 / GRU 挖掘 / GP 演化 / 靶场评测）。
                  </div>
                )}
              </>
            ) : (
              <p>重新启用「{r.name}」后可继续在原闭合口径下发起挖掘与评测任务。</p>
            )}
            <ErrorText message={toggleError} />
          </div>
          <footer className="dialog-footer">
            <button type="button" className="button muted" disabled={toggleBusy} onClick={() => setConfirmToggle(false)}>
              取消
            </button>
            <button
              type="button"
              className={nextStatus === 'archived' ? 'button danger' : 'button primary'}
              disabled={toggleBusy}
              onClick={toggleStatus}
            >
              {toggleBusy ? '处理中…' : nextStatus === 'archived' ? '确认归档' : '确认启用'}
            </button>
          </footer>
        </Dialog>
      )}
    </div>
  );
}
