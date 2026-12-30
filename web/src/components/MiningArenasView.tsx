import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { MarketDomain, MiningArenaStatus } from '../api/types';
import { miningArenaStatusLabels } from './ConsoleUI';
import { barIntervalLabel, cryptoInstrumentLabel } from './crypto';
import { execPriceLabel, neutralizeLabel } from './studyLabels';
import MiningArenaModal from './MiningArenaModal';
import { Empty, ErrorText, Pagination, dateLabel, useQuery } from './ui';
import type { Notify } from './ui';

const pageSize = 50;
const statusFilters: (MiningArenaStatus | 'all')[] = ['active', 'archived', 'all'];

export default function MiningArenasView({
  market,
  onOpenRange,
  notify,
}: {
  market: MarketDomain;
  onOpenRange: (id: number) => void;
  notify: Notify;
}) {
  const [status, setStatus] = useState<MiningArenaStatus | 'all'>('active');
  const [universe, setUniverse] = useState('');
  const [search, setSearch] = useState('');
  const [queryText, setQueryText] = useState('');
  const [offset, setOffset] = useState(0);
  const [creating, setCreating] = useState(false);
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      const next = search.trim();
      setQueryText((prev) => (prev === next ? prev : next));
      setOffset(0);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [search]);

  useEffect(() => {
    setUniverse('');
    setOffset(0);
  }, [market]);

  const read = useCallback(
    (signal: AbortSignal) => api.miningArenas({
      market,
      status: status === 'all' ? undefined : status,
      universe: universe || undefined,
      q: queryText || undefined,
      limit: pageSize,
      offset,
    }, signal),
    [market, status, universe, queryText, offset],
  );
  const query = useQuery(read, { refresh: revision });
  const counts = query.data?.status_counts;
  const items = query.data?.items ?? [];
  const showStatus = status === 'all';
  const isCrypto = market === 'crypto';

  return (
    <section className="view" aria-label="挖掘靶场">
      <div className="toolbar">
        <div className="filter-list" role="group" aria-label="靶场状态筛选">
          {statusFilters.map((key) => {
            const count = key === 'all' ? counts?.total : counts?.[key];
            return (
              <button
                type="button"
                key={key}
                className={`filter ${status === key ? 'selected' : ''}`}
                aria-pressed={status === key}
                onClick={() => { setStatus(key); setOffset(0); }}
              >
                {key === 'all' ? '全部' : miningArenaStatusLabels[key]}
                <span className="mono muted">{count ?? '—'}</span>
              </button>
            );
          })}
        </div>
        <div className="toolbar-actions">
          <input
            type="search"
            style={{ width: 190 }}
            aria-label="搜索靶场"
            placeholder="搜索靶场名称或 ID"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          <select
            style={{ width: 150 }}
            aria-label="筛选标的池"
            value={universe}
            onChange={(e) => { setUniverse(e.target.value); setOffset(0); }}
          >
            <option value="">{isCrypto ? '全部标的' : '全部股票池'}</option>
            {(query.data?.universes ?? []).map((u) => (
              <option key={u} value={u}>{isCrypto ? cryptoInstrumentLabel(u) : u}</option>
            ))}
          </select>
          <button type="button" className="button primary" onClick={() => setCreating(true)}>
            新建靶场
          </button>
        </div>
      </div>

      <ErrorText message={query.error} retry={query.retry} />

      <div className="surface table-scroll">
        <table className="data-table">
          <thead>
            <tr>
              <th className="numeric">ID</th>
              <th>靶场名称</th>
              <th>{isCrypto ? '标的 / 周期 / 口径' : '股票池 / 口径'}</th>
              <th>闭合时间窗</th>
              {showStatus && <th>状态</th>}
              <th className="numeric">排斥圈因子</th>
              <th className="numeric">运行任务</th>
              <th>更新时间</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => {
              const r = item.arena;
              return (
                <tr key={r.id} className="clickable-row" onClick={() => onOpenRange(r.id)}>
                  <td className="numeric mono muted">#{r.id}</td>
                  <td>
                    <button type="button" className="text-button strong">{r.name}</button>
                    {r.description && (
                      <div className="muted truncate" style={{ maxWidth: '34ch' }} title={r.description}>
                        {r.description}
                      </div>
                    )}
                  </td>
                  <td>
                    <span className="mono">{isCrypto ? cryptoInstrumentLabel(r.universe) : r.universe}</span>
                    <span className="muted">
                      {isCrypto
                        ? ` · ${barIntervalLabel(r.bar_interval)} · ${r.fee_bps} bps · ${execPriceLabel(r.exec_price, 'crypto')}`
                        : ` · ${neutralizeLabel(r.neutralize)} · ${execPriceLabel(r.exec_price, 'cn_a')}`}
                    </span>
                  </td>
                  <td className="mono nowrap">{r.start_date} ~ {r.end_date}</td>
                  {showStatus && (
                    <td className={r.status === 'archived' ? 'muted' : undefined}>
                      {miningArenaStatusLabels[r.status]}
                    </td>
                  )}
                  <td className="numeric mono">
                    {item.accepted_factor_count}
                    {item.rejected_factor_count > 0 && (
                      <span className="muted"> / {item.rejected_factor_count} 淘汰</span>
                    )}
                  </td>
                  <td className="numeric mono">
                    {item.active_task_count > 0
                      ? <span className="green">{item.active_task_count}</span>
                      : <span className="muted">0</span>}
                  </td>
                  <td className="mono muted nowrap">{dateLabel(r.updated_at)}</td>
                </tr>
              );
            })}
            {!items.length && (
              <tr>
                <td colSpan={showStatus ? 8 : 7}>
                  <Empty>{query.loading ? '正在加载挖掘靶场…' : '暂无匹配的挖掘靶场'}</Empty>
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>

      <Pagination
        page={offset / pageSize}
        hasNext={offset + pageSize < (query.data?.total ?? 0)}
        onChange={(p) => setOffset(p * pageSize)}
      />

      <div className="muted" style={{ fontSize: 12 }}>
        挖掘靶场锁定标的池、评估口径与闭合截止日，隔离 Gate 2 相关性排斥圈，并为不同 LLM / GRU 模型提供同口径横向效率对比基准。
      </div>

      {creating && (
        <MiningArenaModal
          market={market}
          onClose={() => setCreating(false)}
          onSaved={(created) => {
            setCreating(false);
            setRevision((v) => v + 1);
            notify(`已创建挖掘靶场「${created.name}」`, 'green');
            onOpenRange(created.id);
          }}
        />
      )}
    </section>
  );
}
