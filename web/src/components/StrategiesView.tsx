import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { MarketDomain } from '../api/types';
import type { StrategyFilter } from '../routes';
import { dateLabel, Empty, ErrorText, Pagination, useQuery } from './ui';
import { usePageSearch } from './usePageSearch';
import NewStrategyModal from './NewStrategyModal';

const filters = { all: '全部', ready: '已就绪', failed: '编译失败', never: '未编译' };
const statuses = { succeeded: '已就绪', failed: '编译失败', never: '未编译', building: '编译中' };

export default function StrategiesView({ market, status, onStatusChange, onOpen }: {
  market: MarketDomain; status: StrategyFilter; onStatusChange: (status: StrategyFilter) => void; onOpen: (id: number) => void;
}) {
  const [creating, setCreating] = useState(false);
  const { search, setSearch, q, page, setPage, offset } = usePageSearch();
  useEffect(() => setPage(0), [status, market, setPage]);
  const { data, error, retry, loading } = useQuery(useCallback((signal: AbortSignal) =>
    api.strategies({ market, status: status === 'all' ? undefined : status, q, limit: 50, offset }, signal),
  [market, status, q, offset]));

  return <section className="view" aria-label="策略库">
    <div className="toolbar">
      <div className="filter-list">{(Object.keys(filters) as StrategyFilter[]).map(key =>
        <button key={key} className={status === key ? 'filter selected' : 'filter'} aria-pressed={status === key}
          onClick={() => onStatusChange(key)}>{filters[key]}
          <span className="mono muted">{data?.counts[key === 'all' ? 'total' : key] ?? '—'}</span>
        </button>)}</div>
      <div className="toolbar-actions study-tools">
        <input placeholder="搜索策略名称或说明" value={search} onChange={e => setSearch(e.target.value)} />
        <button className="button primary" onClick={() => setCreating(true)}>新建策略</button>
      </div>
    </div>
    <ErrorText message={error} retry={retry} />
    <div className="surface table-scroll" aria-busy={loading}>
      <table className="data-table"><thead><tr>
        <th>ID</th><th>策略名称</th><th>最新构建</th><th>因子槽位</th><th>编译状态</th><th className="numeric">回测次数</th><th>更新时间</th>
      </tr></thead><tbody>
        {data?.items.map(({ id, name, description, latest_build: build, factor_slots, last_compile_status: state, run_count, updated_at }) =>
          <tr key={id} className="clickable-row" onClick={() => onOpen(id)}>
            <td className="mono muted">#{id}</td>
            <td><button className="text-button truncate work-title" title={name}>{name}</button>
              <div className="muted truncate work-title" title={description}>{description}</div></td>
            <td className="mono nowrap">{build ? 'v' + build.build_seq + ' · ' + build.meta_version : '—'}</td>
            <td>{factor_slots.length ? factor_slots.map(f => <span className="work-pill mono" key={f.slot}>{f.slot}</span>) : '无'}</td>
            <td className="nowrap">{statuses[state]} {state === 'succeeded' && build &&
              <span className="mono muted">{build.compile_duration_ms}ms</span>}</td>
            <td className="numeric mono">{run_count}</td><td className="mono muted nowrap">{dateLabel(updated_at)}</td>
          </tr>)}
      </tbody></table>
      {data && !data.total && <Empty>暂无匹配的策略</Empty>}
    </div>
    {data && <div className="toolbar"><span className="muted">共 {data.total} 项</span>
      <Pagination page={page} hasNext={offset + 50 < data.total} onChange={setPage} /></div>}
    {creating && <NewStrategyModal onClose={() => setCreating(false)} onCreated={onOpen} />}
  </section>;
}
