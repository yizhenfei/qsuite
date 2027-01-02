import { useState } from 'react';
import type { ReactNode } from 'react';
import type { FactorSetItemSummary, StudyFactorSetRecord } from '../api/types';
import { dateLabel, Empty, Pagination } from './ui';
import { formatFactorSetLineage, formatFactorSetRules } from './combine';
import { factorName, metric, percent } from './FactorDrawer';
import { Cne5Cells, Cne5Headers } from './Cne5Screening';
import { isRollingFactorSet } from './rollingFactorSet';

function useRows<T>(rows: T[], size: number, match: (row: T) => string, label: string, initialRow = 0) {
  const [search, setSearch] = useState('');
  const [index, setIndex] = useState(() => Math.floor(Math.max(0, initialRow) / size));
  const term = search.trim().toLowerCase();
  const filtered = term ? rows.filter(row => match(row).toLowerCase().includes(term)) : rows;
  const page = Math.min(index, Math.max(0, Math.ceil(filtered.length / size) - 1));
  return {
    visible: filtered.slice(page * size, (page + 1) * size),
    input: <input type="search" value={search} aria-label={label} placeholder={label}
      onKeyDown={e => { if (e.key === 'Enter' && !e.nativeEvent.isComposing) e.preventDefault(); }}
      onChange={e => { setSearch(e.target.value); setIndex(0); }} />,
    pagination: <Pagination page={page} hasNext={(page + 1) * size < filtered.length} onChange={setIndex} />,
  };
}

export function FactorSetBuildProgress({ set }: { set: StudyFactorSetRecord }) {
  if (set.status === 'failed') {
    return <span className="red wrap-anywhere">构建失败{set.error_message ? `：${set.error_message}` : ''}</span>;
  }
  if (set.status === 'cancelled') {
    return <span className="muted">已取消构建</span>;
  }
  const total = set.progress_total ?? 0;
  const pct = set.status === 'running' && total > 0
    ? Math.min(100, Math.round((set.progress_done / total) * 100))
    : 0;
  const text = set.status === 'queued'
    ? (total > 0 ? `排队等待执行 · 候选 ${total} 项` : '排队等待执行')
    : `${set.build_stage || '正交去重'} · ${set.progress_done}${total > 0 ? ` / ${total}` : ''}`;
  return (
    <div className="seed-progress-cell">
      <div className="seed-progress-track" aria-hidden="true">
        <div className="seed-progress-fill" style={{ width: `${pct}%` }} />
      </div>
      <span className="mono muted">{text}</span>
    </div>
  );
}

export function SetTable({ sets, selected, highlightTaskId, onOpen, actions }: {
  sets: StudyFactorSetRecord[]; selected?: number | null; highlightTaskId?: number; onOpen: (id: number) => void;
  actions?: (set: StudyFactorSetRecord) => ReactNode;
}) {
  const picking = !actions;
  const { visible, input, pagination } = useRows(sets, picking ? 5 : 20,
    s => `#${s.id} ${s.name} ${s.description ?? ''} ${s.spec.scope_universe ?? ''}`, '搜索编号、名称、说明或子池', sets.findIndex(s => s.id === selected));
  const hiddenChoice = picking && selected != null && !visible.some(s => s.id === selected)
    ? sets.find(s => s.id === selected) : undefined;
  return <>
    {(!picking || sets.length > 5) && input}
    {hiddenChoice && <span className="muted wrap-anywhere">已选因子集 #{hiddenChoice.id} {hiddenChoice.name}</span>}
    <div className="surface table-scroll">
      <table className="data-table compact factor-table">
        <thead><tr>{picking && <th />}<th className="numeric">{picking ? '#ID' : 'ID'}</th>
          <th>{picking ? '因子集名称' : '因子集名称 / 说明'}</th><th>来源谱系</th><th className="numeric">因子数</th>
          <th className="numeric">{picking ? '均值 IR' : '均值 IR / Fitness'}</th>
          <th className="numeric">{picking ? '均值换手' : '均值换手 / 自相关'}</th>
          {actions && <th className="numeric">操作</th>}</tr></thead>
        <tbody>{visible.map(s => {
          const isReady = !s.status || s.status === 'ready';
          const rowClass = [
            'clickable-row',
            selected === s.id ? 'factor-row-selected' : '',
            highlightTaskId != null && s.build_task_id === highlightTaskId ? 'linked-task' : '',
          ].filter(Boolean).join(' ');
          return <tr key={s.id} onClick={() => onOpen(s.id)} className={rowClass}>
            {picking && <td><input type="radio" name="factorSet" aria-label={s.name} checked={selected === s.id}
              onChange={() => onOpen(s.id)} /></td>}
            <td className="numeric mono">#{s.id}{actions && <div className="muted nowrap">{dateLabel(s.created_at)}</div>}</td>
            <td className="factor-name">{picking ? s.name : <>
              <button type="button" className="text-button">{s.name}</button>
              {(s.description || formatFactorSetRules(s.spec).length > 0) && (() => {
                const sub = s.description || formatFactorSetRules(s.spec).join('，');
                return <div className="muted truncate" title={sub}>{sub}</div>;
              })()}</>}</td>
            <td>{formatFactorSetLineage(s)}
              {s.spec.scope_universe && <div className="mono blue">选片 {s.spec.scope_universe}</div>}
            </td>
            {isReady ? <>
              <td className="numeric mono strong">
                {isRollingFactorSet(s) && (s.slice_count ?? 0) > 0 ? (
                  picking ? (
                    <>{s.factor_count} / {s.slice_count}片</>
                  ) : (
                    <>
                      <div>{s.factor_count} 项</div>
                      <div className="muted nowrap">{s.slice_count} 个分片</div>
                    </>
                  )
                ) : s.factor_count}
              </td>
              <td className="numeric mono">{metric(s.mean_ir)}{actions && ' / ' + metric(s.mean_fitness)}</td>
              <td className="numeric mono">{percent(s.mean_turnover)}{actions && ' / ' + metric(s.mean_autocorr)}</td>
            </> : (
              <td colSpan={3}><FactorSetBuildProgress set={s} /></td>
            )}
            {actions && <td className="numeric nowrap" onClick={e => e.stopPropagation()}>{actions(s)}</td>}
          </tr>;
        })}</tbody>
      </table>
      {!visible.length && <Empty>暂无匹配的因子集</Empty>}
    </div>
    {pagination}
  </>;
}

export function MemberTable({ items, excluded, onToggle, onOpen, showCne5 }: {
  showCne5?: boolean;
  items: FactorSetItemSummary[]; excluded?: Set<number>; onToggle?: (id: number) => void; onOpen?: (id: number) => void;
}) {
  const { visible, input, pagination } = useRows(items, onToggle ? 8 : 20,
    f => `#${f.factor_id} ${f.name ?? ''} ${f.description ?? ''}`, '搜索公式因子 ID、名称或说明');
  return <>
    {input}
    <div className="surface table-scroll">
      <table className="data-table compact factor-table">
        <thead><tr>{onToggle && <th />}<th>#ID</th><th>公式因子名称</th>
          {showCne5 && <Cne5Headers />}
          <th className="numeric">单因子 IR</th><th className="numeric">Fitness</th>
          {onOpen && <th className="numeric">|RankIC|</th>}
          <th className="numeric">双边换手</th><th className="numeric">日秩自相关</th>
          {!onToggle && <th className="numeric">同簇折叠</th>}
        </tr></thead>
        <tbody>{visible.map(f => <tr key={f.factor_id}>
          {onToggle && <td><input type="checkbox" aria-label={`保留 #${f.factor_id}`} checked={!excluded?.has(f.factor_id)}
            onChange={() => onToggle(f.factor_id)} /></td>}
          <td className="mono">#{f.factor_id}</td>
          <td className="factor-name">{onOpen ? <button type="button" className="text-button mono"
            onClick={() => onOpen(f.factor_id)}>{factorName(f.name)}</button> : <span className="mono">{factorName(f.name)}</span>}</td>
          {showCne5 && <Cne5Cells values={f.cne5} />}
          <td className="numeric mono">{metric(f.ir)}</td><td className="numeric mono">{metric(f.fitness)}</td>
          {onOpen && <td className="numeric mono">{metric(f.rank_ic_mean == null ? null : Math.abs(f.rank_ic_mean), 4)}</td>}
          <td className="numeric mono">{percent(f.two_sided_turnover)}</td><td className="numeric mono">{metric(f.rank_autocorr_1d)}</td>
          {!onToggle && <td className="numeric mono">{f.folded_count > 0 ? '+' + f.folded_count : '—'}</td>}
        </tr>)}</tbody>
      </table>
      {!visible.length && <Empty>暂无匹配的公式因子</Empty>}
    </div>
    {pagination}
  </>;
}
