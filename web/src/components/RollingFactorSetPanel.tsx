import { useCallback, useMemo, useState } from 'react';
import { api } from '../api/client';
import type { FactorSetItemSummary, StudyFactorSetDetail, StudyRecord } from '../api/types';
import { neutralizeLabel } from '../neutralize';
import { formatFactorSetLineage, formatFactorSetRules } from './combine';
import { Cne5Cells, Cne5Headers, Cne5Status } from './Cne5Screening';
import { cne5Columns, supportsCne5 } from './cne5Filters';
import { factorName, metric, percent } from './FactorDrawer';
import {
  computeSliceDiffs,
  filterRollingSlices,
  segmentDisplayName,
  sortUnionItems,
  summarizeRollingSlices,
} from './rollingFactorSet';
import type { UnionSortMode } from './rollingFactorSet';
import { Empty, ErrorText, Pagination, useQuery } from './ui';

type DrawerTab = 'slices' | 'union';
type MemberDiffMode = 'selected' | 'added' | 'retained' | 'dropped';

const SLICE_PAGE_SIZE = 6;
const MEMBER_PAGE_SIZE = 10;
const UNION_PAGE_SIZE = 20;

export default function RollingFactorSetPanel({
  study,
  detail,
  onOpenFactor,
}: {
  study: StudyRecord;
  detail: StudyFactorSetDetail;
  onOpenFactor: (factorId: number) => void;
}) {
  const rawSlices = useMemo(() => detail.slices ?? [], [detail.slices]);
  const enriched = useMemo(() => computeSliceDiffs(rawSlices), [rawSlices]);
  const summary = useMemo(
    () => summarizeRollingSlices(rawSlices, detail.factor_count),
    [rawSlices, detail.factor_count],
  );
  const segmentNames = useMemo(() => {
    const map = new Map<number, string>();
    for (const s of rawSlices) {
      if (!map.has(s.segment_seq)) {
        map.set(s.segment_seq, segmentDisplayName(study.segments, s.segment_seq));
      }
    }
    return map;
  }, [rawSlices, study.segments]);
  const distinctSegments = useMemo(() => Array.from(segmentNames.entries()).sort((a, b) => a[0] - b[0]), [segmentNames]);
  const factorMap = useMemo(() => {
    const map = new Map<number, FactorSetItemSummary>();
    for (const item of detail.items) map.set(item.factor_id, item);
    return map;
  }, [detail.items]);
  const rules = useMemo(() => formatFactorSetRules(detail.spec), [detail.spec]);

  const [tab, setTab] = useState<DrawerTab>('slices');
  const [sliceDesc, setSliceDesc] = useState(true);
  const [sliceSearch, setSliceSearch] = useState('');
  const [sliceSegment, setSliceSegment] = useState<number | null>(null);
  const [sliceFactorFilter, setSliceFactorFilter] = useState<number | null>(null);
  const [slicePage, setSlicePage] = useState(0);
  const [selectedSeq, setSelectedSeq] = useState<number>(
    () => enriched.length ? enriched[enriched.length - 1].slice_seq : 0,
  );
  const [diffMode, setDiffMode] = useState<MemberDiffMode>('selected');
  const [memberSearch, setMemberSearch] = useState('');
  const [memberPage, setMemberPage] = useState(0);

  const [unionSearch, setUnionSearch] = useState('');
  const [unionSort, setUnionSort] = useState<UnionSortMode>('active_desc');
  const [unionPage, setUnionPage] = useState(0);

  const activeSliceIdx = useMemo(() => {
    const idx = enriched.findIndex(s => s.slice_seq === selectedSeq);
    return idx >= 0 ? idx : Math.max(0, enriched.length - 1);
  }, [enriched, selectedSeq]);
  const activeSlice = enriched[activeSliceIdx];
  const currentSliceSeq = activeSlice?.slice_seq;

  const sliceQuery = useQuery(
    useCallback(
      (signal: AbortSignal) => api.studyFactorSetSlice(study.id, detail.id, currentSliceSeq!, signal),
      [study.id, detail.id, currentSliceSeq],
    ),
    { enabled: tab === 'slices' && currentSliceSeq != null },
  );

  const filteredSlices = useMemo(
    () =>
      filterRollingSlices(enriched, {
        search: sliceSearch,
        segmentSeq: sliceSegment,
        factorId: sliceFactorFilter,
        desc: sliceDesc,
        factorMap,
        segmentNames,
      }),
    [enriched, sliceSearch, sliceSegment, sliceFactorFilter, sliceDesc, factorMap, segmentNames],
  );
  const safeSlicePage = Math.min(slicePage, Math.max(0, Math.ceil(filteredSlices.length / SLICE_PAGE_SIZE) - 1));
  const visibleSlices = filteredSlices.slice(
    safeSlicePage * SLICE_PAGE_SIZE,
    (safeSlicePage + 1) * SLICE_PAGE_SIZE,
  );

  const selectSlice = (seq: number) => {
    setSelectedSeq(seq);
    setMemberPage(0);
    const target = enriched.find(s => s.slice_seq === seq);
    if (target && target.prevSliceSeq == null) setDiffMode('selected');
  };

  const stepSlice = (delta: number) => {
    const next = enriched[activeSliceIdx + delta];
    if (next) selectSlice(next.slice_seq);
  };

  const filterByFactor = (factorId: number) => {
    setSliceFactorFilter(factorId);
    setSlicePage(0);
    setTab('slices');
    const matching = filterRollingSlices(enriched, { factorId, desc: sliceDesc });
    if (matching.length && !matching.some(s => s.slice_seq === currentSliceSeq)) {
      selectSlice(matching[0].slice_seq);
    }
  };

  // Build selected slice rows (prefer server window-exact metrics when loaded, fallback cleanly while loading).
  const loadedDetail = sliceQuery.data?.slice.slice_seq === currentSliceSeq ? sliceQuery.data : undefined;
  const fallbackItem = (fid: number): FactorSetItemSummary =>
    factorMap.get(fid)
      ? {
          ...factorMap.get(fid)!,
          ir: null,
          fitness: null,
          rank_ic_mean: null,
          rank_ic_ir: null,
          ann_excess_return: null,
          two_sided_turnover: null,
          rank_autocorr_1d: null,
          positive_year_ratio: null,
        }
      : {
          factor_id: fid,
          name: null,
          description: null,
          ir: null,
          fitness: null,
          rank_ic_mean: null,
          rank_ic_ir: null,
          ann_excess_return: null,
          two_sided_turnover: null,
          rank_autocorr_1d: null,
          positive_year_ratio: null,
          folded_count: 0,
          has_fingerprint: false,
          active_slices: 0,
          total_slices: summary.sliceCount,
        };

  const activeItems = loadedDetail ? loadedDetail.items : (activeSlice?.factor_ids ?? []).map(fallbackItem);
  const droppedItems = loadedDetail
    ? (loadedDetail.dropped_items ?? [])
    : (activeSlice?.droppedIds ?? []).map(fallbackItem);
  const addedSet = new Set(loadedDetail ? (loadedDetail.added_ids ?? []) : (activeSlice?.addedIds ?? []));
  const hasPrev = activeSlice != null && activeSlice.prevSliceSeq != null;
  const effectiveDiffMode: MemberDiffMode = hasPrev ? diffMode : 'selected';

  const memberRows = useMemo(() => {
    type Row = { item: FactorSetItemSummary; rank: number | null; status: 'added' | 'retained' | 'dropped' | null };
    let rows: Row[];
    if (effectiveDiffMode === 'dropped') {
      rows = droppedItems.map(item => ({ item, rank: null, status: 'dropped' }));
    } else {
      const mapped: Row[] = activeItems.map((item, idx) => ({
        item,
        rank: idx + 1,
        status: hasPrev ? (addedSet.has(item.factor_id) ? 'added' : 'retained') : null,
      }));
      if (effectiveDiffMode === 'added') rows = mapped.filter(r => r.status === 'added');
      else if (effectiveDiffMode === 'retained') rows = mapped.filter(r => r.status === 'retained');
      else rows = mapped;
    }
    const term = memberSearch.trim().toLowerCase();
    if (!term) return rows;
    return rows.filter(({ item }) =>
      `#${item.factor_id} ${item.name ?? ''} ${item.description ?? ''}`.toLowerCase().includes(term),
    );
  }, [effectiveDiffMode, activeItems, droppedItems, hasPrev, addedSet, memberSearch]);

  const safeMemberPage = Math.min(memberPage, Math.max(0, Math.ceil(memberRows.length / MEMBER_PAGE_SIZE) - 1));
  const visibleMembers = memberRows.slice(
    safeMemberPage * MEMBER_PAGE_SIZE,
    (safeMemberPage + 1) * MEMBER_PAGE_SIZE,
  );
  const showChangeCol = hasPrev && effectiveDiffMode === 'selected';
  const diagnosis = supportsCne5(study) ? loadedDetail?.slice.cne5 ?? activeSlice?.cne5 : undefined;
  // Only the selected members have diagnostics for this window.
  const showCne5 = !!diagnosis && effectiveDiffMode !== 'dropped';

  const unionRows = useMemo(() => {
    const term = unionSearch.trim().toLowerCase();
    const filtered = term
      ? detail.items.filter(item =>
          `#${item.factor_id} ${item.name ?? ''} ${item.description ?? ''}`.toLowerCase().includes(term),
        )
      : detail.items;
    return sortUnionItems(filtered, unionSort);
  }, [detail.items, unionSearch, unionSort]);
  const safeUnionPage = Math.min(unionPage, Math.max(0, Math.ceil(unionRows.length / UNION_PAGE_SIZE) - 1));
  const visibleUnion = unionRows.slice(
    safeUnionPage * UNION_PAGE_SIZE,
    (safeUnionPage + 1) * UNION_PAGE_SIZE,
  );

  const filterFactorName = sliceFactorFilter != null ? factorMap.get(sliceFactorFilter)?.name : undefined;
  const maxFactors = detail.spec.max_factors;

  return <>
    <dl className="factor-grid">
      <div className="surface factor-card">
        <dt className="muted">来源谱系</dt>
        <dd>{formatFactorSetLineage(detail)}</dd>
        {detail.spec.neutralize && <dd className="muted">{neutralizeLabel(detail.spec.neutralize)}</dd>}
      </div>
      <div className="surface factor-card">
        <dt className="muted">时间分片</dt>
        <dd className="strong mono">{summary.sliceCount} 个分片</dd>
        <dd className="muted mono">
          {summary.firstEffective && summary.lastEffective
            ? `${summary.firstEffective} ~ ${summary.lastEffective}`
            : '—'}
        </dd>
      </div>
      <div className="surface factor-card">
        <dt className="muted">因子规模</dt>
        <dd className="strong mono">并集 {summary.unionCount} 项</dd>
        <dd className="muted mono">
          单片均值 {summary.meanSize != null ? summary.meanSize.toFixed(1) : '—'}
          {maxFactors != null ? ` / 上限 ${maxFactors}` : ''}
        </dd>
      </div>
      <div className="surface factor-card">
        <dt className="muted">轮换稳定性</dt>
        <dd className="strong mono">均值重合 {percent(summary.meanJaccard)}</dd>
        <dd className="muted mono">
          {summary.meanReplaced != null ? `片均新入 ${summary.meanReplaced.toFixed(1)} 项` : '仅单个分片'}
        </dd>
      </div>
    </dl>

    {!!rules.length && (
      <section className="surface factor-card">
        <h3>滚动与筛选规则</h3>
        <div className="toolbar-actions muted">
          {rules.map(rule => <span key={rule}>{rule}</span>)}
        </div>
      </section>
    )}

    <div className="slice-tabs-bar">
      <div className="drawer-tabs" role="tablist" aria-label="滚动因子集视图">
        <button
          type="button"
          role="tab"
          aria-selected={tab === 'slices'}
          aria-pressed={tab === 'slices'}
          onClick={() => setTab('slices')}
        >
          时间分片 <span className="mono muted">({summary.sliceCount})</span>
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={tab === 'union'}
          aria-pressed={tab === 'union'}
          onClick={() => setTab('union')}
        >
          全部分片并集 <span className="mono muted">({detail.items.length})</span>
        </button>
      </div>
      {tab === 'slices' && sliceFactorFilter != null && (
        <div className="slice-filter-banner">
          <span className="muted">
            仅显示包含 <strong className="mono">#{sliceFactorFilter}</strong>
            {filterFactorName ? <> <span className="mono">{factorName(filterFactorName)}</span></> : null} 的分片
          </span>
          <button type="button" className="text-button blue" onClick={() => { setSliceFactorFilter(null); setSlicePage(0); }}>
            清除筛选
          </button>
        </div>
      )}
    </div>

    {tab === 'slices' ? (
      <>
        <div className="slice-controls">
          <div className="slice-controls-left">
            <input
              type="search"
              value={sliceSearch}
              aria-label="搜索时间分片"
              placeholder="搜索生效日、窗口、样本段或因子 #ID"
              onChange={e => { setSliceSearch(e.target.value); setSlicePage(0); }}
            />
            {distinctSegments.length > 1 && (
              <div className="filter-list" role="group" aria-label="样本段筛选">
                <button
                  type="button"
                  aria-pressed={sliceSegment == null}
                  className={sliceSegment == null ? 'filter selected' : 'filter'}
                  onClick={() => { setSliceSegment(null); setSlicePage(0); }}
                >
                  全部样本段
                </button>
                {distinctSegments.map(([seq, name]) => (
                  <button
                    key={seq}
                    type="button"
                    aria-pressed={sliceSegment === seq}
                    className={sliceSegment === seq ? 'filter selected' : 'filter'}
                    onClick={() => { setSliceSegment(seq); setSlicePage(0); }}
                  >
                    {name}
                  </button>
                ))}
              </div>
            )}
          </div>
          <button
            type="button"
            className="button"
            onClick={() => { setSliceDesc(prev => !prev); setSlicePage(0); }}
          >
            {sliceDesc ? '时间倒序 ↓' : '时间正序 ↑'}
          </button>
        </div>

        <div className="surface table-scroll">
          <table className="data-table compact factor-table">
            <thead>
              <tr>
                <th>分片</th>
                <th>生效日期</th>
                <th>筛选窗口</th>
                <th>所属样本段</th>
                <th className="numeric">入选数</th>
                <th className="numeric">较上片变动</th>
                <th className="numeric">重合度</th>
              </tr>
            </thead>
            <tbody>
              {visibleSlices.map(s => {
                const selected = s.slice_seq === currentSliceSeq;
                return (
                  <tr
                    key={s.slice_seq}
                    className={selected ? 'clickable-row factor-row-selected' : 'clickable-row'}
                    onClick={() => selectSlice(s.slice_seq)}
                  >
                    <td className="mono muted">#{s.slice_seq + 1}</td>
                    <td className={selected ? 'mono strong blue' : 'mono strong'}>{s.effective_date}</td>
                    <td className="mono muted">{s.window_start} ~ {s.window_end}</td>
                    <td>{segmentNames.get(s.segment_seq) ?? `第 ${s.segment_seq} 段`}</td>
                    <td className="numeric mono strong">{s.factor_ids.length}</td>
                    <td className="numeric mono">
                      {s.prevSliceSeq == null ? (
                        <span className="muted">首片</span>
                      ) : (
                        <>
                          <span className="green">+{s.addedIds.length}</span>
                          {' '}<span className="muted">/</span>{' '}
                          <span className="red">-{s.droppedIds.length}</span>
                        </>
                      )}
                    </td>
                    <td className="numeric mono">{percent(s.jaccard_prev)}</td>
                  </tr>
                );
              })}
              {!visibleSlices.length && (
                <tr><td colSpan={7}><Empty>暂无匹配的时间分片</Empty></td></tr>
              )}
            </tbody>
          </table>
        </div>
        <div className="slice-pagination-row">
          <span className="muted">共 <span className="mono">{filteredSlices.length}</span> 个分片</span>
          <Pagination page={safeSlicePage} hasNext={(safeSlicePage + 1) * SLICE_PAGE_SIZE < filteredSlices.length} onChange={setSlicePage} />
        </div>

        {activeSlice && (
          <section className="surface factor-card slice-detail-card" aria-label={`分片 #${activeSlice.slice_seq + 1} 因子明细`}>
            <div className="slice-detail-head">
              <div>
                <h3>
                  分片 #{activeSlice.slice_seq + 1} · 生效日 <span className="mono">{activeSlice.effective_date}</span>
                  {' '}<span className="muted">{segmentNames.get(activeSlice.segment_seq) ?? `第 ${activeSlice.segment_seq} 段`}</span>
                </h3>
                <p className="muted mono">
                  {(loadedDetail?.scope_universe || detail.spec.scope_universe) && <>选片 {loadedDetail?.scope_universe || detail.spec.scope_universe} · </>}
                  筛选窗口 {activeSlice.window_start} ~ {activeSlice.window_end} · 当期入选 {activeSlice.factor_ids.length} 项
                  {hasPrev
                    ? ` · 新入 ${activeSlice.addedIds.length} / 退出 ${activeSlice.droppedIds.length} · 重合度 ${percent(activeSlice.jaccard_prev)}`
                    : ' · 初始基准分片'}
                </p>
              </div>
              <div className="row-buttons">
                <button
                  type="button"
                  className="button"
                  disabled={activeSliceIdx <= 0}
                  onClick={() => stepSlice(-1)}
                >
                  ← 上一片
                </button>
                <button
                  type="button"
                  className="button"
                  disabled={activeSliceIdx >= enriched.length - 1}
                  onClick={() => stepSlice(1)}
                >
                  下一片 →
                </button>
              </div>
            </div>

            {diagnosis && <Cne5Status coverage={diagnosis.coverage} summary={diagnosis.summary}
              selected={activeSlice.factor_ids.length} />}
            <ErrorText message={sliceQuery.error} retry={sliceQuery.retry} />

            <div className="slice-controls">
              {hasPrev ? (
                <div className="filter-list" role="group" aria-label="因子变动筛选">
                  {([
                    ['selected', '当期入选', String(activeItems.length)],
                    ['added', '本片新入', `+${activeSlice.addedIds.length}`],
                    ['retained', '本片留存', String(activeSlice.retainedCount)],
                    ['dropped', '本片退出', `-${activeSlice.droppedIds.length}`],
                  ] as const).map(([key, label, count]) => (
                    <button
                      key={key}
                      type="button"
                      aria-pressed={effectiveDiffMode === key}
                      className={effectiveDiffMode === key ? 'filter selected' : 'filter'}
                      onClick={() => { setDiffMode(key); setMemberPage(0); }}
                    >
                      {label}<span className="mono muted">{count}</span>
                    </button>
                  ))}
                </div>
              ) : (
                <span className="muted">按当期筛选优先级排序（共 {activeSlice.factor_ids.length} 项）</span>
              )}
              <input
                type="search"
                value={memberSearch}
                aria-label="搜索当期因子"
                placeholder="搜索公式因子 ID 或名称"
                onChange={e => { setMemberSearch(e.target.value); setMemberPage(0); }}
              />
            </div>

            <div className="surface table-scroll">
              <table className="data-table compact factor-table">
                <thead>
                  <tr>
                    <th className="numeric">顺位</th>
                    <th>#ID</th>
                    <th>公式因子名称</th>
                    {showChangeCol && <th>变动</th>}
                    {showCne5 && <Cne5Headers />}
                    <th className="numeric">窗口 IR</th>
                    <th className="numeric">Fitness</th>
                    <th className="numeric">|RankIC|</th>
                    <th className="numeric">双边换手</th>
                    <th className="numeric">生效分片</th>
                  </tr>
                </thead>
                <tbody>
                  {visibleMembers.map(({ item, rank, status }) => {
                    const total = item.total_slices || summary.sliceCount;
                    return (
                      <tr
                        key={`${effectiveDiffMode}-${item.factor_id}`}
                        className={sliceFactorFilter === item.factor_id ? 'factor-row-selected' : undefined}
                      >
                        <td className="numeric mono muted">{rank ?? '—'}</td>
                        <td className="mono">#{item.factor_id}</td>
                        <td className="factor-name">
                          <button type="button" className="text-button mono" onClick={() => onOpenFactor(item.factor_id)}>
                            {factorName(item.name)}
                          </button>
                        </td>
                        {showChangeCol && (
                          <td className={status === 'added' ? 'green strong' : 'muted'}>
                            {status === 'added' ? '新入' : '留存'}
                          </td>
                        )}
                        {showCne5 && <Cne5Cells values={diagnosis.members[item.factor_id]} />}
                        <td className="numeric mono">{metric(item.ir)}</td>
                        <td className="numeric mono">{metric(item.fitness)}</td>
                        <td className="numeric mono">{metric(item.rank_ic_mean == null ? null : Math.abs(item.rank_ic_mean), 4)}</td>
                        <td className="numeric mono">{percent(item.two_sided_turnover)}</td>
                        <td className="numeric mono">
                          <button
                            type="button"
                            className="text-button blue"
                            title="筛选包含该因子的分片"
                            onClick={() => filterByFactor(item.factor_id)}
                          >
                            {item.active_slices ?? 0} / {total}
                          </button>
                        </td>
                      </tr>
                    );
                  })}
                  {!visibleMembers.length && (
                    <tr><td colSpan={(showChangeCol ? 9 : 8) + (showCne5 ? cne5Columns.length : 0)}><Empty>暂无匹配的公式因子</Empty></td></tr>
                  )}
                </tbody>
              </table>
            </div>

            <div className="slice-pagination-row">
              <span className="muted slice-footnote">
                {sliceQuery.loading && !loadedDetail
                  ? '正在加载当前分片窗口指标…'
                  : '指标取自当前分片筛选窗口内的评测记录；未生成完整报告的退出因子显示 —。'}
              </span>
              <Pagination page={safeMemberPage} hasNext={(safeMemberPage + 1) * MEMBER_PAGE_SIZE < memberRows.length} onChange={setMemberPage} />
            </div>
          </section>
        )}
      </>
    ) : (
      <>
        <div className="slice-controls">
          <input
            type="search"
            value={unionSearch}
            aria-label="搜索并集因子"
            placeholder="搜索公式因子 ID、名称或说明"
            onChange={e => { setUnionSearch(e.target.value); setUnionPage(0); }}
          />
          <label className="slice-sort-label muted">
            排序
            <select value={unionSort} onChange={e => { setUnionSort(e.target.value as UnionSortMode); setUnionPage(0); }}>
              <option value="active_desc">按生效分片数</option>
              <option value="ir_desc">按末窗 IR</option>
              <option value="fitness_desc">按末窗 Fitness</option>
            </select>
          </label>
        </div>

        <div className="surface table-scroll">
          <table className="data-table compact factor-table">
            <thead>
              <tr>
                <th>#ID</th>
                <th>公式因子名称</th>
                <th className="numeric">生效分片</th>
                <th className="numeric">末窗 IR</th>
                <th className="numeric">末窗 Fitness</th>
                <th className="numeric">末窗 |RankIC|</th>
                <th className="numeric">双边换手</th>
                <th className="numeric">日秩自相关</th>
              </tr>
            </thead>
            <tbody>
              {visibleUnion.map(item => {
                const active = item.active_slices ?? 0;
                const total = item.total_slices || summary.sliceCount;
                const pct = total > 0 ? Math.min(100, Math.round((active / total) * 100)) : 0;
                return (
                  <tr key={item.factor_id}>
                    <td className="mono">#{item.factor_id}</td>
                    <td className="factor-name">
                      <button type="button" className="text-button mono" onClick={() => onOpenFactor(item.factor_id)}>
                        {factorName(item.name)}
                      </button>
                    </td>
                    <td className="numeric">
                      <button
                        type="button"
                        className="slice-ratio-button text-button blue"
                        title="查看该因子出现的所有分片"
                        onClick={() => filterByFactor(item.factor_id)}
                      >
                        <span className="slice-bar-track" aria-hidden="true">
                          <span className="slice-bar-fill" style={{ width: `${pct}%` }} />
                        </span>
                        <span className="mono">{active} / {total}</span>
                      </button>
                    </td>
                    <td className="numeric mono">{metric(item.ir)}</td>
                    <td className="numeric mono">{metric(item.fitness)}</td>
                    <td className="numeric mono">{metric(item.rank_ic_mean == null ? null : Math.abs(item.rank_ic_mean), 4)}</td>
                    <td className="numeric mono">{percent(item.two_sided_turnover)}</td>
                    <td className="numeric mono">{metric(item.rank_autocorr_1d)}</td>
                  </tr>
                );
              })}
              {!visibleUnion.length && (
                <tr><td colSpan={8}><Empty>暂无匹配的公式因子</Empty></td></tr>
              )}
            </tbody>
          </table>
        </div>

        <div className="slice-pagination-row">
          <span className="muted">并集共 <span className="mono">{unionRows.length}</span> 项（点击「生效分片」可反查包含该因子的分片）</span>
          <Pagination page={safeUnionPage} hasNext={(safeUnionPage + 1) * UNION_PAGE_SIZE < unionRows.length} onChange={setUnionPage} />
        </div>
      </>
    )}
  </>;
}
