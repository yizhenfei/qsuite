import { useCallback, useState } from 'react';
import type { ReactNode } from 'react';
import { api } from '../api/client';
import type { LgbmFactorSpec } from '../api/types';
import { Dialog, errorMessage, Empty, ErrorText, Pagination, useQuery } from './ui';
import { loadFactors, toggleId } from './combine';
import type { CombineViewProps } from './combine';
import FactorDrawer, { factorName, metric, percent } from './FactorDrawer';

type Feature = LgbmFactorSpec['feature_importance'][number];
const stability = (row: Feature) => row.total_folds && row.active_folds != null ? row.active_folds / row.total_folds : null;
const filters: [string, (row: Feature) => boolean][] = [
  ['全部入模特征', () => true],
  ['核心主力 (≥2%)', (r) => r.gain_share >= 0.02],
  ['常规贡献', (r) => r.gain_share >= 0.005 && r.gain_share < 0.02],
  ['尾部低贡献 (<0.5%)', (r) => r.gain_share < 0.005],
  ['低跨折稳定 (<50%折)', (r) => (stability(r) ?? 1) < 0.5],
];

function ImportanceTable({ study, notify, spec, modelId, modelSelector, metrics, canCombine, onCreate, inspect }: Pick<CombineViewProps, 'study' | 'notify' | 'canCombine' | 'onCreate'> & {
  spec: LgbmFactorSpec; modelId: number; modelSelector: ReactNode;
  metrics: Map<number, { ir: number | null | undefined; turnover: number | null | undefined }>;
  inspect: (id: number) => void;
}) {
  const snapshot = new Map(spec.input_factors.map((f) => [f.expr_hash, f.id]));
  const rows = spec.feature_importance.map((r) => {
    const id = r.factor_id ?? snapshot.get(r.expr_hash);
    const info = id == null ? undefined : metrics.get(id);
    return { ...r, id, ir: info?.ir ?? null, turnover: info?.turnover ?? null };
  });
  const maxGain = Math.max(0.0001, ...rows.map((r) => r.gain_share));
  const allInputIds = rows.flatMap((r) => r.id ?? []);
  const [saving, setSaving] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const [selectedIds, select] = useState(() => new Set(allInputIds));
  const [filter, setFilter] = useState(0);
  const [search, setSearch] = useState('');
  const [sort, setSort] = useState('gain_share');
  const [page, setPage] = useState(0);
  const score = (r: typeof rows[number]) => {
    if (sort === 'stability') return stability(r) ?? -1;
    if (sort === 'ir') return r.ir ?? -Infinity;
    if (sort === 'turnover') return r.turnover ?? -Infinity;
    return sort === 'split_share' ? r.split_share : r.gain_share;
  };
  const visible = rows.filter((r) => filters[filter][1](r)
    && `#${r.id ?? ''} ${r.name}`.toLowerCase().includes(search.trim().toLowerCase())).sort((a, b) => score(b) - score(a));
  return <>
    {saving && canCombine && <Dialog title="将所选特征保存为因子集" busy={busy} onClose={() => setSaving(false)}>
      <form className="dialog-form" onSubmit={async e => {
        e.preventDefault();
        if (busy) return;
        const data = new FormData(e.currentTarget);
        const name = String(data.get('name')).trim();
        if (!name) return setError('请输入因子集名称');
        setBusy(true);
        setError(undefined);
        try {
          const created = await api.createStudyFactorSet(study.id, {
            name, description: String(data.get('description')).trim() || null,
            source_kind: 'model_prune', source_model_id: modelId, factor_ids: Array.from(selectedIds),
          });
          notify(`已保存因子集「${created.name}」`, 'green');
          setSaving(false);
        } catch (cause) {
          setError(errorMessage(cause));
        } finally {
          setBusy(false);
        }
      }}>
        <fieldset className="dialog-body form-stack" disabled={busy}>
          <label>因子集名称<input required name="name" defaultValue={`模型#${modelId}_精简_${selectedIds.size}项`} /></label>
          <label>说明备注<input name="description" defaultValue={`从组合模型 #${modelId} 筛选保留 ${selectedIds.size} / ${rows.length} 项入模特征`} /></label>
          <ErrorText message={error} />
        </fieldset>
        <footer className="dialog-footer">
          <button type="button" className="button" disabled={busy} onClick={() => setSaving(false)}>取消</button>
          <button className="button primary" disabled={busy}>保存因子集</button>
        </footer>
      </form>
    </Dialog>}
    <div className="surface combine-model-bar toolbar">
      <div className="toolbar-actions study-tools"><span className="muted nowrap">目标组合模型</span>{modelSelector}</div>
      {canCombine && <div className="toolbar-actions">
        <span className="muted">保留 <strong className="mono">{selectedIds.size}</strong> / {rows.length} 项{selectedIds.size < rows.length ? `（已剔除 ${rows.length - selectedIds.size} 项）` : ''}</span>
        <button className="button" disabled={!selectedIds.size} onClick={() => {
          setError(undefined);
          setSaving(true);
        }}>保存为因子集</button>
        <button className="button primary" disabled={selectedIds.size < 2} onClick={() => onCreate({
          baseFactorId: modelId, baseFactorFeatureIds: allInputIds, initialFeatureIds: Array.from(selectedIds),
          initialConfig: spec.combine_config,
        })}>用所选特征派生任务</button>
      </div>}
    </div>
    <div className="toolbar">
      <div className="filter-list">{filters.map(([label, fn], i) => <button key={label} aria-pressed={filter === i}
        className={`filter ${filter === i ? 'selected' : ''}`} onClick={() => { setFilter(i); setPage(0); }}>
        {label}<span className="mono muted">{rows.filter(fn).length}</span>
      </button>)}</div>
      {canCombine && <div className="toolbar-actions">
        <button className="button" onClick={() => select(new Set(rows.flatMap((r) =>
          r.id != null && selectedIds.has(r.id) && r.gain_share >= 0.005 ? [r.id] : [])))}>一键剔除尾部 (&lt;0.5%)</button>
        <button className="button" onClick={() => select(new Set(rows.flatMap((r) =>
          r.id != null && selectedIds.has(r.id) && (stability(r) ?? 1) >= 0.5 ? [r.id] : [])))}>一键剔除低稳定 (&lt;50%折)</button>
        <button className="button" onClick={() => select(new Set(allInputIds))}>重置全选</button>
      </div>}
    </div>
    <div className="surface factor-filters combine-filters">
      <input type="search" aria-label="搜索入模特征" placeholder="搜索 ID 或公式因子名称" value={search}
        onChange={(e) => { setSearch(e.target.value); setPage(0); }} />
      <select aria-label="特征排序" value={sort} onChange={(e) => { setSort(e.target.value); setPage(0); }}>
        <option value="gain_share">{spec.combine_config.linear ? '按平均 |权重| 占比降序' : '按 Gain 贡献占比降序'}</option>
        {!spec.combine_config.linear && <option value="split_share">按 Split 分裂次数占比降序</option>}
        <option value="stability">按跨折有效率降序</option><option value="ir">按单因子 IR 降序</option>
        <option value="turnover">按双边换手降序</option>
      </select>
    </div>
    <div className="surface table-scroll">
      <table className="data-table factor-table compact">
        <thead><tr>{canCombine && <th />}<th>ID</th><th>入模公式因子</th><th>{spec.combine_config.linear ? '平均 |权重| 占比' : '跨折平均 Gain 占比'}</th>
          <th className="numeric">{spec.combine_config.linear ? '平均权重 ± 标准差' : 'Split 占比'}</th><th className="numeric">跨折有效折数</th><th className="numeric">单因子 IR</th>
          <th className="numeric">双边换手</th></tr></thead>
        <tbody>{visible.slice(page * 20, page * 20 + 20).map((r) => {
          const id = r.id;
          return <tr key={r.expr_hash}>
            {canCombine && <td><input type="checkbox" disabled={id == null} aria-label={`保留 ${r.name}`}
              checked={id != null && selectedIds.has(id)} onChange={() => id != null && select(toggleId(selectedIds, id))} /></td>}
            <td className="numeric mono muted">{id != null ? `#${id}` : '—'}</td>
            <td className="factor-name">{id == null ? r.name :
              <button className="text-button mono" onClick={() => inspect(id)}>{r.name}</button>}</td>
            <td><div className="combine-gain mono"><span className={`factor-bar ${r.gain_share < 0.005 ? 'amber' : spec.combine_config.linear ? 'green' : 'blue'}`}>
              <span style={{ width: `${Math.min(100, (r.gain_share / maxGain) * 100)}%` }} /></span>{percent(r.gain_share)}</div></td>
            {spec.combine_config.linear
              ? <td className="numeric mono">{r.mean_coef != null ? `${r.mean_coef >= 0 ? '+' : ''}${metric(r.mean_coef, 4)} ± ${metric(r.coef_std, 4)}` : '—'}</td>
              : <td className="numeric mono">{percent(r.split_share)}</td>}
            <td className="numeric mono">{stability(r) == null ? '—' : `${r.active_folds} / ${r.total_folds} 折`}</td>
            <td className="numeric mono">{metric(r.ir)}</td>
            <td className="numeric mono">{percent(r.turnover)}</td>
          </tr>;
        })}</tbody>
      </table>
      {!visible.length && <Empty>暂无匹配的入模特征</Empty>}
    </div>
    <Pagination page={page} hasNext={(page + 1) * 20 < visible.length} onChange={setPage} />
  </>;
}

export default function CombineImportanceView({ study, targetModelId, notify, onMutated, ...props }:
  CombineViewProps & { targetModelId?: number }) {
  const models = useQuery(useCallback(async (signal: AbortSignal) => {
    const [lgbm, linear] = await Promise.all([
      loadFactors(study.id, 'lgbm', signal),
      loadFactors(study.id, 'linear', signal),
    ]);
    return [...lgbm, ...linear].sort((a, b) => (b.eval?.ir ?? -Infinity) - (a.eval?.ir ?? -Infinity));
  }, [study.id]));
  const formulas = useQuery(useCallback(async (signal: AbortSignal) =>
    new Map((await loadFactors(study.id, 'expr', signal)).map((r) => [
      r.factor.id, { ir: r.eval?.ir, turnover: r.eval?.two_sided_turnover },
    ])), [study.id]));
  const [choice, setChoice] = useState(targetModelId);
  const [opened, setOpened] = useState<number>();
  const list = models.data ?? [];
  const modelId = (list.find((r) => r.factor.id === choice) ?? list.find((r) => r.factor.status === 'accepted') ?? list[0])?.factor.id;
  const detail = useQuery(useCallback((signal: AbortSignal) =>
    api.factor(modelId!, signal, study.id), [modelId, study.id]), { enabled: modelId != null });
  const spec = detail.data?.lgbm_spec;
  const selector = <select className="combine-model mono" aria-label="目标组合模型" value={modelId}
    onChange={(e) => setChoice(Number(e.target.value))}>
    {list.map(({ factor: f, eval: ev }) => <option key={f.id} value={f.id}>
      #{f.id} {factorName(f.name)}（入模 {f.parent_ids.length} 项{ev?.ir != null ? `，IR ${metric(ev.ir)}` : ''}）
    </option>)}
  </select>;
  return <section className="view combine-view" aria-label="特征重要性">
    <ErrorText message={models.error} retry={models.retry} />
    <ErrorText message={formulas.error} retry={formulas.retry} />
    <ErrorText message={detail.error} retry={detail.retry} />
    {detail.data?.input_issue && <div role="alert" className="surface red">{detail.data.input_issue.message}</div>}
    {models.loading ? <Empty>正在加载模型…</Empty> : !list.length ? <section className="surface"><Empty>暂无组合模型，请先在「合成任务」提交训练</Empty></section>
      : modelId != null && (spec ? <ImportanceTable study={study} notify={notify} key={modelId} spec={spec} modelId={modelId} modelSelector={selector}
          inspect={setOpened} metrics={formulas.data ?? new Map()} {...props} />
        : <section className="surface"><Empty>{detail.loading ? '正在加载特征…' : '暂无特征重要性数据'}</Empty></section>)}
    {opened != null && <FactorDrawer studyId={study.id} canEditStatus={false} id={opened} notify={notify}
      onNavigate={setOpened} onClose={() => setOpened(undefined)} onUpdated={() => { formulas.retry(); models.retry(); onMutated(); }} />}
  </section>;
}
