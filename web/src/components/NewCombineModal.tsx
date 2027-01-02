import { useCallback, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { CombineConfig, LgbmTrainParams, StudyRecord, StudyCombineRunRecord, StudyCombineDryRun } from '../api/types';
import { Dialog, Empty, ErrorText, Pagination, errorMessage, useQuery } from './ui';
import { SetTable } from './FactorSetTables';
import { factorName, metric, percent } from './FactorDrawer';
import { combineAutoNamePlaceholder, combineModelKinds, linearLosses, linearMethods, linearValidMetrics, loadFactors, objectives, preprocessing, targets, toggleId, windows } from './combine';
import type { CombineModalDraft } from './combine';
import { useStudyLabels } from './studyLabels';
import { TrainingScope } from './ScopeFields';
import { featureNeutralizeLabel, setTrainingScope, supportsScope } from './scopeUniverse';
import type { LinearMethod, LinearTrainParams } from '../api/types';

export type { CombineModalDraft } from './combine';

const factorSetLinearMethods: Record<Exclude<LinearMethod, 'fixed_weights'>, string> = {
  regularized: linearMethods.regularized,
  equal_rank: linearMethods.equal_rank,
  winsor_zscore: linearMethods.winsor_zscore,
  ic_ir_linear: linearMethods.ic_ir_linear,
};

const standardLinear: LinearTrainParams = {
  method: 'regularized', loss: 'squared', alpha: 10, alpha_grid: null, valid_metric: 'rank_ic',
  l1_ratio: 0, huber_delta: null, standardize_features: true, fit_intercept: true,
  non_negative: false, time_decay_halflife: null, clip_sigma: null, shrinkage: null,
  min_valid_feature_ratio: 0, max_iter: 1000, tol: 1e-7,
};
const linearPresets: [string, LinearTrainParams][] = [
  ['等权截面秩', { ...standardLinear, method: 'equal_rank', non_negative: null }],
  ['去极值 Z-score', { ...standardLinear, method: 'winsor_zscore', clip_sigma: 3, non_negative: null }],
  ['滚动 IC-IR', { ...standardLinear, method: 'ic_ir_linear', shrinkage: 0.3, non_negative: true }],
  ['Ridge 均衡', standardLinear],
  ['ElasticNet 自动选参', { ...standardLinear, alpha: 1, alpha_grid: [0.001, 0.01, 0.1, 1, 10, 100], l1_ratio: 0.5, min_valid_feature_ratio: 0.5 }],
  ['Huber 稳健非负', { ...standardLinear, loss: 'huber', huber_delta: 1.35, alpha: 1, alpha_grid: [0.01, 0.1, 1, 10], non_negative: true, time_decay_halflife: 120 }],
];

function parseAlphaGrid(raw: string): number[] | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const nums = trimmed.split(/[,，\s]+/).map((s) => Number(s));
  return nums.every((n) => Number.isFinite(n) && n > 0) ? nums : null;
}

const standard: LgbmTrainParams = {
  objective: 'regression', num_boost_round: 100, early_stopping_rounds: 30, learning_rate: 0.05,
  num_leaves: 15, max_depth: 5, min_data_in_leaf: 50, feature_fraction: 0.8, bagging_fraction: 0.8,
  bagging_freq: 1, lambda_l1: 0, lambda_l2: 1, seed: 42, num_threads: 0,
};
const presets: [string, LgbmTrainParams][] = [
  ['标准均衡（默认）', standard],
  ['强正则浅树（防过拟合）', { ...standard, num_leaves: 7, max_depth: 3, min_data_in_leaf: 100, lambda_l1: 1, lambda_l2: 5 }],
  ['大特征池高容量', { ...standard, num_leaves: 31, max_depth: 7, num_boost_round: 200, feature_fraction: 0.65 }],
];
const defaults: CombineConfig = {
  window_mode: 'rolling', train_window: 240, valid_window: 40, retrain_every: 20,
  embargo_days: null, label_horizon: 5, label_mode: 'cs_rank', preprocess: 'cs_zscore', lgbm: standard,
};

function Choice<T extends string>({ label, options, value, change }: {
  label: string; options: Record<T, string>; value: T; change: (value: T) => void;
}) {
  return <label>{label}<select value={value} onChange={(e) => change(e.target.value as T)}>
    {(Object.keys(options) as T[]).map((key) => <option key={key} value={key}>{options[key]}</option>)}
  </select></label>;
}

function Numeric({ label, value, change, min = 1, max, decimal, disabled }: {
  label: string; value: number; change: (n: number) => void;
  min?: number; max?: number; decimal?: boolean; disabled?: boolean;
}) {
  return <label>{label}<input type="number" required className="mono" min={min} max={max}
    step={decimal ? 'any' : 1} disabled={disabled} value={Number.isFinite(value) ? value : ''}
    onChange={(e) => change(e.target.valueAsNumber)} /></label>;
}

function Training({ config: c, change, study }: {
  config: CombineConfig; change: (config: CombineConfig) => void; study: StudyRecord;
}) {
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const advanced = useRef<HTMLDivElement>(null);
  const [alphaGridText, setAlphaGridText] = useState(() => c.linear?.alpha_grid?.join(', ') ?? '');
  const t = c.lgbm;
  const lin = c.linear;
  const linMethod: LinearMethod = lin?.method ?? 'regularized';
  const isZeroParam = lin != null && (linMethod === 'equal_rank' || linMethod === 'winsor_zscore' || linMethod === 'fixed_weights');
  const horizon = c.label_horizon || 1;
  const embargo = c.embargo_days ?? horizon + 1;
  const lookbackDays = c.train_window + (c.valid_window > 0 ? c.valid_window + embargo * 2 : embargo);
  const segment = study.segments.find((s) => s.seq === study.current_segment_seq)!;
  const days = segment.end_date ? (Date.parse(segment.end_date) - Date.parse(segment.start_date)) / 86400000 + 1 : 0;
  const tree = (patch: Partial<LgbmTrainParams>) => change({ ...c, lgbm: { ...t, ...patch } });
  const linearPatch = (patch: Partial<LinearTrainParams>) => change({ ...c, linear: { ...(lin ?? standardLinear), ...patch } });
  const switchLinearMethod = (method: LinearMethod) => {
    const base: LinearTrainParams = {
      ...standardLinear,
      method,
      min_valid_feature_ratio: lin?.min_valid_feature_ratio ?? 0,
      alpha_grid: method === 'regularized' ? lin?.alpha_grid ?? null : null,
      huber_delta: method === 'regularized' && lin?.loss === 'huber' ? lin?.huber_delta ?? 1.35 : null,
      time_decay_halflife: method === 'regularized' || method === 'ic_ir_linear' ? lin?.time_decay_halflife ?? null : null,
      clip_sigma: method === 'winsor_zscore' ? lin?.clip_sigma ?? 3 : null,
      shrinkage: method === 'ic_ir_linear' ? lin?.shrinkage ?? 0 : null,
      non_negative: method === 'ic_ir_linear' ? (lin?.non_negative ?? true) : method === 'regularized' ? (lin?.non_negative ?? false) : null,
    };
    setAlphaGridText(base.alpha_grid?.join(', ') ?? '');
    change({
      ...c,
      preprocess: method === 'equal_rank' ? 'cs_rank' : method === 'winsor_zscore' ? 'cs_zscore' : c.preprocess,
      valid_window: method === 'ic_ir_linear' ? 0 : c.valid_window,
      linear: base,
    });
  };
  const invalidDepth = !lin && t.max_depth === 0;
  function toggleAdvanced() {
    const invalid = advanced.current?.querySelector<HTMLInputElement>('input:invalid');
    if (invalid) return invalid.reportValidity();
    if (!advancedOpen || !invalidDepth) setAdvancedOpen(!advancedOpen);
  }
  return <>
    <div className="toolbar">
      <h3 className="strong">滚动训练与预测设置</h3>
      <div className="mode-switch" role="group" aria-label="模型类型">
        <button type="button" className={!lin ? 'active' : ''} onClick={() => change({ ...c, linear: null })}>{combineModelKinds.lgbm}</button>
        <button type="button" className={lin ? 'active' : ''} onClick={() => {
          const next = lin ?? standardLinear;
          setAlphaGridText(next.alpha_grid?.join(', ') ?? '');
          change({ ...c, linear: next });
        }}>{combineModelKinds.linear}</button>
      </div>
    </div>
    {!isZeroParam && <>
      <div className="field-grid four">
        <Numeric label="预测收益周期（交易日）" value={c.label_horizon} change={(n) =>
          change({ ...c, label_horizon: n, embargo_days: c.embargo_days == null || !Number.isFinite(n)
            ? c.embargo_days : Math.max(n + 1, c.embargo_days || 0) })} />
        <Choice label="预测目标" value={c.label_mode} options={targets} change={(label_mode) => change({ ...c, label_mode })} />
        <Choice label="特征预处理" value={c.preprocess} options={preprocessing} change={(preprocess) => change({ ...c, preprocess })} />
        <Choice label="窗口模式" value={c.window_mode} options={windows} change={(window_mode) => change({ ...c, window_mode })} />
        <Numeric label="训练窗口（日）" value={c.train_window} change={(train_window) => change({ ...c, train_window })} />
        <Numeric label="验证窗口（日）" min={0} value={c.valid_window} change={(valid_window) => change({
          ...c, valid_window, lgbm: valid_window === 0 && !Number.isFinite(t.early_stopping_rounds)
            ? { ...t, early_stopping_rounds: standard.early_stopping_rounds } : t,
        })} />
        <Numeric label="重训步长（日）" value={c.retrain_every} change={(retrain_every) => change({ ...c, retrain_every })} />
        <Numeric label={`双侧隔离期 (≥${horizon + 1})`} min={horizon + 1} value={embargo}
          change={(embargo_days) => change({ ...c, embargo_days })} />
      </div>
      <div className="toolbar-actions muted" aria-live="polite">
        {Number.isFinite(lookbackDays) && <span>单折前置回看 {lookbackDays} 交易日</span>}
        {days > 0 && c.retrain_every > 0 && <span title="按每年约 242 个交易日估算">预计 {Math.ceil(days * 242 / 365 / c.retrain_every)} 折</span>}
      </div>
    </>}
    {lin ? <>
      <div className="toolbar-actions">{linearPresets.map(([name, params]) =>
        <button type="button" className="button" key={name} onClick={() => {
          const m: LinearMethod = params.method ?? 'regularized';
          setAlphaGridText(params.alpha_grid?.join(', ') ?? '');
          change({
            ...c,
            preprocess: m === 'equal_rank' ? 'cs_rank' : m === 'winsor_zscore' ? 'cs_zscore' : c.preprocess,
            valid_window: m === 'ic_ir_linear' ? 0 : c.valid_window,
            linear: params,
          });
        }}>{name}</button>)}</div>
      <div className="field-grid four">
        <Choice label="合成方法" options={factorSetLinearMethods} value={linMethod === 'fixed_weights' ? 'regularized' : linMethod} change={switchLinearMethod} />
        {linMethod === 'winsor_zscore' && <Numeric label="去极值倍数（σ）" decimal min={Number.MIN_VALUE}
          value={lin.clip_sigma ?? 3} change={(clip_sigma) => linearPatch({ clip_sigma })} />}
        {linMethod === 'ic_ir_linear' && <>
          <Numeric label="等权收缩系数" decimal min={0} max={1}
            value={lin.shrinkage ?? 0} change={(shrinkage) => linearPatch({ shrinkage })} />
          <Numeric label="时间衰减半衰期（留空关闭）" decimal min={0}
            value={lin.time_decay_halflife ?? 0}
            change={(n) => linearPatch({ time_decay_halflife: Number.isFinite(n) && n > 0 ? n : null })} />
        </>}
        {linMethod === 'regularized' && <>
          <Choice label="损失函数" options={linearLosses} value={lin.loss}
            change={(loss) => linearPatch({ loss, huber_delta: loss === 'huber' ? (lin.huber_delta ?? 1.35) : null })} />
          <Choice label="验证选参指标" options={linearValidMetrics} value={lin.valid_metric}
            change={(valid_metric) => linearPatch({ valid_metric })} />
          <Numeric label="正则强度 α" decimal min={Number.MIN_VALUE} value={lin.alpha}
            change={(alpha) => linearPatch({ alpha })} />
          <Numeric label="L1 比例 (0=Ridge)" decimal min={0} max={1} value={lin.l1_ratio}
            change={(l1_ratio) => linearPatch({ l1_ratio })} />
          <label>正则网格（逗号分隔，选填）<input className="mono" placeholder="如 0.01, 0.1, 1, 10"
            value={alphaGridText} onChange={(e) => {
              setAlphaGridText(e.target.value);
              linearPatch({ alpha_grid: parseAlphaGrid(e.target.value) });
            }} /></label>
          {lin.loss === 'huber' && <Numeric label="Huber 阈值倍数" decimal min={Number.MIN_VALUE}
            value={lin.huber_delta ?? 1.35} change={(huber_delta) => linearPatch({ huber_delta })} />}
          <Numeric label="时间衰减半衰期（留空关闭）" decimal min={0}
            value={lin.time_decay_halflife ?? 0}
            change={(n) => linearPatch({ time_decay_halflife: Number.isFinite(n) && n > 0 ? n : null })} />
        </>}
        <Numeric label="有效特征最小占比" decimal min={0} max={1} value={lin.min_valid_feature_ratio}
          change={(min_valid_feature_ratio) => linearPatch({ min_valid_feature_ratio })} />
      </div>
      {(linMethod === 'regularized' || linMethod === 'ic_ir_linear') &&
        <label className="toolbar-actions"><input type="checkbox"
          checked={lin.non_negative ?? (linMethod === 'ic_ir_linear')}
          onChange={(e) => linearPatch({ non_negative: e.target.checked })} />
          <span>{linMethod === 'ic_ir_linear' ? '非负截断（负 IC-IR 置 0，全 ≤ 0 退化等权）' : '非负权重约束 (β ≥ 0)'}</span>
        </label>}
      {isZeroParam && <p className="muted">零参数截面合成无需前置训练窗，在当前样本段按日输出信号。</p>}
    </> : <>
      <button type="button" className="toolbar combine-advanced" aria-expanded={advancedOpen}
        onClick={toggleAdvanced}>
        <strong>{advancedOpen ? '▾' : '▸'} 高级参数（LightGBM 树超参）</strong>
        {!advancedOpen && <span className="toolbar-actions muted">
          <span>{objectives[t.objective]}</span><span>{t.num_leaves}叶 / 深{t.max_depth}</span>
          <span>学习率 {t.learning_rate}</span><span>{t.num_boost_round}轮</span><span>L2 {t.lambda_l2}</span>
        </span>}
      </button>
      {advancedOpen && <>
        <div className="toolbar-actions">{presets.map(([name, params]) =>
          <button type="button" className="button" key={name} onClick={() => tree(params)}>{name}</button>)}</div>
        <div className="field-grid four" ref={advanced}>
          <Choice label="损失函数" options={objectives} value={t.objective} change={(objective) => tree({ objective })} />
          <Numeric label="最大迭代树数" max={2147483647} value={t.num_boost_round} change={(num_boost_round) => tree({ num_boost_round })} />
          <Numeric label="早停耐心轮数" min={0} disabled={c.valid_window === 0} value={t.early_stopping_rounds}
            change={(early_stopping_rounds) => tree({ early_stopping_rounds })} />
          <Numeric label="学习率" decimal min={Number.MIN_VALUE} value={t.learning_rate} change={(learning_rate) => tree({ learning_rate })} />
          <Numeric label="最大叶子数" min={2} max={131072} value={t.num_leaves} change={(num_leaves) => tree({ num_leaves })} />
          <Numeric label="最大树深" min={-1} value={t.max_depth} change={(max_depth) => tree({ max_depth })} />
          <Numeric label="叶最小样本数" value={t.min_data_in_leaf} change={(min_data_in_leaf) => tree({ min_data_in_leaf })} />
          <Numeric label="特征列采样" decimal min={Number.MIN_VALUE} max={1} value={t.feature_fraction} change={(feature_fraction) => tree({ feature_fraction })} />
          <Numeric label="样本行采样" decimal min={Number.MIN_VALUE} max={1} value={t.bagging_fraction} change={(bagging_fraction) => tree({ bagging_fraction })} />
          <Numeric label="L1 正则系数" decimal min={0} value={t.lambda_l1} change={(lambda_l1) => tree({ lambda_l1 })} />
          <Numeric label="L2 正则系数" decimal min={0} value={t.lambda_l2} change={(lambda_l2) => tree({ lambda_l2 })} />
          <Numeric label="随机种子" min={-2147483648} max={2147483647} value={t.seed} change={(seed) => tree({ seed })} />
        </div>
      </>}
      {invalidDepth && <ErrorText message="最大树深需为正整数或 -1" />}
    </>}
  </>;
}

export default function NewCombineModal({ study, draft, onClose, onSubmitted }: {
  study: StudyRecord; draft: CombineModalDraft; onClose: () => void; onSubmitted: (run: StudyCombineRunRecord) => void;
}) {
  const labels = useStudyLabels();
  const segment = study.segments.find((s) => s.seq === study.current_segment_seq)!;
  const pool = useQuery(useCallback((signal: AbortSignal) => loadFactors(study.id, 'expr', signal), [study.id]));
  const [dryRun, setDryRun] = useState<StudyCombineDryRun>();
  const [config, setConfig] = useState(
    draft.initialConfig?.linear?.method === 'fixed_weights'
      ? defaults
      : (draft.initialConfig ?? defaults),
  );
  const setsQuery = useQuery(useCallback((signal: AbortSignal) => api.studyFactorSets(study.id, signal), [study.id]));
  const sets = (setsQuery.data ?? []).filter(s => s.status === 'ready');
  const [manualMode, setMode] = useState<'set' | 'all' | 'subset'>();
  const hasDraftSet = draft.factorSetId != null && (!setsQuery.data || sets.some(s => s.id === draft.factorSetId));
  const mode = manualMode ?? (hasDraftSet ? 'set' : draft.initialFeatureIds ? 'subset' : sets.length ? 'set' : 'all');
  const [choice, setChoice] = useState(draft.factorSetId);
  const chosenSetId = choice ?? sets[0]?.id;
  const chosenSet = sets.find(s => s.id === chosenSetId);
  const inherited = mode === 'set' ? chosenSet?.spec.scope_universe : undefined;
  const subset = mode === 'subset';
  const [selection, setSelection] = useState(() => new Set(draft.initialFeatureIds));
  const [search, setSearch] = useState('');
  const [sort, setSort] = useState<'ir' | 'fitness'>('ir');
  const [page, setPage] = useState(0);
  const [error, setError] = useState<string>();
  const [busy, setBusy] = useState(false);
  const usable = pool.data ?? [];
  const accepted = usable.filter(({ factor }) => factor.status === 'accepted');
  const allIds = usable.map(({ factor }) => factor.id);
  const selectedIds = new Set(allIds.filter((id) => selection.has(id)));
  const activeCount = mode === 'set' ? chosenSet?.factor_count ?? 0 : subset ? selectedIds.size : accepted.length;
  const waiting = !manualMode && (draft.factorSetId != null || !draft.initialFeatureIds) && setsQuery.loading;
  const canSubmit = !busy && !waiting && activeCount >= 2 && (config.linear != null || config.lgbm.max_depth !== 0);
  const base = draft.baseFactorFeatureIds && new Set(draft.baseFactorFeatureIds);
  const filtered = usable.filter(({ factor }) =>
    `#${factor.id} ${factor.name} ${factor.description ?? ''}`.toLowerCase().includes(search.trim().toLowerCase()))
    .sort((a, b) => (b.eval?.[sort] ?? -Infinity) - (a.eval?.[sort] ?? -Infinity));

  function changeSource(next: typeof mode, id = chosenSetId) {
    if (next === mode && id === chosenSetId) return;
    setDryRun(undefined);
    setMode(next);
    setChoice(id);
    setConfig(setTrainingScope(config, next === 'set' ? sets.find(s => s.id === id)?.spec.scope_universe : undefined));
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!canSubmit) return;
    const preview = (event.nativeEvent as SubmitEvent).submitter?.getAttribute('value') === 'dry-run';
    const form = new FormData(event.currentTarget);
    const target = String(form.get('name')).trim();
    if (target && !/^[a-z][a-z0-9_]*$/.test(target)) return setError('模型名称须以小写字母开头，只能包含小写字母、数字和下划线');
    setBusy(true);
    setError(undefined);
    setDryRun(undefined);
    try {
      const input = {
        target_name: target || null, description: String(form.get('description')).trim() || null,
        factor_set_id: mode === 'set' ? chosenSetId : null,
        base_factor_id: draft.baseFactorId ?? null, input_factor_ids: subset ? Array.from(selectedIds) : null,
        combine_config: {
          ...setTrainingScope(config, inherited || config.scope_universe),
          embargo_days: config.embargo_days ?? config.label_horizon + 1,
        },
      };
      if (preview) {
        setDryRun(await api.dryRunStudyCombine(study.id, input));
        setBusy(false);
      } else onSubmitted(await api.startStudyCombineRun(study.id, input));
    } catch (cause) {
      setError(errorMessage(cause));
      setBusy(false);
    }
  }

  return <Dialog wide title={draft.baseFactorId ? `从模型 #${draft.baseFactorId} 派生任务` : '新建合成任务'} busy={busy} onClose={onClose}>
    <form className="dialog-form combine-form" onSubmit={submit} onChange={() => setDryRun(undefined)}>
      <fieldset className="dialog-body form-stack" disabled={busy}>
        <dl className="combine-contract">
          {[
            ['股票池', labels.universe(study.universe)], ['基准指数', labels.benchmark(study.benchmark)],
            ['中性化方式', labels.neutralize(study.neutralize)], ['成交价格', labels.exec_price(study.exec_price, study.market)],
            [segment.name, `${segment.start_date} ~ ${segment.end_date ?? '最新'}`],
          ].map(([label, value], i) => <div className="min-w-0" key={i}><dt className="muted">{label}</dt><dd>{value}</dd></div>)}
        </dl>
        <div className="field-grid two">
          <label>目标模型名称（留空自动命名）<input name="name" defaultValue={draft.initialName}
            placeholder={combineAutoNamePlaceholder(config, activeCount)} /></label>
          <label>实验备注（选填）<input name="description" defaultValue={draft.initialDescription} /></label>
        </div>
        <div className="toolbar">
          <strong>输入特征范围</strong>
          <div className="mode-switch">
            <button type="button" className={mode === 'set' ? 'active' : ''} onClick={() => changeSource('set')}>按因子集选择 ({sets.length})</button>
            <button type="button" className={mode === 'all' ? 'active' : ''} onClick={() => changeSource('all')}>全部已采纳 ({accepted.length})</button>
            <button type="button" className={subset ? 'active' : ''} onClick={() => {
              if (!subset && !selection.size && !draft.initialFeatureIds) setSelection(new Set(allIds));
              changeSource('subset');
            }}>{subset || draft.initialFeatureIds ? `手动勾选子集 (${selectedIds.size} / ${usable.length})` : '手动勾选子集'}</button>
          </div>
        </div>
        <ErrorText message={setsQuery.error} retry={setsQuery.retry} />
        {setsQuery.loading && <span className="muted">正在加载因子集…</span>}
        {mode === 'set' && setsQuery.data && (sets.length
          ? <SetTable sets={sets} selected={chosenSetId} onOpen={id => changeSource('set', id)} />
          : <Empty>请在「因子集」中新建因子集，或切换到「全部已采纳」或「手动勾选子集」。</Empty>)}
        <ErrorText message={pool.error} retry={pool.retry} />
        {pool.loading && <span className="muted">正在加载特征池…</span>}
        {subset && <>
          <div className="toolbar-actions study-tools">
            <input aria-label="搜索公式因子" placeholder="搜索 ID、名称或描述" value={search}
              onChange={(e) => { setSearch(e.target.value); setPage(0); }} />
            <select aria-label="公式因子排序" value={sort} onChange={(e) => { setSort(e.target.value as typeof sort); setPage(0); }}>
              <option value="ir">按单因子 IR 排序</option><option value="fitness">按 Fitness 排序</option>
            </select>
            <button type="button" className="button" onClick={() => { setDryRun(undefined); setSelection(new Set(allIds)); }}>全选</button>
            <button type="button" className="button" onClick={() => { setDryRun(undefined); setSelection(new Set()); }}>清空</button>
          </div>
          <div className="surface table-scroll">
            <table className="data-table compact">
              <thead><tr><th /><th>#ID</th><th>公式因子名称</th><th className="numeric">单因子 IR</th>
                <th className="numeric">Fitness</th><th className="numeric">双边换手</th></tr></thead>
              <tbody>{filtered.slice(page * 8, page * 8 + 8).map(({ factor: f, eval: ev }) => <tr key={f.id}>
                <td><input type="checkbox" aria-label={`选择 #${f.id}`} checked={selectedIds.has(f.id)}
                  onChange={() => setSelection(toggleId(selection, f.id))} /></td>
                <td>#{f.id}</td><td>{factorName(f.name)} {base && !base.has(f.id) && <span className="factor-kind blue">新增</span>}</td>
                <td className="numeric mono">{metric(ev?.ir)}</td><td className="numeric mono">{metric(ev?.fitness)}</td>
                <td className="numeric mono">{percent(ev?.two_sided_turnover)}</td>
              </tr>)}</tbody>
            </table>
            {!filtered.length && !pool.loading && <Empty>暂无匹配的公式因子</Empty>}
          </div>
          <Pagination page={page} hasNext={(page + 1) * 8 < filtered.length} onChange={setPage} />
        </>}
        {supportsScope(study) && !waiting && <TrainingScope universes={labels.universes} inherited={inherited}
          config={config} change={setConfig} />}
        <Training study={study} config={config} change={next => { setDryRun(undefined); setConfig(next); }} />
        {config.feature_neutralize && <p className="muted wrap-anywhere">
          输入特征中性化 · {featureNeutralizeLabel(dryRun?.resolved_config ?? config)}
        </p>}
      </fieldset>
      {dryRun && <dl className="combine-contract" aria-live="polite">
        <div><dt className="green">试运行通过</dt><dd>{dryRun.factor_count} 项输入</dd></div>
        <div><dt className="muted">选片范围</dt><dd>{labels.universe(dryRun.selection_universe)}</dd></div>
        <div><dt className="muted">训练股票池</dt><dd>{labels.universe(dryRun.train_universe)}</dd></div>
        <div><dt className="muted">预测范围</dt><dd>{labels.universe(dryRun.predict_universe)}
          {dryRun.resolved_config.sample_filter && dryRun.resolved_config.predict_scope !== 'all' && ' · 过滤后'}</dd></div>
      </dl>}
      <footer className="dialog-footer study-footer">
        <ErrorText message={error ?? ((mode === 'set' ? chosenSet : pool.data) && activeCount < 2 ? '至少选择 2 个输入特征' : undefined)} />
        <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
        <button type="submit" className="button" value="dry-run" disabled={!canSubmit}>试运行</button>
        <button type="submit" className="button primary" disabled={!canSubmit}>
          {busy ? '提交中…' : '提交合成任务'}
        </button>
      </footer>
    </form>
  </Dialog>;
}
