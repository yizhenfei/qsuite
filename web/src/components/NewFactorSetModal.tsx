import { useCallback, useMemo, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { Cne5Progress } from '../api/cne5Screening';
import { Cne5Fields, Cne5Status } from './Cne5Screening';
import { clearCne5, cne5Error, setScreen, supportsCne5, usesCne5 } from './cne5Filters';
import type { FactorSetFilterSpec as Spec, FactorSetItemSummary, StudyFactorSetDetail, StudyFactorSetRecord, StudyRecord } from '../api/types';
import { Dialog, ErrorText, errorMessage, useQuery } from './ui';
import { metric, percent } from './FactorDrawer';
import { priorities, summarizeCycleMix, toggleId } from './combine';
import { MemberTable, SetTable } from './FactorSetTables';
import { ScopeSelect } from './ScopeFields';
import { presetSpec, screeningError, screeningMode, setScreeningMode, supportsScope, type ScreeningMode } from './scopeUniverse';

const presets: [string, Spec][] = [
  ['全频正交基底 (秩相关≤0.60)', { min_ir: 0.6, min_fitness: 0.8, min_positive_year_ratio: 0.6, max_abs_rank_corr: 0.6, sort_by: 'fitness' }],
  ['中慢周期低换手 (换手≤40% 自相关≥0.70)', { min_ir: 0.6, max_two_sided_turnover: 0.4, min_autocorr: 0.7, max_abs_rank_corr: 0.6, sort_by: 'fitness' }],
  ['快周期高弹性 (自相关≤0.65 秩相关≤0.55)', { min_ir: 0.8, max_autocorr: 0.65, max_abs_rank_corr: 0.55, sort_by: 'ir' }],
  ['清空筛选条件', {}],
];

const fields = [
  ['min_ir', '单因子 IR 下限'],
  ['min_fitness', 'Fitness 下限'],
  ['min_abs_rank_ic', '|RankIC| 下限', 0],
  ['min_positive_year_ratio', '正收益年份占比下限', 0, 1, '如 0.6'],
  ['max_two_sided_turnover', '双边换手上限 (%)', 0, 500],
  ['min_autocorr', '日秩自相关下限', -1, 1, '如 0.70'],
  ['max_autocorr', '日秩自相关上限', -1, 1, '如 0.65'],
  ['max_abs_rank_corr', '最大截面秩相关', 0.05, 1, '如 0.60'],
] as const;

function SetChoice({ sets, value, acceptedOnly, change, evaluatedCount, acceptedCount }: {
  sets: StudyFactorSetRecord[];
  value?: number | null;
  acceptedOnly?: boolean;
  change: (id: number | null, acceptedOnly?: boolean) => void;
  evaluatedCount?: number;
  acceptedCount?: number;
}) {
  const [open, setOpen] = useState(false);
  const isBase = evaluatedCount != null;
  const label = isBase ? '基底来源' : '目标因子集';
  const allPoolLabel = `全部已评测公式因子 (${evaluatedCount ?? 0} 项)`;
  const acceptedPoolLabel = `仅已采纳公式因子 (${acceptedCount ?? 0} 项)`;
  const showAcceptedOption = isBase && ((acceptedCount ?? 0) > 0 || acceptedOnly);
  const empty = isBase ? (acceptedOnly ? acceptedPoolLabel : allPoolLabel) : '请选择目标因子集';
  const title = (s: StudyFactorSetRecord) => `#${s.id} ${s.name} (${s.factor_count} 项)`;
  const selected = sets.find(s => s.id === value);
  const selectValue = value != null ? String(value) : acceptedOnly ? 'accepted' : '';
  if (sets.length <= 50) return <label>{label}
    <select required={!isBase} value={selectValue} onChange={e => {
      if (e.target.value === 'accepted') change(null, true);
      else change(Number(e.target.value) || null, false);
    }}>
      <option value="">{isBase ? allPoolLabel : '请选择目标因子集'}</option>
      {showAcceptedOption && <option value="accepted">{acceptedPoolLabel}</option>}
      {sets.map(s => <option value={s.id} key={s.id}>{title(s)}</option>)}
    </select>
  </label>;
  return <div className="min-w-0 form-stack">
    <span className="muted">{label}</span>
    <button type="button" className="button set-choice" onClick={() => setOpen(!open)}>{selected ? title(selected) : empty} ▾</button>
    {open && <Dialog wide title={label} onClose={() => setOpen(false)}>
      <div className="dialog-body form-stack">
        {isBase && <div className="toolbar-actions">
          <button type="button" className={!value && !acceptedOnly ? 'button primary' : 'button'}
            onClick={() => { change(null, false); setOpen(false); }}>{allPoolLabel}</button>
          {showAcceptedOption && <button type="button" className={!value && acceptedOnly ? 'button primary' : 'button'}
            onClick={() => { change(null, true); setOpen(false); }}>{acceptedPoolLabel}</button>}
        </div>}
        <SetTable sets={sets} selected={value} onOpen={id => { change(id, false); setOpen(false); }} />
      </div>
    </Dialog>}
  </div>;
}

function mean(items: FactorSetItemSummary[], key: 'ir' | 'two_sided_turnover') {
  const values = items.map(item => item[key]).filter(v => v != null);
  return values.length ? values.reduce((a, b) => a + b, 0) / values.length : null;
}

function uniqueSetName(base: string, existing: Set<string>): string {
  if (!existing.has(base)) return base;
  for (let seq = 2; ; seq++) {
    const candidate = `${base}_${seq}`;
    if (!existing.has(candidate)) return candidate;
  }
}

export default function NewFactorSetModal({ study, sets, existingNames, evaluatedExprCount, acceptedExprCount, initialSpec, parentSetId, canCombine, onClose, onSaved }: {
  study: StudyRecord; sets: StudyFactorSetRecord[]; existingNames?: string[]; evaluatedExprCount: number; acceptedExprCount: number;
  initialSpec?: Spec; parentSetId?: number;
  canCombine: boolean; onClose: () => void; onSaved: (detail: StudyFactorSetDetail, startCombine: boolean) => void;
}) {
  const stock = supportsCne5(study);
  const [screenEdited, setScreenEdited] = useState(false);
  const [progress, setProgress] = useState<Cne5Progress>();
  const [spec, setSpec] = useState<Spec>(() => setScreen({
    parent_set_id: parentSetId, ...initialSpec, exclude_ids: undefined, parent_snapshot_version: undefined,
  }, stock));
  const requestSpec = useMemo(() => setScreen(spec, stock), [spec, stock]);
  const screenError = cne5Error(requestSpec);
  const [mode, setMode] = useState(() => screeningMode(initialSpec));
  const segment = study.segments.find(s => s.seq === study.current_segment_seq)!;
  const universes = useQuery(api.miningUniverses, { enabled: supportsScope(study) });
  const [excluded, setExcluded] = useState(() => new Set(initialSpec?.exclude_ids?.filter(id => !initialSpec.include_ids?.includes(id))));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const { parent_set_id, combine_op, secondary_set_id, max_abs_rank_corr, rolling } = spec;
  const reeval = mode !== 'static';
  const isAsyncBuild = reeval || max_abs_rank_corr != null;
  const windowError = screeningError(spec, mode, segment);
  const ready = !screenError && !windowError && (!combine_op || secondary_set_id != null)
    && (max_abs_rank_corr == null || (max_abs_rank_corr > 0 && max_abs_rank_corr <= 1));
  const previewEnabled = ready && !reeval && !screenEdited;
  const query = useQuery(useCallback(async (signal: AbortSignal) => {
    setProgress(undefined);
    await new Promise<void>(resolve => {
      const timer = window.setTimeout(resolve, 200);
      signal.addEventListener('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
    });
    signal.throwIfAborted();
    try {
      return await api.previewStudyFactorSet(study.id, requestSpec, signal, setProgress);
    } finally {
      if (!signal.aborted) setProgress(undefined);
    }
  }, [study.id, requestSpec]), { enabled: previewEnabled });
  const preview = previewEnabled && !progress ? query.data : undefined;
  const selectedItems = preview?.items.filter(f => !excluded.has(f.factor_id)) ?? [];
  const excludedVisibleCount = preview ? preview.items.length - selectedItems.length : 0;
  const count = !preview ? 0
    : preview.items_truncated ? Math.max(0, preview.selected_count - excludedVisibleCount)
      : selectedItems.length;
  const previewMeanIr = preview && (preview.items_truncated || excluded.size === 0) ? preview.mean_ir : mean(selectedItems, 'ir');
  const previewMeanTurnover = preview && (preview.items_truncated || excluded.size === 0) ? preview.mean_turnover : mean(selectedItems, 'two_sided_turnover');
  const previewCycleMix = preview && (preview.items_truncated || excluded.size === 0)
    ? (preview.cycle_mix ?? '—')
    : summarizeCycleMix(selectedItems);
  const takenNames = new Set(existingNames ?? sets.map(s => s.name));
  const corrSuffix = max_abs_rank_corr != null ? `_r${Math.round(max_abs_rank_corr * 100)}` : '';
  const hint = spec.max_two_sided_turnover != null
    ? `低换手${corrSuffix}`
    : max_abs_rank_corr != null
      ? `正交基底${corrSuffix}`
      : '筛选派生';
  const defaultName = uniqueSetName(spec.scope_universe ? `${spec.scope_universe}_${hint}`
    : !isAsyncBuild && preview ? `${hint}_候选${count}项` : hint, takenNames);
  const canStartCombine = canCombine && count >= 2 && (spec.max_factors == null || spec.max_factors >= 2);
  const patch = (changes: Spec) => setSpec({ ...spec, ...changes });
  const canSubmit = !busy && ready && (reeval || count > 0);
  const priority = <label>{max_abs_rank_corr != null ? '簇代表保留优先级' : '入选优先级'}
    <select value={spec.sort_by ?? 'fitness'} onChange={e => {
      patch({ sort_by: e.target.value as Spec['sort_by'] });
      setScreenEdited(false);
    }}>
      {Object.entries(priorities).map(([key, label]) =>
        (stock || key !== 'pure_rank_ic_ann_ir_5d') && <option key={key} value={key}>{label}</option>)}
    </select>
  </label>;

  function changeMode(next: ScreeningMode, updated = spec) {
    setMode(next);
    setScreenEdited(false);
    setProgress(undefined);
    setSpec(setScreeningMode(updated, next));
  }

  async function save(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (!canSubmit) return;
    const form = new FormData(e.currentTarget);
    const name = String(form.get('name')).trim() || defaultName;
    const start = !isAsyncBuild && (e.nativeEvent as SubmitEvent).submitter?.getAttribute('value') === 'combine';
    setBusy(true);
    setError(undefined);
    try {
      const detail = await api.createStudyFactorSet(study.id, {
        name, description: String(form.get('description')).trim() || null, source_kind: 'derived',
        spec: { ...requestSpec, include_ids: spec.include_ids?.filter(id => !excluded.has(id)), exclude_ids: Array.from(excluded) },
      }, setProgress);
      onSaved(detail, start && detail.status === 'ready' && detail.factor_count >= 2);
    } catch (cause) {
      setProgress(undefined);
      setError(errorMessage(cause));
      setBusy(false);
    }
  }

  return <Dialog wide title={initialSpec ? '按原规则重算派生' : '新建 / 派生因子集'} busy={busy} onClose={onClose}>
    <form className="dialog-form combine-form" onSubmit={save}>
      <div className="dialog-body"><fieldset className="form-stack" disabled={busy}>
        <div className="field-grid two">
          <label>因子集名称（留空自动命名）<input name="name" placeholder={defaultName} /></label>
          <label>说明备注（选填）<input name="description" /></label>
        </div>
        <div className="field-grid two">
          <SetChoice sets={sets} evaluatedCount={evaluatedExprCount} acceptedCount={acceptedExprCount}
            value={parent_set_id} acceptedOnly={spec.accepted_only}
            change={(id, acceptedOnly) => patch({
              parent_set_id: id, accepted_only: Boolean(acceptedOnly),
              rolling: id && spec.rolling ? { ...spec.rolling, auto_import_global: false } : spec.rolling,
            })} />
          {!spec.rolling && <label>集合组合（选填）<select value={combine_op ?? ''} onChange={e => patch({
            combine_op: (e.target.value || null) as Spec['combine_op'], secondary_set_id: e.target.value ? secondary_set_id : null,
          })}>
            <option value="">不叠加其他集合</option><option value="union">并入另一因子集</option>
            <option value="intersect">与另一因子集取交集</option><option value="subtract">排除另一因子集</option>
          </select></label>}
          {combine_op && <SetChoice sets={sets} value={secondary_set_id} change={id => patch({ secondary_set_id: id })} />}
          {supportsScope(study) && <ScopeSelect label="选因子股票池" universes={universes} value={spec.scope_universe}
            change={value => {
              const updated = { ...spec, scope_universe: value || undefined };
              if (value && mode === 'static') changeMode(combine_op ? 'window' : 'rolling', updated);
              else setSpec(updated);
            }} />}
          {(stock || reeval) && <label>筛选方式
            <select value={mode} onChange={e => changeMode(e.target.value as ScreeningMode)}>
              <option value="static" disabled={!!spec.scope_universe}>直接使用课题指标</option>
              <option value="rolling" disabled={!!combine_op}>滚动筛选</option>
              <option value="window">指定日期区间评测</option>
            </select>
          </label>}
        </div>
        {mode === 'window' && <div className="field-grid two">
          <label>评测开始日期（默认 {segment.start_date}）
            <input type="date" value={spec.eval_start ?? ''} min={study.segments[0].start_date} max={segment.end_date ?? undefined}
              onChange={e => patch({ eval_start: e.target.value || undefined })} />
          </label>
          <label>评测结束日期（默认 {segment.end_date ?? '最新'}）
            <input type="date" value={spec.eval_end ?? ''} min={study.segments[0].start_date} max={segment.end_date ?? undefined}
              onChange={e => patch({ eval_end: e.target.value || undefined })} />
          </label>
        </div>}
        {rolling && <div className="field-grid four">
          {([['window_bars', '回看窗口', 20], ['step_bars', '切片间隔', 1], ['eval_horizon', '收益周期', 1]] as const)
            .map(([key, title, min]) => <label key={key}>{title}（交易日）
              <input type="number" required min={min} max={key === 'eval_horizon' ? rolling.window_bars - 1 : undefined}
                value={rolling[key] || ''} onChange={e => patch({ rolling: { ...rolling, [key]: Number(e.target.value) } })} />
            </label>)}
          {rolling.auto_import_global !== false && <span className="muted">沿用全局因子库自动导入规则</span>}
        </div>}
        {reeval && <p className="muted" aria-live="polite">
          评测与正交去重使用 {spec.scope_universe || study.universe}。提交后在后台评测，创建时不预览指标。
        </p>}
        <div className="toolbar-actions">{presets.map(([label, rules]) =>
          <button type="button" className="button" key={label} onClick={() => {
            setSpec(presetSpec(spec, rules));
            setScreenEdited(false);
            setExcluded(new Set());
          }}>{label}</button>)}</div>
        <div className="field-grid four">
          {fields.map(([key, label, min, max, placeholder]) => {
            const value = spec[key];
            const scale = key === 'max_two_sided_turnover' ? 100 : 1;
            return <label key={key}>{label}<input type="number" step="any" min={min} max={max} placeholder={placeholder}
              value={value == null ? '' : Number((value * scale).toPrecision(15))}
              onChange={e => {
                const n = e.target.valueAsNumber;
                patch({ [key]: e.target.value === '' || !Number.isFinite(n) ? null : n / scale });
              }} /></label>;
          })}
          {spec.min_two_sided_turnover != null && <span className="muted">原规则双边换手下限 {percent(spec.min_two_sided_turnover)}</span>}
          {(reeval || usesCne5(requestSpec) || spec.max_factors != null) && <label>{rolling ? '单片因子上限' : '因子数上限'}
            <input type="number" min="1" placeholder="不限" value={spec.max_factors ?? ''}
              onChange={e => patch({ max_factors: e.target.value ? e.target.valueAsNumber : undefined })} />
          </label>}
          {!stock && isAsyncBuild && priority}
        </div>
        {stock && <Cne5Fields value={spec} sort={priority} error={screenError}
          onChange={changes => {
            patch(changes);
            if (!reeval && !changes.cne5_ret_kind) setScreenEdited(true);
          }}
          onReset={() => { setSpec(clearCne5(spec)); setScreenEdited(false); }}
          action={!reeval && <button type="button" className="button primary"
            disabled={!ready || (previewEnabled && query.loading)}
            onClick={() => screenEdited ? setScreenEdited(false) : query.retry()}>更新预览</button>} />}
        {previewEnabled && <ErrorText message={query.error} retry={query.retry} />}
        {stock && (previewEnabled || busy) &&
          <Cne5Status progress={progress} coverage={preview?.cne5_coverage} selected={count} />}
        {!screenError && (!ready
          ? <span className="muted">{windowError ?? (combine_op && secondary_set_id == null ? '请选择目标因子集' : '请输入有效的最大截面秩相关 (0 ~ 1)')}</span>
          : !reeval && !progress && (screenEdited || query.loading) && <span className="muted">
            {screenEdited ? '筛选条件已修改，请更新预览。' : '正在预览…'}
          </span>)}
        {preview && <>
          <dl className="combine-contract" aria-live="polite">
            <div><dt className="muted">基底因子</dt><dd>{preview.source_count} 项</dd></div>
            <div><dt className="muted">指标达标</dt><dd>{preview.metric_passed_count} 项</dd></div>
            <div><dt className="muted">{isAsyncBuild ? '待正交候选' : '候选因子'}</dt>
              <dd><strong className="mono">{count} 项</strong></dd></div>
            {isAsyncBuild && (
              <div><dt className="muted">正交去重方式</dt><dd className="mono">|r| ≤ {max_abs_rank_corr}（提交后后台执行）</dd></div>
            )}
            {spec.max_factors != null && <div><dt className="muted">建集上限</dt><dd>{spec.max_factors} 项</dd></div>}
            <div><dt className="muted">候选均值 IR / 换手</dt>
              <dd>{metric(previewMeanIr)} / {percent(previewMeanTurnover)}</dd></div>
            <div><dt className="muted">候选周期分布</dt>
              <dd className="mono">{previewCycleMix}</dd></div>
          </dl>
          {preview.items_truncated && (
            <span className="muted">
              候选共 <span className="mono">{count}</span> 项，预览表格仅展示排序前 <span className="mono">{preview.items.length}</span> 项
            </span>
          )}
          <MemberTable showCne5={stock && !!preview.cne5_coverage} items={preview.items} excluded={excluded} onToggle={id => setExcluded(toggleId(excluded, id))} />
        </>}
      </fieldset></div>
      <footer className="dialog-footer study-footer">
        <ErrorText message={error} />
        <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
        {isAsyncBuild ? (
          <button type="submit" className="button primary" disabled={!canSubmit}>
            {reeval ? '提交后台建集' : `提交正交建集（候选 ${count} 项）`}
          </button>
        ) : <>
          <button className={canStartCombine ? 'button' : 'button primary'} disabled={!canSubmit}>
            保存因子集（候选 {count} 项）
          </button>
          {canStartCombine && (
            <button type="submit" value="combine" className="button primary" disabled={!canSubmit}>保存并发起合成 →</button>
          )}
        </>}
      </footer>
    </form>
  </Dialog>;
}
