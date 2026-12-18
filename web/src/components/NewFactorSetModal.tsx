import { useCallback, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { FactorSetFilterSpec as Spec, FactorSetItemSummary, StudyFactorSetDetail, StudyFactorSetRecord, StudyRecord } from '../api/types';
import { Dialog, ErrorText, errorMessage, useQuery } from './ui';
import { metric, percent } from './FactorDrawer';
import { priorities, summarizeCycleMix, toggleId } from './combine';
import { MemberTable, SetTable } from './FactorSetTables';

const presets: [string, Spec][] = [
  ['全频正交基底 (秩相关≤0.60)', { min_ir: 0.6, min_fitness: 0.8, min_positive_year_ratio: 0.6, max_abs_rank_corr: 0.6, priority: 'fitness' }],
  ['中慢周期低换手 (换手≤40% 自相关≥0.70)', { min_ir: 0.6, max_two_sided_turnover: 0.4, min_autocorr: 0.7, max_abs_rank_corr: 0.6, priority: 'fitness' }],
  ['快周期高弹性 (自相关≤0.65 秩相关≤0.55)', { min_ir: 0.8, max_autocorr: 0.65, max_abs_rank_corr: 0.55, priority: 'ir' }],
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

function SetChoice({ sets, value, change, count }: {
  sets: StudyFactorSetRecord[]; value?: number | null; change: (id: number | null) => void; count?: number;
}) {
  const [open, setOpen] = useState(false);
  const label = count == null ? '目标因子集' : '基底来源';
  const empty = count == null ? '请选择目标因子集' : `全部已采纳公式因子 (${count} 项)`;
  const title = (s: StudyFactorSetRecord) => `#${s.id} ${s.name} (${s.factor_count} 项)`;
  const selected = sets.find(s => s.id === value);
  if (sets.length <= 50) return <label>{label}
    <select required={count == null} value={value ?? ''} onChange={e => change(Number(e.target.value) || null)}>
      <option value="">{empty}</option>
      {sets.map(s => <option value={s.id} key={s.id}>{title(s)}</option>)}
    </select>
  </label>;
  return <div className="min-w-0 form-stack">
    <span className="muted">{label}</span>
    <button type="button" className="button set-choice" onClick={() => setOpen(!open)}>{selected ? title(selected) : empty} ▾</button>
    {open && <Dialog wide title={label} onClose={() => setOpen(false)}>
      <div className="dialog-body form-stack">
        {count != null && <button type="button" className="button" onClick={() => { change(null); setOpen(false); }}>{empty}</button>}
        <SetTable sets={sets} selected={value} onOpen={id => { change(id); setOpen(false); }} />
      </div>
    </Dialog>}
  </div>;
}

function mean(items: FactorSetItemSummary[], key: 'ir' | 'two_sided_turnover') {
  const values = items.map(item => item[key]).filter(v => v != null);
  return values.length ? values.reduce((a, b) => a + b, 0) / values.length : null;
}

export default function NewFactorSetModal({ study, sets, acceptedExprCount, initialSpec, parentSetId, canCombine, onClose, onSaved }: {
  study: StudyRecord; sets: StudyFactorSetRecord[]; acceptedExprCount: number; initialSpec?: Spec; parentSetId?: number;
  canCombine: boolean; onClose: () => void; onSaved: (detail: StudyFactorSetDetail, startCombine: boolean) => void;
}) {
  const [spec, setSpec] = useState<Spec>(() => ({ parent_set_id: parentSetId, ...initialSpec, exclude_ids: undefined }));
  const [excluded, setExcluded] = useState(() => new Set(initialSpec?.exclude_ids?.filter(id => !initialSpec.include_ids?.includes(id))));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const { parent_set_id, combine_op, secondary_set_id, max_abs_rank_corr } = spec;
  const ready = !combine_op || secondary_set_id != null;
  const query = useQuery(useCallback(async (signal: AbortSignal) => {
    await new Promise<void>(resolve => {
      const timer = window.setTimeout(resolve, 200);
      signal.addEventListener('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
    });
    signal.throwIfAborted();
    return api.previewStudyFactorSet(study.id, spec, signal);
  }, [study.id, spec]), { enabled: ready });
  const preview = query.data;
  const selectedItems = preview?.items.filter(f => !excluded.has(f.factor_id)) ?? [];
  const count = selectedItems.length;
  const hint = spec.max_two_sided_turnover != null ? '低换手' : max_abs_rank_corr != null
    ? '正交基底_r' + Math.round(max_abs_rank_corr * 100) : '筛选派生';
  const patch = (changes: Spec) => setSpec({ ...spec, ...changes });

  async function save(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (busy || !count) return;
    const form = new FormData(e.currentTarget);
    const autoName = preview ? `${hint}_${count}项` : hint;
    const name = String(form.get('name')).trim() || autoName;
    const start = (e.nativeEvent as SubmitEvent).submitter?.getAttribute('value') === 'combine';
    setBusy(true);
    setError(undefined);
    try {
      const detail = await api.createStudyFactorSet(study.id, {
        name, description: String(form.get('description')).trim() || null, source_kind: 'derived',
        spec: { ...spec, include_ids: spec.include_ids?.filter(id => !excluded.has(id)), exclude_ids: Array.from(excluded) },
      });
      onSaved(detail, start && detail.factor_count >= 2);
    } catch (cause) {
      setError(errorMessage(cause));
      setBusy(false);
    }
  }

  return <Dialog wide title={initialSpec ? '按原规则重算派生' : '新建 / 派生因子集'} busy={busy} onClose={onClose}>
    <form className="dialog-form combine-form" onSubmit={save}>
      <fieldset className="dialog-body form-stack" disabled={busy}>
        <div className="field-grid two">
          <label>因子集名称（留空自动命名）<input name="name" placeholder={preview ? `${hint}_${count}项` : hint} /></label>
          <label>说明备注（选填）<input name="description" /></label>
        </div>
        <div className="field-grid two">
          <SetChoice sets={sets} count={acceptedExprCount} value={parent_set_id} change={id => patch({ parent_set_id: id })} />
          <label>集合组合（选填）<select value={combine_op ?? ''} onChange={e => patch({
            combine_op: (e.target.value || null) as Spec['combine_op'], secondary_set_id: e.target.value ? secondary_set_id : null,
          })}>
            <option value="">不叠加其他集合</option><option value="union">并入另一因子集</option>
            <option value="intersect">与另一因子集取交集</option><option value="subtract">排除另一因子集</option>
          </select></label>
          {combine_op && <SetChoice sets={sets} value={secondary_set_id} change={id => patch({ secondary_set_id: id })} />}
        </div>
        <div className="toolbar-actions">{presets.map(([label, rules]) =>
          <button type="button" className="button" key={label} onClick={() => {
            setSpec({ parent_set_id, secondary_set_id, combine_op, ...rules });
            setExcluded(new Set());
          }}>{label}</button>)}</div>
        <div className="field-grid four">
          {fields.map(([key, label, min, max, placeholder]) => {
            const value = spec[key];
            const scale = key === 'max_two_sided_turnover' ? 100 : 1;
            return <label key={key}>{label}<input type="number" step="any" min={min} max={max} placeholder={placeholder}
              value={value == null ? '' : Number((value * scale).toPrecision(15))}
              onChange={e => patch({ [key]: e.target.value === '' ? null : e.target.valueAsNumber / scale })} /></label>;
          })}
          {spec.min_two_sided_turnover != null && <span className="muted">原规则双边换手下限 {percent(spec.min_two_sided_turnover)}</span>}
          {max_abs_rank_corr != null && <label>簇代表保留优先级<select value={spec.priority ?? 'fitness'}
            onChange={e => patch({ priority: e.target.value as Spec['priority'] })}>
            {Object.entries(priorities).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
          </select></label>}
        </div>
        <ErrorText message={query.error} retry={query.retry} />
        {!ready ? <span className="muted">请选择目标因子集</span> : query.loading && <span className="muted">正在预览…</span>}
        {preview && <>
          <dl className="combine-contract" aria-live="polite">
            <div><dt className="muted">基底因子</dt><dd>{preview.source_count} 项</dd></div>
            <div><dt className="muted">指标达标</dt><dd>{preview.metric_passed_count} 项</dd></div>
            <div><dt className="muted">正交折叠剔除</dt><dd>{preview.corr_folded_count} 项</dd></div>
            <div><dt className="muted">最终入选</dt><dd><strong className="green mono">{count} 项</strong></dd></div>
            <div><dt className="muted">入选均值 IR / 换手</dt>
              <dd>{metric(mean(selectedItems, 'ir'))} / {percent(mean(selectedItems, 'two_sided_turnover'))}</dd></div>
            <div><dt className="muted">周期分布（快/中/慢）</dt>
              <dd className="mono">{summarizeCycleMix(selectedItems)}</dd></div>
          </dl>
          <MemberTable items={preview.items} excluded={excluded} onToggle={id => setExcluded(toggleId(excluded, id))} />
        </>}
      </fieldset>
      <footer className="dialog-footer study-footer">
        <ErrorText message={error} />
        <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
        <button className={canCombine ? 'button' : 'button primary'} disabled={busy || !count}>保存因子集 ({count} 项)</button>
        {canCombine && count >= 2 && <button type="submit" value="combine" className="button primary" disabled={busy}>保存并发起合成 →</button>}
      </footer>
    </form>
  </Dialog>;
}
