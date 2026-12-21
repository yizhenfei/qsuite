import { useCallback, useState } from 'react';
import { api } from '../api/client';
import type { BacktestFactorBinding, BacktestRunSummary, FactorKind, MarketDomain, StrategyBuildSummary, StudyRecord } from '../api/types';
import { dateLabel, Dialog, Empty, ErrorText, errorMessage, Pagination, useQuery } from './ui';
import { FactorKindPill } from './FactorDrawer';
import { usePageSearch } from './usePageSearch';

type Props = {
  study: StudyRecord;
  initialRun?: BacktestRunSummary;
  onClose: () => void;
  onSubmitted: () => void;
  openLibrary: () => void;
};

function Picker({ studyId, market, choose, openLibrary }: {
  studyId?: number; market?: MarketDomain; choose: (id: number, name: string | null, kind?: FactorKind) => void; openLibrary: () => void;
}) {
  const { page, setPage, offset, search, setSearch, q } = usePageSearch(20);
  const [accepted, setAccepted] = useState(true);
  const [kind, setKind] = useState<FactorKind>();
  const { data, error, retry } = useQuery(useCallback(async (signal: AbortSignal) => {
    if (studyId) {
      const result = await api.factors({ study_id: studyId, status: accepted ? 'accepted' : undefined, kind, q, limit: 20, offset }, signal);
      return { total: result.total, items: result.items.map(({ factor }) => ({
        id: factor.id, name: factor.name, kind: factor.kind, label: <FactorKindPill kind={factor.kind} />,
        description: factor.description,
      })) };
    }
    const result = await api.strategies({ market, status: 'ready', q, limit: 20, offset }, signal);
    return { total: result.total, items: result.items.map(s => ({
      id: s.id, name: s.name, kind: undefined, label: s.latest_build ? 'v' + s.latest_build.build_seq : '', description: s.description,
    })) };
  }, [studyId, market, accepted, kind, offset, q]));

  return <div className="surface factor-card view">
    <input autoFocus placeholder={studyId ? '搜索课题因子' : '搜索策略名称或说明'} value={search}
      onChange={e => setSearch(e.target.value)} onKeyDown={e => { if (e.key === 'Enter') e.preventDefault(); }} />
    {studyId && <div className="toolbar">
      <div className="filter-list">{['仅已采纳', '全部状态'].map((label, i) =>
        <button type="button" key={label} className={accepted === !i ? 'filter selected' : 'filter'}
          onClick={() => { setAccepted(!i); setPage(0); }}>{label}</button>)}</div>
      <div className="filter-list">{([undefined, 'expr', 'gru', 'lgbm'] as const).map((k, i) =>
        <button type="button" key={i} className={kind === k ? 'filter selected' : 'filter'}
          onClick={() => { setKind(k); setPage(0); }}>{['全部类型', '公式 EXPR', '神经 GRU', '组合模型'][i]}</button>)}</div>
    </div>}
    <ErrorText message={error} retry={retry} />
    <div className="work-options">{data?.items.map(item =>
      <button type="button" key={item.id} title={item.description ?? undefined} onClick={() => choose(item.id, item.name, item.kind)}>
        <span className="mono muted">#{item.id}</span><span className="truncate">{item.name || item.description}</span>
        <span className="muted">{item.label}</span>
      </button>)}</div>
    {data && !data.total && <Empty>{studyId || q ? '暂无匹配结果' : <>暂无就绪策略　<button type="button" className="text-button blue" onClick={openLibrary}>策略库</button></>}</Empty>}
    {data && <Pagination page={page} onChange={setPage} hasNext={offset + 20 < data.total} />}
  </div>;
}

export default function NewBacktestModal(props: Props) {
  const initial = props.initialRun;
  const [id, setId] = useState(initial?.strategy_id ?? 0);
  const [picking, setPicking] = useState(!initial?.strategy_id);
  const [buildId, setBuildId] = useState(initial?.strategy_build_id ?? 0);
  const [busy, setBusy] = useState(false);
  const { data, error, retry } = useQuery(useCallback((signal: AbortSignal) => api.strategy(id, signal), [id]), { enabled: !!id });
  const build = data?.builds.find(b => b.id === buildId) ?? data?.latest_build;
  return <Dialog wide title={initial ? '复用配置发起回测' : '发起回测'} busy={busy} onClose={props.onClose}>
    <div className="dialog-body form-stack">
      {initial && (
        <div className="muted">
          已从 <span className="mono">#{initial.id}</span> {initial.name || initial.strategy_name} 预填策略构建、因子槽位、参数与交易成本
        </div>
      )}
      <div className="toolbar">
        <strong>{data?.strategy.name ?? '选择策略'}</strong>
        {!!id && <button className="text-button" disabled={busy} onClick={() => setPicking(!picking)}>{picking ? '收起' : '更换策略'}</button>}
      </div>
      {picking && !busy && <Picker market={props.study.market ?? 'cn_a'} openLibrary={props.openLibrary} choose={next => { setId(next); setBuildId(0); setPicking(false); }} />}
      <ErrorText message={error} retry={retry} />
      {build && data && <>
        <select aria-label="构建版本" disabled={busy} value={build.id} onChange={e => setBuildId(+e.target.value)}>
          {data.builds.map(b => <option key={b.id} value={b.id}>
            {b.id === data.latest_build?.id ? '最新构建' : '构建'} v{b.build_seq} · {dateLabel(b.created_at)}
          </option>)}
        </select>
        <RunForm
          key={`${build.id}-${initial?.id ?? 0}`}
          {...props}
          build={build}
          initialRun={initial && build.strategy_id === initial.strategy_id ? initial : undefined}
          busy={busy}
          setBusy={setBusy}
        />
      </>}
    </div>
  </Dialog>;
}

const costs = [
  ['initial_cash', '初始资金', '1000000'], ['slippage_bps', '滑点（基点）', '0'],
  ['commission_rate', '佣金费率', '0.00025'], ['min_commission', '最低佣金', '5'],
  ['stamp_duty', '印花税', 'historical'], ['dividend_tax', '红利税', 'statutory'],
  ['max_volume_ratio', '最大成交量占比', '0.10'],
] as const;

const cryptoCosts = [
  ['initial_cash', '初始保证金 (USDT)', '100000'],
  ['max_leverage', '最大杠杆倍数', '1'],
  ['spot_maker_fee_rate', '现货 Maker 费率', '0.0010'],
  ['spot_taker_fee_rate', '现货 Taker 费率', '0.0010'],
  ['perp_maker_fee_rate', '永续 Maker 费率', '0.0002'],
  ['perp_taker_fee_rate', '永续 Taker 费率', '0.0005'],
  ['slippage_bps', '滑点（基点）', '0'],
] as const;

function initialSlots(build: StrategyBuildSummary, initial?: BacktestRunSummary) {
  const bySlot = new Map((initial?.factor_bindings ?? []).map(b => [b.slot, b]));
  const base = build.factor_slots.map(s => {
    const binding = bySlot.get(s.slot);
    if (binding) bySlot.delete(s.slot);
    return { ...s, binding };
  });
  const extras = Array.from(bySlot.values()).map(binding => ({
    slot: binding.slot,
    required: true,
    description: '',
    binding,
  }));
  return [...base, ...extras];
}

function initialParams(build: StrategyBuildSummary, initial?: BacktestRunSummary) {
  const overrides = new Map(Object.entries(initial?.params ?? {}));
  const base = build.param_specs.map(p => {
    const val = overrides.get(p.key);
    if (val !== undefined) overrides.delete(p.key);
    return val !== undefined ? { ...p, default_value: val } : p;
  });
  const extras = Array.from(overrides.entries()).map(([key, default_value]) => ({
    key,
    default_value,
    description: '',
  }));
  return [...base, ...extras];
}

function configDefault(key: string, fallback: string, initial?: BacktestRunSummary): string {
  const val = initial?.config?.[key];
  if (val === undefined || val === null || val === '') return fallback;
  return String(val);
}

function RunForm({ study, openLibrary, build, initialRun, onSubmitted, busy, setBusy }: Props & {
  build: StrategyBuildSummary; busy: boolean; setBusy: (busy: boolean) => void;
}) {
  const isCrypto = study.market === 'crypto';
  const segment = study.segments.find(s => s.seq === study.current_segment_seq)!;
  const [slots, setSlots] = useState<(typeof build.factor_slots[number] & { binding?: BacktestFactorBinding })[]>(() => initialSlots(build, initialRun));
  const [picker, setPicker] = useState<number>();
  const [params, setParams] = useState(() => initialParams(build, initialRun));
  const [error, setError] = useState('');
  const [start, setStart] = useState(() => {
    if (!initialRun?.start_date || initialRun.segment_seq !== segment.seq) return '';
    return initialRun.start_date > segment.start_date ? initialRun.start_date : '';
  });
  const [end, setEnd] = useState(() => {
    if (!initialRun?.end_date || initialRun.segment_seq !== segment.seq || !segment.end_date) return '';
    return initialRun.end_date < segment.end_date ? initialRun.end_date : '';
  });
  const [intrabar1m, setIntrabar1m] = useState(() => Boolean(initialRun?.config?.intrabar_1m));
  const defaultName = initialRun ? `${initialRun.name || initialRun.strategy_name}_copy` : '';

  return <form className="form-stack" onSubmit={async e => {
    e.preventDefault();
    const form = new FormData(e.currentTarget);
    const keys = params.map(p => p.key.trim());
    const names = slots.map(s => s.slot.trim());
    if (names.includes('') || new Set(names).size < names.length) return setError('槽位名不能为空或重复');
    if (keys.includes('') || new Set(keys).size < keys.length) return setError('参数名不能为空或重复');
    if (slots.some(s => s.required && !s.binding)) return setError('请为必填槽位选择因子');
    const factor_bindings = slots.flatMap((s, i) => s.binding ? [{ ...s.binding, slot: names[i] }] : []);
    setBusy(true);
    setError('');
    try {
      const fields = isCrypto ? cryptoCosts : costs;
      await api.submitStudyBacktestTask(study.id, {
        strategy_id: build.strategy_id, strategy_build_id: build.id, name: String(form.get('name')).trim() || undefined,
        request: {
          ...Object.fromEntries(fields.map(([key]) => [key, String(form.get(key)).trim()])),
          ...(isCrypto ? { bar_interval: study.bar_interval ?? '1h', intrabar_1m: intrabar1m } : {}),
          start_date: start || undefined, end_date: end || undefined, factor_bindings,
          params: Object.fromEntries(params.map((p, i) => [keys[i], p.default_value])),
        },
      });
      onSubmitted();
    } catch (cause) { setError(errorMessage(cause)); setBusy(false); }
  }}>
    <label>回测名称<input name="name" defaultValue={defaultName} placeholder="选填" /></label>
    <div className="label-row"><strong>挂载因子</strong>
      <button type="button" className="text-button" onClick={() => setSlots([...slots, { slot: '', required: true, description: '' }])}>添加槽位</button>
    </div>
    {slots.map((s, i) => {
      const change = (patch: Partial<typeof s>) => setSlots(slots.map((v, n) => i === n ? { ...v, ...patch } : v));
      return <div className="view" key={i}>
        <div className="work-fields">
          {i < build.factor_slots.length ? <div>{s.slot} {s.required && ' *'}<div className="muted">{s.description}</div></div>
            : <input placeholder="槽位名" value={s.slot} onChange={e => change({ slot: e.target.value })} />}
          <button className="button truncate" type="button" onClick={() => setPicker(picker === i ? undefined : i)}>
            {s.binding ? '#' + s.binding.factor_id + ' ' + (s.binding.factor_name ?? '') : '选择因子'}</button>
          {i >= build.factor_slots.length ? <button type="button" className="text-button muted"
            onClick={() => { setPicker(undefined); setSlots(slots.filter((_, n) => n !== i)); }}>移除</button>
            : <button type="button" className="text-button muted" disabled={!s.binding} onClick={() => change({ binding: undefined })}>清除</button>}
        </div>
        {picker === i && <Picker studyId={study.id} openLibrary={openLibrary} choose={(factor_id, factor_name, kind) => {
          change({ binding: { slot: s.slot, factor_id, factor_name, factor_kind: kind! } });
          setPicker(undefined);
        }} />}
      </div>;
    })}
    <div className="label-row"><strong>策略参数</strong>
      <button type="button" className="text-button" onClick={() => setParams([...params,
        { key: '', default_value: '', description: '' }])}>+ 添加自定义参数</button>
    </div>
    {params.map((p, i) => {
      const change = (patch: Partial<typeof p>) => setParams(params.map((v, n) => i === n ? { ...v, ...patch } : v));
      return <div className="work-fields" key={i}>
        {i < build.param_specs.length ? <div>{p.key}<div className="muted">{p.description}</div></div>
          : <input placeholder="参数名" value={p.key} onChange={e => change({ key: e.target.value })} />}
        <input aria-label={p.key || '参数值'} value={p.default_value} onChange={e => change({ default_value: e.target.value })} />
        {i >= build.param_specs.length && <button type="button" className="text-button muted"
          onClick={() => setParams(params.filter((_, n) => n !== i))}>移除</button>}
      </div>;
    })}
    <details><summary>{isCrypto ? '保证金、费率与撮合设置' : '交易制度与成本设置'}</summary>
      <div className="field-grid three">
          {(isCrypto ? cryptoCosts : costs).map(([key, label, value]) => <label key={key}>{label}<input required name={key} defaultValue={configDefault(key, value, initialRun)}
            onInvalid={e => e.currentTarget.closest('details')?.setAttribute('open', '')} /></label>)}
        {isCrypto && <label><input type="checkbox" checked={intrabar1m} onChange={e => setIntrabar1m(e.target.checked)} /> 启用 1 分钟线盘中回放</label>}
        <label>开始日期<input type="date" min={segment.start_date} max={end || segment.end_date || undefined}
          value={start} onChange={e => setStart(e.target.value)} /></label>
        <label>结束日期<input type="date" min={start || segment.start_date} max={segment.end_date ?? undefined}
          value={end} onChange={e => setEnd(e.target.value)} /></label>
      </div>
    </details>
    <ErrorText message={error} />
    <button className="button primary" disabled={busy}>提交回测</button>
  </form>;
}
