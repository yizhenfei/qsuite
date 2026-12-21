import { useCallback, useEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import type { StrategyDetail, StrategyRecord, CompilerDiagnostic, MarketDomain } from '../api/types';
import { dateLabel, Dialog, Empty, ErrorText, errorMessage, useQuery } from './ui';
import { validName } from './NewStrategyModal';

type Props = { id: number; onLoaded: (name: string, market?: MarketDomain) => void; onDeleted: () => void };
type Draft = Pick<StrategyRecord, 'source_code' | 'factor_slots' | 'param_specs' | 'name' | 'description'>;

function draftOf({ source_code, factor_slots, param_specs, name, description }: StrategyRecord): Draft {
  return { source_code, factor_slots, param_specs, name, description };
}

export default function StrategyWorkspaceView(props: Props) {
  const { id } = props;
  const query = useQuery(useCallback((signal: AbortSignal) => api.strategy(id, signal), [id]));
  if (!query.data) return query.loading ? <Empty>加载中…</Empty> : <ErrorText message={query.error} retry={query.retry} />;
  return <Workspace {...props} initial={query.data} />;
}

function Workspace({ initial, id, onLoaded, onDeleted }: Props & { initial: StrategyDetail }) {
  const [detail, setDetail] = useState(initial);
  const saved = detail.strategy;
  const [draft, setDraft] = useState(() => draftOf(saved));
  const dirty = JSON.stringify(draft) !== JSON.stringify(draftOf(saved));
  const [version, setVersion] = useState(0);
  const [dialog, setDialog] = useState<'edit' | 'delete' | 'restore'>();
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');
  const editor = useRef<HTMLTextAreaElement>(null);
  const gutter = useRef<HTMLDivElement>(null);
  const history = useQuery(useCallback((signal: AbortSignal) => api.strategyBuild(id, version, signal),
    [id, version]), { enabled: !!version });
  const shown = version ? history.data : draft;
  const locked = !!version || !!busy;
  const diagnostics = version ? [] : saved.last_diagnostics;
  const markers = new Map<number, string>();
  for (const d of diagnostics) {
    if (d.line && (d.level === 'error' || d.level === 'warning') && markers.get(d.line) !== 'error') markers.set(d.line, d.level);
  }
  useEffect(() => onLoaded(draft.name, saved.market ?? 'cn_a'), [onLoaded, draft.name, saved.market]);

  async function persist(compile: boolean) {
    if (locked || dialog || (!dirty && !compile)) return;
    setBusy(compile ? 'compile' : 'save');
    setError('');
    try {
      const updated = compile ? await api.compileStrategy(id, draft) : await api.updateStrategy(id, draft);
      setDetail(updated);
      setDraft(draftOf(updated.strategy));
    } catch (cause) { setError(errorMessage(cause)); }
    finally { setBusy(''); }
  }

  useEffect(() => {
    function shortcut(e: KeyboardEvent) {
      if (!(e.metaKey || e.ctrlKey) || !['s', 'enter'].includes(e.key.toLowerCase())) return;
      e.preventDefault();
      if (!e.repeat) void persist(e.key === 'Enter');
    }
    window.addEventListener('keydown', shortcut);
    return () => window.removeEventListener('keydown', shortcut);
  });

  function restore() {
    if (!history.data) return;
    const { source_code, factor_slots, param_specs } = history.data;
    setDraft({ ...draft, source_code, factor_slots, param_specs });
    setVersion(0);
    setDialog(undefined);
  }

  function jump(line: number) {
    const el = editor.current;
    if (!el) return;
    const start = el.value.split('\n').slice(0, line - 1).reduce((n, s) => n + s.length + 1, 0);
    el.focus({ preventScroll: true });
    el.setSelectionRange(start, start);
    el.scrollTop = (line - 1) * parseFloat(getComputedStyle(el).lineHeight) - el.clientHeight / 3;
    el.scrollIntoView({ block: 'nearest' });
  }

  return <section className="view">
    <div className="toolbar">
      <div className="toolbar-actions">
        <button className="text-button" disabled={locked} title={draft.description} onClick={() => setDialog('edit')}>编辑信息</button>
        <select className="work-select" aria-label="构建快照" value={version} disabled={!!busy} onChange={e => setVersion(+e.target.value)}>
          <option value={0}>当前草稿</option>
          {detail.builds.map(b => <option key={b.id} value={b.id}>构建 v{b.build_seq} · {dateLabel(b.created_at)}</option>)}
        </select>
        {!!version && <button className="button" disabled={!shown} onClick={() => dirty ? setDialog('restore') : restore()}>恢复此版本至草稿</button>}
      </div>
      <div className="toolbar-actions">
        {dirty && <span className="muted">未保存修改</span>}
        <button className="button" disabled={locked || !dirty} onClick={() => persist(false)}>保存草稿</button>
        <button className="button primary" disabled={locked} onClick={() => persist(true)}>{busy === 'compile' ? '编译中' : '编译构建'}</button>
        <button className="text-button muted" disabled={!!busy || detail.run_count !== 0}
          onClick={() => { setError(''); setDialog('delete'); }}>删除策略</button>
      </div>
    </div>
    {!dialog && <ErrorText message={error} />}
    {!!version && <ErrorText message={history.error} retry={history.retry} />}
    {shown && <div className="work-layout">
      <div className="surface work-editor">
        <div ref={gutter} className="mono muted" aria-hidden="true">
          {shown.source_code.split('\n').map((_, i) => <div key={i} className={markers.get(i + 1)}>{i + 1}</div>)}
        </div>
        <textarea key={version} aria-label="Rust 源码" ref={editor} className="mono" wrap="off" spellCheck={false} readOnly={locked}
          value={shown.source_code} onChange={e => setDraft({ ...draft, source_code: e.target.value })}
          onScroll={e => { if (gutter.current) gutter.current.scrollTop = e.currentTarget.scrollTop; }}
          onKeyDown={e => {
            if (locked || e.key !== 'Tab' || e.shiftKey) return;
            e.preventDefault();
            const el = e.currentTarget;
            el.setRangeText('    ', el.selectionStart, el.selectionEnd, 'end');
            setDraft({ ...draft, source_code: el.value });
          }} />
      </div>
      <aside className="view work-contract">
        <fieldset className="surface factor-card view" disabled={locked}>
          <div className="label-row"><strong>因子槽位契约</strong>
            <button className="text-button" onClick={() => setDraft({ ...draft, factor_slots: [...draft.factor_slots,
              { slot: '', description: '', required: true }] })}>添加槽位</button></div>
          <span className="muted">策略内通过 ctx.factors("槽位名") 读取课题挂载因子</span>
          {shown.factor_slots.map((s, i) => {
            const change = (patch: Partial<typeof s>) => setDraft({ ...draft,
              factor_slots: draft.factor_slots.map((item, n) => n === i ? { ...item, ...patch } : item) });
            return <div key={i} className="work-fields">
              <input placeholder="槽位名" value={s.slot} onChange={e => change({ slot: e.target.value })} />
              <label className="check-label nowrap"><input type="checkbox" checked={s.required} onChange={e => change({ required: e.target.checked })} />必填</label>
              <button className="text-button muted" onClick={() => setDraft({ ...draft,
                factor_slots: draft.factor_slots.filter((_, n) => n !== i) })}>移除</button>
              <input placeholder="槽位说明" value={s.description} onChange={e => change({ description: e.target.value })} />
            </div>;
          })}
        </fieldset>
        <fieldset className="surface factor-card view" disabled={locked}>
          <div className="label-row"><strong>默认参数定义</strong>
            <button className="text-button" onClick={() => setDraft({ ...draft, param_specs: [...draft.param_specs,
              { key: '', default_value: '', description: '' }] })}>添加参数</button></div>
          {shown.param_specs.map((p, i) => {
            const change = (patch: Partial<typeof p>) => setDraft({ ...draft,
              param_specs: draft.param_specs.map((item, n) => n === i ? { ...item, ...patch } : item) });
            return <div key={i} className="work-fields">
              <input placeholder="参数名" value={p.key} onChange={e => change({ key: e.target.value })} />
              <input placeholder="默认值" value={p.default_value} onChange={e => change({ default_value: e.target.value })} />
              <button className="text-button muted" onClick={() => setDraft({ ...draft,
                param_specs: draft.param_specs.filter((_, n) => n !== i) })}>移除</button>
              <input placeholder="参数说明" value={p.description} onChange={e => change({ description: e.target.value })} />
            </div>;
          })}
        </fieldset>
        <details className="surface"><summary>SDK 核心接口速查</summary>
          <strong>Strategy</strong>
          {['init', 'on_before_trading', 'on_bar_open', 'on_bar_close', 'on_after_trading'].map(fn =>
            <div className="mono" key={fn}>{fn}(&amp;mut self, ctx)</div>)}
          <strong>StrategyContext / StrategyContextExt</strong>
          {['factors(slot)', 'factor(slot, sym)', 'bar(sym)', 'history(sym, n, AdjustMode::Forward)', 'positions()',
            'order_target_weight_bps(sym, bps, OrderType::Market)', 'order_target_qty(sym, qty, OrderType::Market)'].map(fn =>
            <div key={fn} className="mono">ctx.{fn}</div>)}
        </details>
      </aside>
    </div>}
    {!version && <Diagnostics detail={detail} diagnostics={diagnostics} jump={jump} />}
    {dialog === 'edit' && <Dialog title="编辑信息" onClose={() => setDialog(undefined)}>
      <form className="dialog-form" onSubmit={e => {
        e.preventDefault();
        const form = new FormData(e.currentTarget);
        const name = String(form.get('name')).trim();
        if (!validName(name)) return;
        setDraft({ ...draft, name, description: String(form.get('description')) });
        setDialog(undefined);
      }}>
        <div className="dialog-body form-stack">
          <label>策略名称<input name="name" required pattern=".*[^0-9\s].*" title="名称不能为空或纯数字" defaultValue={draft.name} /></label>
          <label>简要说明<textarea name="description" defaultValue={draft.description} /></label>
        </div>
        <footer className="dialog-footer"><button className="button primary">应用至草稿</button></footer>
      </form>
    </Dialog>}
    {dialog && dialog !== 'edit' && <Dialog busy={!!busy} title={dialog === 'delete' ? '删除策略「' + saved.name + '」？' : '覆盖未保存的草稿？'}
      onClose={() => setDialog(undefined)}>
      <ErrorText message={error} />
      <footer className="dialog-footer"><button className="button" disabled={!!busy} onClick={() => setDialog(undefined)}>取消</button>
        {dialog === 'restore' ? <button className="button primary" onClick={restore}>确认恢复</button>
          : <button disabled={!!busy} className="button danger" onClick={async () => {
            setBusy('delete');
            try { await api.deleteStrategy(id); onDeleted(); }
            catch (cause) { setError(errorMessage(cause)); setBusy(''); }
          }}>确认删除</button>}
      </footer>
    </Dialog>}
  </section>;
}

function Diagnostics({ detail, diagnostics, jump }: {
  detail: StrategyDetail; diagnostics: CompilerDiagnostic[]; jump: (line: number) => void;
}) {
  const { strategy, latest_build: b } = detail;
  const list = (items: CompilerDiagnostic[]) => items.map((d, i) =>
    <button key={i} className={'text-button work-diagnostic ' + (d.level === 'error' ? 'red' : 'amber')}
      onClick={() => d.line && jump(d.line)}>{d.line ? '第 ' + d.line + ' 行：' : ''}{d.message}</button>);
  const warnings = diagnostics.filter(d => d.level === 'warning');
  if (strategy.last_compile_status === 'failed') return <div className="surface factor-card log-panel">
    {list(diagnostics)}<pre className="mono">{strategy.last_compile_output}</pre>
  </div>;
  if (!b || strategy.last_compile_status !== 'succeeded') return null;
  return <div className="surface factor-card">
    <div className="toolbar-actions">最新构建 v{b.build_seq}<span>{b.meta_name} ({b.meta_version})</span>
      <span className="mono muted">{b.compile_duration_ms}ms · SHA-256 {b.source_sha256.slice(0, 12)}</span></div>
    {!!warnings.length && <details><summary>编译警告 ({warnings.length})</summary>{list(warnings)}</details>}
  </div>;
}
