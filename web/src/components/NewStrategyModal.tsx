import { useState } from 'react';
import { api } from '../api/client';
import { Dialog, ErrorText, errorMessage, useQuery } from './ui';

export function validName(value: string) {
  return !!value.trim() && !/^\d+$/.test(value.trim());
}

export default function NewStrategyModal({ onClose, onCreated }: { onClose: () => void; onCreated: (id: number) => void }) {
  const templates = useQuery(api.strategyTemplates);
  const [selectedKey, setSelectedKey] = useState<string>();
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const selected = templates.data?.find(t => t.key === selectedKey)
    ?? templates.data?.find(t => t.is_default)
    ?? templates.data?.[0];
  return <Dialog wide title="新建策略" busy={busy} onClose={onClose}>
    <form className="dialog-form" onSubmit={async e => {
      e.preventDefault();
      if (!selected || busy || !validName(name)) return;
      setBusy(true);
      try {
        const result = await api.createStrategy({ name: name.trim(), description, template_key: selected.key });
        onCreated(result.strategy.id);
      } catch (cause) { setBusy(false); setError(errorMessage(cause)); }
    }}>
      <div className="dialog-body form-stack">
        <ErrorText message={templates.error} retry={templates.retry} />
        <div className="field-grid three">{templates.data?.map(t =>
          <button className="study-template button" type="button" key={t.key} aria-pressed={selected?.key === t.key}
            title={t.description} onClick={() => setSelectedKey(t.key)}>
            <strong>{t.name}</strong>
            <div className="muted">{t.description}</div>
          </button>)}</div>
        {selected && <div className="muted">槽位 {selected.factor_slots.map(f => f.slot).join('、') || '无'} · 默认参数 {
          selected.param_specs.map(p => p.key + '=' + p.default_value).join('、') || '无'}</div>}
        <label>策略名称<input required value={name} onChange={e => setName(e.target.value)} /></label>
        {name && !validName(name) && <ErrorText message="名称不能为空或纯数字" />}
        <label>简要说明<textarea value={description} onChange={e => setDescription(e.target.value)} /></label>
        <ErrorText message={error} />
      </div>
      <footer className="dialog-footer">
        <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
        <button type="submit" className="button primary" disabled={!selected || busy || !validName(name)}>
          {busy ? '创建中…' : '创建策略'}
        </button>
      </footer>
    </form>
  </Dialog>;
}
