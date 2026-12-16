import { useState, type FormEvent } from 'react';
import { api } from '../api/client';
import { FactorImportFields, factorImportDraft, parseFactorImport, type FactorImportDraft } from './FactorImportFields';
import { ErrorText, errorMessage, useQuery, type Notify } from './ui';

export default function FactorImportSettingsCard({ notify }: { notify: Notify }) {
  const query = useQuery(api.factorImportSettings);
  const [draft, setDraft] = useState<FactorImportDraft>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const current = factorImportDraft(query.data?.current);
  const fields = draft ?? current;
  const dirty = (Object.keys(current) as (keyof FactorImportDraft)[]).some(key => fields[key] !== current[key]);

  function edit(next: FactorImportDraft) {
    setDraft(next);
    setError(undefined);
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!dirty || busy) return;
    try {
      const input = parseFactorImport(fields);
      setBusy(true);
      const saved = await api.updateFactorImportSettings(input);
      query.update(() => saved);
      setDraft(undefined);
      setError(undefined);
      notify('因子导入默认配置已保存');
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="surface settings-card form-stack" onSubmit={save}>
      <div className="panel-heading">
        <h2>因子导入默认阈值</h2>
        <span className="muted">新建因子导入任务时自动预填（出厂默认采用 WorldQuant 标准）</span>
      </div>
      <ErrorText message={query.error} retry={query.retry} />
      {query.loading && <span className="muted">正在加载因子导入默认配置…</span>}
      {query.data && <>
        <FactorImportFields fields={fields} onChange={edit} busy={busy} />
        <ErrorText message={error} />
        <div className="settings-actions">
          <button type="button" className="button muted" disabled={busy}
            onClick={() => edit(factorImportDraft(query.data?.defaults))}>填入默认值</button>
          <button type="submit" className="button primary" disabled={!dirty || busy}>
            {busy ? '保存中…' : '保存配置'}
          </button>
        </div>
      </>}
    </form>
  );
}
