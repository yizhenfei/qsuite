import { useCallback, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { FactorSetFilterSpec, StudyRecord } from '../api/types';
import { Dialog, Empty, ErrorText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { formatFactorSetLineage, formatFactorSetRules, summarizeCycleMix } from './combine';
import FactorDrawer, { metric, percent } from './FactorDrawer';
import NewFactorSetModal from './NewFactorSetModal';
import { MemberTable, SetTable } from './FactorSetTables';

interface Props {
  study: StudyRecord;
  acceptedExprCount: number;
  canManageSets: boolean;
  canCombine: boolean;
  notify: Notify;
  onMutated: () => void;
  onStartCombine: (id: number) => void;
}

type Draft = { parentSetId?: number; initialSpec?: FactorSetFilterSpec };
const filters = { all: '全部', seed_import: '因子导入', derived: '筛选派生', model_prune: '模型剪枝' };

export default function FactorSetsView(props: Props) {
  const { study, acceptedExprCount, canManageSets, canCombine, notify, onStartCombine } = props;
  const query = useQuery(useCallback((signal: AbortSignal) => api.studyFactorSets(study.id, signal), [study.id]));
  const [filter, setFilter] = useState('all');
  const [creating, setCreating] = useState<Draft>();
  const [opened, setOpened] = useState<number>();
  const sets = query.data ?? [];
  const group = (key: string) => key === 'all' ? sets : sets.filter(s => s.source_kind === key);
  function refresh() {
    query.retry();
    props.onMutated();
  }
  return <section className="view combine-view" aria-label="因子集">
    <div className="toolbar">
      <div className="filter-list">{Object.entries(filters).map(([key, label]) =>
        <button key={key} aria-pressed={filter === key} className={filter === key ? 'filter selected' : 'filter'}
          onClick={() => setFilter(key)}>{label}<span className="mono muted">{group(key).length}</span></button>)}</div>
      <div className="toolbar-actions">
        <span className="muted">已采纳原料池 <span className="mono">{acceptedExprCount}</span> 项</span>
        {canManageSets && <button className="button primary" onClick={() => setCreating({})}>新建 / 派生因子集</button>}
      </div>
    </div>
    <ErrorText message={query.error} retry={query.retry} />
    {query.loading ? <Empty>正在加载因子集…</Empty> : sets.length ? <SetTable key={filter} sets={group(filter)} onOpen={setOpened}
      actions={s => <>
        {canCombine && s.factor_count >= 2 && <button className="text-button blue" onClick={() => onStartCombine(s.id)}>发起合成 →</button>}{' '}
        {canManageSets && <button className="button" onClick={() => setCreating({ parentSetId: s.id })}>以此派生</button>}
        {!canManageSets && !canCombine && '—'}
      </>} /> : !query.error && <Empty>暂无因子集</Empty>}
    {opened != null && <FactorSetDrawer {...props} id={opened} onMutated={refresh} onClose={() => setOpened(undefined)}
      onCreate={draft => { setOpened(undefined); setCreating(draft); }}
      onStartCombine={id => { setOpened(undefined); onStartCombine(id); }} />}
    {creating && canManageSets && <NewFactorSetModal {...creating} study={study} sets={sets} acceptedExprCount={acceptedExprCount}
      canCombine={canCombine} onClose={() => setCreating(undefined)} onSaved={(detail, start) => {
        setCreating(undefined);
        setFilter('all');
        notify(`已保存因子集「${detail.name}」`, 'green');
        refresh();
        if (start) onStartCombine(detail.id);
      }} />}
  </section>;
}

function FactorSetDrawer({ study, id, canManageSets, canCombine, notify, onClose, onCreate, onStartCombine, onMutated }: Props & {
  id: number; onClose: () => void; onCreate: (draft: Draft) => void;
}) {
  const query = useQuery(useCallback((signal: AbortSignal) => api.studyFactorSet(study.id, id, signal), [study.id, id]));
  const [factor, setFactor] = useState<number>();
  const [action, setAction] = useState<'edit' | 'delete'>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const detail = query.data;
  const rules = detail ? formatFactorSetRules(detail.spec) : [];

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (busy || !action) return;
    const data = new FormData(event.currentTarget);
    setBusy(true);
    setError(undefined);
    try {
      if (action === 'delete') {
        const result = await api.deleteStudyFactorSet(study.id, id);
        if (!result.deleted) throw new Error('未能删除因子集');
        notify('已删除因子集', 'green');
        onClose();
      } else {
        const name = String(data.get('name')).trim();
        if (!name) throw new Error('请输入因子集名称');
        const updated = await api.updateStudyFactorSet(study.id, id, {
          name, description: String(data.get('description')).trim(),
        });
        query.update(() => updated);
        setAction(undefined);
        notify('已更新因子集信息', 'green');
      }
      onMutated();
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return <Dialog drawer title={<span className="wrap-anywhere">因子集 #{id} {detail?.name}</span>} busy={busy} onClose={onClose}>
    <div className="drawer-body factor-drawer">
      <ErrorText message={query.error} retry={query.retry} />
      {query.loading && <Empty>正在加载因子集…</Empty>}
      {detail && <>
        <div className="toolbar-actions">
          {canCombine && detail.factor_count >= 2 && <button className="button primary" disabled={busy}
            onClick={() => onStartCombine(id)}>用此因子集发起合成</button>}
          {canManageSets && <>
            <button className="button" disabled={busy} onClick={() => onCreate({ parentSetId: id })}>以此为基底派生新集</button>
            {detail.source_kind === 'derived' && <button className="button" disabled={busy}
              onClick={() => onCreate({ initialSpec: detail.spec })}>按原规则重算派生</button>}
            <button className="button" disabled={busy} onClick={() => { setError(undefined); setAction('edit'); }}>编辑信息</button>
            <button className="text-button red" disabled={busy} onClick={() => { setError(undefined); setAction('delete'); }}>删除</button>
          </>}
        </div>
        {action && canManageSets ? <form className="form-stack surface factor-card" onSubmit={submit}>
          {action === 'edit' ? <div className="field-grid two">
            <label>因子集名称<input name="name" required defaultValue={detail.name} /></label>
            <label>说明备注<input name="description" defaultValue={detail.description ?? ''} /></label>
          </div> : <p className="wrap-anywhere">确定删除因子集「{detail.name}」？</p>}
          <ErrorText message={error} />
          <div className="toolbar-actions">
            <button type="button" className="button" disabled={busy} onClick={() => setAction(undefined)}>取消</button>
            <button type="submit" className={action === 'edit' ? 'button primary' : 'button danger'} disabled={busy}>{action === 'edit' ? '保存' : '确认删除'}</button>
          </div>
        </form> : detail.description && <p className="factor-description muted">{detail.description}</p>}
        <dl className="factor-grid">
          <div className="surface factor-card"><dt className="muted">来源谱系</dt><dd>{formatFactorSetLineage(detail)}</dd></div>
          <div className="surface factor-card"><dt className="muted">包含因子</dt><dd>{detail.factor_count} 项</dd></div>
          <div className="surface factor-card"><dt className="muted">均值 IR / Fitness</dt><dd>{metric(detail.mean_ir)} / {metric(detail.mean_fitness)}</dd></div>
          <div className="surface factor-card"><dt className="muted">均值双边换手 / 自相关</dt>
            <dd>{percent(detail.mean_turnover)} / {metric(detail.mean_autocorr)}</dd>
            <dd className="muted mono">{summarizeCycleMix(detail.items)}</dd></div>
        </dl>
        {!!rules.length && <section className="surface factor-card"><h3>筛选与正交规则</h3>
          <div className="toolbar-actions">{rules.map(rule => <span key={rule}>{rule}</span>)}</div></section>}
        <MemberTable items={detail.items} onOpen={setFactor} />
      </>}
    </div>
    {factor != null && <FactorDrawer studyId={study.id} id={factor} canEditStatus={false} notify={notify}
      onClose={() => setFactor(undefined)} onNavigate={setFactor} onUpdated={() => { query.retry(); onMutated(); }} />}
  </Dialog>;
}
