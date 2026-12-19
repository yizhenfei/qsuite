import { useCallback, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { FactorSetFilterSpec, StudyRecord, StudySeedRunRecord } from '../api/types';
import { Dialog, Empty, ErrorText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { formatFactorSetLineage, formatFactorSetRules, summarizeCycleMix } from './combine';
import FactorDrawer, { metric, percent } from './FactorDrawer';
import NewFactorSetModal from './NewFactorSetModal';
import { MemberTable, SetTable } from './FactorSetTables';

interface Props {
  study: StudyRecord;
  evaluatedExprCount: number;
  acceptedExprCount: number;
  pendingSyncCount: number;
  canManageSets: boolean;
  canAcceptSets: boolean;
  canSync: boolean;
  syncBusy: boolean;
  activeSyncRun?: StudySeedRunRecord;
  onStartSync: () => void;
  canCombine: boolean;
  notify: Notify;
  onMutated: () => void;
  onStartCombine: (id: number) => void;
}

type Draft = { parentSetId?: number; initialSpec?: FactorSetFilterSpec };

export default function FactorSetsView(props: Props) {
  const {
    study, evaluatedExprCount, acceptedExprCount, pendingSyncCount,
    canManageSets, canSync, syncBusy, activeSyncRun, onStartSync,
    canCombine, notify, onStartCombine,
  } = props;
  const query = useQuery(useCallback((signal: AbortSignal) => api.studyFactorSets(study.id, signal), [study.id]));
  const [filter, setFilter] = useState('all');
  const [creating, setCreating] = useState<Draft>();
  const [opened, setOpened] = useState<number>();
  const sets = query.data ?? [];
  const hasLegacySeedSets = sets.some(s => s.source_kind === 'seed_import');
  const filters: Record<string, string> = {
    all: '全部',
    derived: '筛选派生',
    model_prune: '模型剪枝',
    ...(hasLegacySeedSets ? { seed_import: '历史导入' } : {}),
  };
  const activeFilter = filter in filters ? filter : 'all';
  const group = (key: string) => key === 'all' ? sets : sets.filter(s => s.source_kind === key);

  function refresh() {
    query.retry();
    props.onMutated();
  }

  const syncProgressText = activeSyncRun
    ? activeSyncRun.candidates_total > 0
      ? `正在同步全局因子 (${Math.min(activeSyncRun.evaluated_count, activeSyncRun.candidates_total)}/${activeSyncRun.candidates_total})…`
      : '正在同步全局因子…'
    : undefined;
  const syncLabel = syncBusy ? '启动中…' : pendingSyncCount > 0 ? `同步全局因子 (+${pendingSyncCount})` : '同步全局因子';
  const highlightSync = evaluatedExprCount === 0 && pendingSyncCount > 0;

  return <section className="view combine-view" aria-label="因子集">
    <div className="toolbar">
      <div className="filter-list">{Object.entries(filters).map(([key, label]) =>
        <button key={key} aria-pressed={activeFilter === key} className={activeFilter === key ? 'filter selected' : 'filter'}
          onClick={() => setFilter(key)}>{label}<span className="mono muted">{group(key).length}</span></button>)}</div>
      <div className="toolbar-actions">
        <span className="muted">
          已评测原料池 <span className="mono">{evaluatedExprCount}</span> 项
          {acceptedExprCount > 0 && <> · 已采纳 <span className="mono">{acceptedExprCount}</span></>}
        </span>
        {syncProgressText ? (
          <span className="muted mono" aria-live="polite">{syncProgressText}</span>
        ) : canSync && (
          <button
            type="button"
            className={highlightSync ? 'button primary' : 'button'}
            disabled={syncBusy}
            onClick={onStartSync}
          >
            {syncLabel}
          </button>
        )}
        {canManageSets && (
          <button
            type="button"
            className={highlightSync ? 'button' : 'button primary'}
            disabled={evaluatedExprCount === 0 && sets.length === 0}
            title={evaluatedExprCount === 0 && sets.length === 0 ? '请先同步全局因子或完成因子挖掘评测' : undefined}
            onClick={() => setCreating({})}
          >
            新建 / 派生因子集
          </button>
        )}
      </div>
    </div>
    <ErrorText message={query.error} retry={query.retry} />
    {query.loading ? <Empty>正在加载因子集…</Empty> : sets.length ? <SetTable key={activeFilter} sets={group(activeFilter)} onOpen={setOpened}
      actions={s => <>
        {canCombine && s.factor_count >= 2 && <button className="text-button blue" onClick={() => onStartCombine(s.id)}>发起合成 →</button>}{' '}
        {canManageSets && <button className="button" onClick={() => setCreating({ parentSetId: s.id })}>以此派生</button>}
        {!canManageSets && !canCombine && '—'}
      </>} /> : !query.error && (
      <Empty>
        {syncProgressText ? syncProgressText
          : evaluatedExprCount === 0 && canSync
            ? <>课题尚无已评测公式因子，请先点击右上角「{syncLabel}」将全局代表库增量评测入池后再筛选因子集。</>
            : '暂无因子集，点击右上角「新建 / 派生因子集」可按指标与正交相关性秒级筛选特征集合。'}
      </Empty>
    )}
    {opened != null && <FactorSetDrawer {...props} id={opened} onMutated={refresh} onClose={() => setOpened(undefined)}
      onCreate={draft => { setOpened(undefined); setCreating(draft); }}
      onStartCombine={id => { setOpened(undefined); onStartCombine(id); }} />}
    {creating && canManageSets && <NewFactorSetModal {...creating} study={study} sets={sets}
      evaluatedExprCount={evaluatedExprCount} acceptedExprCount={acceptedExprCount}
      canCombine={canCombine} onClose={() => setCreating(undefined)} onSaved={(detail, start) => {
        setCreating(undefined);
        setFilter('all');
        notify(`已保存因子集「${detail.name}」`, 'green');
        refresh();
        if (start) onStartCombine(detail.id);
      }} />}
  </section>;
}

function FactorSetDrawer({ study, id, canManageSets, canAcceptSets, canCombine, notify, onClose, onCreate, onStartCombine, onMutated }: Props & {
  id: number; onClose: () => void; onCreate: (draft: Draft) => void;
}) {
  const query = useQuery(useCallback((signal: AbortSignal) => api.studyFactorSet(study.id, id, signal), [study.id, id]));
  const [factor, setFactor] = useState<number>();
  const [action, setAction] = useState<'edit' | 'delete'>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const detail = query.data;
  const rules = detail ? formatFactorSetRules(detail.spec) : [];

  async function acceptMembers() {
    if (busy) return;
    setBusy(true);
    setError(undefined);
    try {
      const { accepted_count } = await api.acceptStudyFactorSet(study.id, id);
      notify(
        accepted_count > 0
          ? `已将因子集内 ${accepted_count} 个因子设为已采纳`
          : '该因子集内成员均已是已采纳状态',
        accepted_count > 0 ? 'green' : 'muted',
      );
      onMutated();
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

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
      {!action && <ErrorText message={error} />}
      {query.loading && <Empty>正在加载因子集…</Empty>}
      {detail && <>
        <div className="toolbar-actions">
          {canCombine && detail.factor_count >= 2 && <button className="button primary" disabled={busy}
            onClick={() => onStartCombine(id)}>用此因子集发起合成</button>}
          {canManageSets && <>
            <button className="button" disabled={busy} onClick={() => onCreate({ parentSetId: id })}>以此为基底派生新集</button>
            {detail.source_kind === 'derived' && <button className="button" disabled={busy}
              onClick={() => onCreate({ initialSpec: detail.spec })}>按原规则重算派生</button>}
            {canAcceptSets && <button className="button" disabled={busy} onClick={() => void acceptMembers()}
              title="将集合内已评测因子批量晋升为已采纳，作为后续 LLM 挖掘的相关性排斥基准">批量设为已采纳</button>}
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
