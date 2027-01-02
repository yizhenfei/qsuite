import { useCallback, useEffect, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { FactorSetFilterSpec, StudyFactorSetDetail, StudyFactorSetRecord, StudyRecord, StudySeedRunRecord } from '../api/types';
import { Dialog, Empty, ErrorText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';
import { formatFactorSetLineage, formatFactorSetRules, summarizeCycleMix } from './combine';
import FactorDrawer, { metric, percent } from './FactorDrawer';
import { Cne5Status } from './Cne5Screening';
import { supportsCne5 } from './cne5Filters';
import NewFactorSetModal from './NewFactorSetModal';
import { FactorSetBuildProgress, MemberTable, SetTable } from './FactorSetTables';
import RollingFactorSetPanel from './RollingFactorSetPanel';
import { isRollingFactorSet } from './rollingFactorSet';

const isBuildingSet = (s: Pick<StudyFactorSetRecord, 'status'>) => s.status === 'queued' || s.status === 'running';
const listPollInterval = (rows: StudyFactorSetRecord[]) => rows.some(isBuildingSet) ? 2000 : undefined;
const detailPollInterval = (detail: StudyFactorSetDetail) => isBuildingSet(detail) ? 2000 : undefined;

interface Props {
  study: StudyRecord;
  evaluatedExprCount: number;
  acceptedExprCount: number;
  pendingSyncCount: number;
  canManageSets: boolean;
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
    canCombine, notify, onMutated, onStartCombine,
  } = props;
  const query = useQuery(
    useCallback((signal: AbortSignal) => api.studyFactorSets(study.id, signal), [study.id]),
    { interval: listPollInterval },
  );
  const [filter, setFilter] = useState('all');
  const [creating, setCreating] = useState<Draft>();
  const [opened, setOpened] = useState<number>();
  const [rowBusy, setRowBusy] = useState<number>();
  const [rowError, setRowError] = useState<string>();
  const linkedTaskId = Number(new URLSearchParams(location.search).get('task')) || undefined;
  const handledLinkedTask = useRef<number>();
  const previousBuilding = useRef<Set<number>>(new Set());
  const sets = query.data ?? [];
  const readySets = sets.filter(s => s.status === 'ready');
  const hasLegacySeedSets = sets.some(s => s.source_kind === 'seed_import');
  const filters: Record<string, string> = {
    all: '全部',
    derived: '筛选派生',
    model_prune: '模型剪枝',
    ...(hasLegacySeedSets ? { seed_import: '历史导入' } : {}),
  };
  const activeFilter = filter in filters ? filter : 'all';
  const group = (key: string) => key === 'all' ? sets : sets.filter(s => s.source_kind === key);

  useEffect(() => {
    if (!query.data) return;
    let changed = false;
    for (const s of query.data) {
      if (!previousBuilding.current.has(s.id) || isBuildingSet(s)) continue;
      changed = true;
      if (s.status === 'ready') {
        notify(`因子集「${s.name}」构建完成（入选 ${s.factor_count} 项）`, 'green');
      } else if (s.status === 'failed') {
        notify(`因子集「${s.name}」构建失败`, 'red');
      }
    }
    previousBuilding.current = new Set(query.data.filter(isBuildingSet).map(s => s.id));
    if (changed) onMutated();
  }, [query.data, notify, onMutated]);

  useEffect(() => {
    if (!linkedTaskId || handledLinkedTask.current === linkedTaskId || !query.data) return;
    const matched = query.data.find(s => s.build_task_id === linkedTaskId);
    if (matched) {
      handledLinkedTask.current = linkedTaskId;
      setOpened(matched.id);
      return;
    }
    handledLinkedTask.current = linkedTaskId;
    const controller = new AbortController();
    api.task(linkedTaskId, controller.signal)
      .then((task) => {
        if (controller.signal.aborted || !task.detail_route) return;
        const m = task.detail_route.match(/\/factor-sets\/(\d+)$/);
        if (m) setOpened(Number(m[1]));
      })
      .catch(() => {});
    return () => controller.abort();
  }, [linkedTaskId, query.data]);

  function refresh() {
    query.retry();
    onMutated();
  }

  async function cancelBuild(setId: number) {
    if (rowBusy != null) return;
    setRowBusy(setId);
    setRowError(undefined);
    try {
      const updated = await api.cancelStudyFactorSet(study.id, setId);
      previousBuilding.current.delete(setId);
      query.update(rows => rows.map(r => r.id === setId ? updated : r));
      notify(`已取消因子集「${updated.name}」构建`, 'muted');
    } catch (cause) {
      setRowError(errorMessage(cause));
    } finally {
      setRowBusy(undefined);
    }
  }

  async function retryBuild(setId: number) {
    if (rowBusy != null) return;
    setRowBusy(setId);
    setRowError(undefined);
    try {
      const updated = await api.retryStudyFactorSet(study.id, setId);
      previousBuilding.current.add(setId);
      query.update(rows => rows.map(r => r.id === setId ? updated : r));
      notify(`已重新提交因子集「${updated.name}」构建`, 'green');
    } catch (cause) {
      setRowError(errorMessage(cause));
    } finally {
      setRowBusy(undefined);
    }
  }

  async function removeUnbuiltSet(setId: number, name: string) {
    if (rowBusy != null || !confirm(`确认删除因子集「${name}」？`)) return;
    setRowBusy(setId);
    setRowError(undefined);
    try {
      await api.deleteStudyFactorSet(study.id, setId);
      query.update(rows => rows.filter(r => r.id !== setId));
      notify(`已删除因子集「${name}」`, 'green');
      onMutated();
    } catch (cause) {
      setRowError(errorMessage(cause));
    } finally {
      setRowBusy(undefined);
    }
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
            disabled={evaluatedExprCount === 0 && readySets.length === 0}
            title={evaluatedExprCount === 0 && readySets.length === 0 ? '请先同步全局因子或完成因子挖掘评测' : undefined}
            onClick={() => setCreating({})}
          >
            新建 / 派生因子集
          </button>
        )}
      </div>
    </div>
    <ErrorText message={query.error} retry={query.retry} />
    <ErrorText message={rowError} />
    {query.loading ? <Empty>正在加载因子集…</Empty> : sets.length ? <SetTable key={activeFilter} sets={group(activeFilter)}
      highlightTaskId={linkedTaskId}
      onOpen={setOpened}
      actions={s => {
        if (isBuildingSet(s)) {
          return canManageSets
            ? <button className="text-button red" disabled={rowBusy === s.id} onClick={() => void cancelBuild(s.id)}>取消</button>
            : '—';
        }
        if (s.status === 'failed' || s.status === 'cancelled') {
          return canManageSets ? <>
            <button className="button" disabled={rowBusy === s.id} onClick={() => void retryBuild(s.id)}>重试</button>{' '}
            <button className="text-button red" disabled={rowBusy === s.id} onClick={() => void removeUnbuiltSet(s.id, s.name)}>删除</button>
          </> : '—';
        }
        return <>
          {canCombine && s.factor_count >= 2 && <button className="text-button blue" onClick={() => onStartCombine(s.id)}>发起合成 →</button>}{' '}
          {canManageSets && <button className="button" onClick={() => setCreating({ parentSetId: s.id })}>以此派生</button>}
          {!canManageSets && !canCombine && '—'}
        </>;
      }} /> : !query.error && (
      <Empty>
        {syncProgressText ? syncProgressText
          : evaluatedExprCount === 0 && canSync
            ? <>课题尚无已评测公式因子，请先点击右上角「{syncLabel}」将全局代表库增量评测入池后再筛选因子集。</>
            : '暂无因子集，点击右上角「新建 / 派生因子集」可按指标秒级筛选，或提交大规模正交建集任务。'}
      </Empty>
    )}
    {opened != null && <FactorSetDrawer {...props} id={opened} onMutated={refresh} onClose={() => setOpened(undefined)}
      onCreate={draft => { setOpened(undefined); setCreating(draft); }}
      onStartCombine={id => { setOpened(undefined); onStartCombine(id); }} />}
    {creating && canManageSets && <NewFactorSetModal {...creating} study={study} sets={readySets}
      existingNames={sets.map(s => s.name)}
      evaluatedExprCount={evaluatedExprCount} acceptedExprCount={acceptedExprCount}
      canCombine={canCombine} onClose={() => setCreating(undefined)} onSaved={(detail, start) => {
        setCreating(undefined);
        setFilter('all');
        if (isBuildingSet(detail)) {
          previousBuilding.current.add(detail.id);
          notify(`已提交建集任务「${detail.name}」`, 'green');
        } else {
          notify(`已保存因子集「${detail.name}」`, 'green');
        }
        refresh();
        if (start) onStartCombine(detail.id);
      }} />}
  </section>;
}

function FactorSetDrawer({ study, id, canManageSets, canCombine, notify, onClose, onCreate, onStartCombine, onMutated }: Props & {
  id: number; onClose: () => void; onCreate: (draft: Draft) => void;
}) {
  const query = useQuery(
    useCallback((signal: AbortSignal) => api.studyFactorSet(study.id, id, signal), [study.id, id]),
    { interval: detailPollInterval },
  );
  const [factor, setFactor] = useState<number>();
  const [action, setAction] = useState<'edit' | 'delete'>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const detail = query.data;
  const isReady = detail?.status === 'ready';
  const isBuilding = detail != null && isBuildingSet(detail);
  const isRolling = detail != null && isRollingFactorSet(detail);
  const hasSlices = (detail?.slices?.length ?? 0) > 0;
  const rules = detail ? formatFactorSetRules(detail.spec) : [];
  const showCne5 = supportsCne5(study) && !!detail?.cne5_coverage;
  const wasBuilding = useRef(false);

  useEffect(() => {
    if (!detail) return;
    if (wasBuilding.current && !isBuildingSet(detail)) {
      onMutated();
    }
    wasBuilding.current = isBuildingSet(detail);
  }, [detail, onMutated]);

  async function cancelOrRetry(mode: 'cancel' | 'retry') {
    if (busy) return;
    setBusy(true);
    setError(undefined);
    try {
      const updated = mode === 'cancel'
        ? await api.cancelStudyFactorSet(study.id, id)
        : await api.retryStudyFactorSet(study.id, id);
      wasBuilding.current = isBuildingSet(updated);
      query.update(() => updated);
      notify(mode === 'cancel' ? '已取消正交建集任务' : '已重新提交正交建集任务', mode === 'cancel' ? 'muted' : 'green');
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

  return <Dialog drawer wide={isRolling || showCne5} title={<span className="wrap-anywhere">因子集 #{id} {detail?.name}</span>} busy={busy} onClose={onClose}>
    <div className="drawer-body factor-drawer">
      <ErrorText message={query.error} retry={query.retry} />
      {!action && <ErrorText message={error} />}
      {query.loading && <Empty>正在加载因子集…</Empty>}
      {detail && <>
        <div className="toolbar-actions">
          {isReady && canCombine && detail.factor_count >= 2 && <button className="button primary" disabled={busy}
            onClick={() => onStartCombine(id)}>用此因子集发起合成</button>}
          {canManageSets && <>
            {isBuilding && <button className="button danger" disabled={busy} onClick={() => void cancelOrRetry('cancel')}>取消构建</button>}
            {(detail.status === 'failed' || detail.status === 'cancelled') && (
              <button className="button primary" disabled={busy} onClick={() => void cancelOrRetry('retry')}>重试构建</button>
            )}
            {isReady && <button className="button" disabled={busy} onClick={() => onCreate({ parentSetId: id })}>以此为基底派生新集</button>}
            {detail.source_kind === 'derived' && <button className="button" disabled={busy}
              onClick={() => onCreate({ initialSpec: detail.spec })}>按原规则重算派生</button>}
            <button className="button" disabled={busy} onClick={() => { setError(undefined); setAction('edit'); }}>编辑信息</button>
            <button className="text-button red" disabled={busy} onClick={() => { setError(undefined); setAction('delete'); }}>删除</button>
          </>}
        </div>
        {!isReady && <div className="surface factor-card"><FactorSetBuildProgress set={detail} /></div>}
        {action && canManageSets ? <form className="form-stack surface factor-card" onSubmit={submit}>
          {action === 'edit' ? <div className="field-grid two">
            <label>因子集名称<input name="name" required defaultValue={detail.name} /></label>
            <label>说明备注<input name="description" defaultValue={detail.description ?? ''} /></label>
          </div> : <p className="wrap-anywhere">确定删除因子集「{detail.name}」{isBuilding ? '（将同时取消正在执行的构建任务）' : ''}？</p>}
          <ErrorText message={error} />
          <div className="toolbar-actions">
            <button type="button" className="button" disabled={busy} onClick={() => setAction(undefined)}>取消</button>
            <button type="submit" className={action === 'edit' ? 'button primary' : 'button danger'} disabled={busy}>{action === 'edit' ? '保存' : '确认删除'}</button>
          </div>
        </form> : detail.description && <p className="factor-description muted">{detail.description}</p>}
        {isReady && isRolling && hasSlices ? (
          <RollingFactorSetPanel study={study} detail={detail} onOpenFactor={setFactor} />
        ) : <>
          <dl className="factor-grid">
            <div className="surface factor-card"><dt className="muted">来源谱系</dt><dd>{formatFactorSetLineage(detail)}</dd></div>
            <div className="surface factor-card"><dt className="muted">包含因子</dt><dd>{isReady ? `${detail.factor_count} 项` : '待构建完成'}</dd></div>
            <div className="surface factor-card"><dt className="muted">均值 IR / Fitness</dt><dd>{metric(detail.mean_ir)} / {metric(detail.mean_fitness)}</dd></div>
            <div className="surface factor-card"><dt className="muted">均值双边换手 / 自相关</dt>
              <dd>{percent(detail.mean_turnover)} / {metric(detail.mean_autocorr)}</dd>
              <dd className="muted mono">{isReady ? summarizeCycleMix(detail.items) : '—'}</dd></div>
          </dl>
          {!!rules.length && <section className="surface factor-card"><h3>筛选与正交规则</h3>
            <div className="toolbar-actions">{rules.map(rule => <span key={rule}>{rule}</span>)}</div></section>}
          {isReady
            ? <>
              {showCne5 && <Cne5Status coverage={detail.cne5_coverage} summary={detail.cne5_summary}
                selected={detail.factor_count} />}
              <MemberTable items={detail.items} onOpen={setFactor} showCne5={showCne5} />
            </>
            : <Empty>{isBuilding
                ? (isRolling ? '正在后台按时间窗口执行滚动筛选与正交去重，完成后自动展示各分片明细…' : '正在后台执行截面秩相关正交去重，完成后自动展示入选因子明细…')
                : '当前因子集尚未完成构建，点击上方「重试构建」可重新执行。'}</Empty>}
        </>}
      </>}
    </div>
    {factor != null && <FactorDrawer study={study} studyId={detail?.unattached_ids?.includes(factor) ? undefined : study.id}
      market={study.market} id={factor} canEditStatus={false} notify={notify}
      onClose={() => setFactor(undefined)} onNavigate={setFactor} onUpdated={() => { query.retry(); onMutated(); }} />}
  </Dialog>;
}
