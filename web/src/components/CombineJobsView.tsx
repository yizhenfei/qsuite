import { useCallback, useEffect, useRef, useState } from 'react';
import { ModelScopeSummary } from './ScopeFields';
import type { ReactNode } from 'react';
import { api } from '../api/client';
import type { GruMiningRunRecord, StudyCombineRunRecord as Run } from '../api/types';
import type { JobTab } from '../routes';
import { AppLink } from './AppLink';
import { statuses } from './taskLabels';
import { Dialog, Empty, ErrorText, dateLabel, durationLabel, errorMessage, useQuery } from './ui';
import {
  canRefillCombineRun,
  formatCombineRowSchedule,
  isZeroParamCombine,
  objectives,
  preprocessing,
  targets,
  windows,
} from './combine';
import type { CombineViewProps } from './combine';
import CombineDiffCard from './CombineDiffCard';
import GruRunDrawer from './GruRunDrawer';
import NewGruRunModal from './NewGruRunModal';
import { runStates, runTab } from './gru';

type EngineFilter = 'all' | 'lgbm' | 'gru';

const tabs: JobTab[] = ['running', 'queued', 'ended'];
const active = (r: Run) => r.status === 'running' || r.status === 'queued';
const listInterval = (runs: Run[]) => runs.some(active) ? 2000 : undefined;
const detailInterval = (run: Run) => active(run) ? 2000 : undefined;
const runName = (r: Run) => r.result_factor_name || r.target_name || '自动命名';

function Progress({ run }: { run: Run }) {
  const total = run.total_folds;
  const pct = run.status === 'completed' ? 100 : total > 0 ? Math.min(100, Math.round((run.done_folds / total) * 100)) : 0;
  const tone = run.status === 'failed' ? 'red' : run.status === 'completed' ? 'green' : '';
  return <div className="seed-progress-cell">
    <div className="seed-progress-track">
      <div className={`seed-progress-fill ${tone}`} style={{ width: `${pct}%` }} />
    </div>
    <span className="mono muted">{run.done_folds} / {total || '—'} 折</span>
  </div>;
}

function RunStatus({ run }: { run: Run }) {
  const tone = run.status === 'failed' ? 'red'
    : run.status === 'running' || run.status === 'completed' ? 'green'
    : 'muted';
  return <span className={`job-state ${tone}`}>
    {run.status === 'running' && <span className="dot live" aria-hidden="true" />}
    {statuses[run.status]}
  </span>;
}

function SetBadge({ run }: { run: Run }) {
  if (!run.factor_set_id) return null;
  const label = `因子集 ${run.factor_set_name ?? '#' + run.factor_set_id}`;
  return <span className="factor-kind wrap-anywhere" title={label}>{label}</span>;
}

function CombineJobDrawer({ run, action, onClose, busy, error }: {
  run: Run; action: (run: Run, drawer: boolean) => ReactNode; onClose: () => void; busy: boolean; error?: string;
}) {
  const detail = useQuery(useCallback((signal: AbortSignal) =>
    api.studyCombineRun(run.study_id, run.id, signal), [run.study_id, run.id]), { interval: detailInterval });
  const current = detail.data && active(run) ? detail.data : run;
  const c = current.combine_config;
  const t = c.lgbm;
  return <Dialog drawer title={`合成任务 #${run.id}  ${runName(current)}`} busy={busy} onClose={onClose}>
    <div className="drawer-body factor-drawer">
      <div className="toolbar">
        <div className="toolbar-actions"><RunStatus run={current} /><Progress run={current} /><SetBadge run={current} /></div>
        {action(current, true)}
      </div>
      {current.description && <p className="factor-description muted">{current.description}</p>}
      <ErrorText message={error} />
      <ErrorText message={current.error_message ?? undefined} />
      {current.combine_diff && <CombineDiffCard diff={current.combine_diff} />}
      <ModelScopeSummary selectionUniverse={current.selection_universe} config={c} />
      <dl className="factor-grid">
        <div className="surface factor-card"><dt className="muted">输入特征</dt>
          <dd>{current.input_factor_ids.length} 项</dd><dd>{preprocessing[c.preprocess]}</dd></div>
        {!isZeroParamCombine(c) && <>
          <div className="surface factor-card"><dt className="muted">预测收益周期（交易日）</dt>
            <dd>{c.label_horizon}</dd><dd>{targets[c.label_mode]}</dd></div>
          <div className="surface factor-card"><dt className="muted">{windows[c.window_mode]}</dt>
            <dd>训练 {c.train_window} 天，验证 {c.valid_window} 天</dd>
            <dd>每 {c.retrain_every} 天重训，隔离 {c.embargo_days ?? c.label_horizon + 1} 天</dd></div>
        </>}
        <div className="surface factor-card">{c.linear ? (
          (c.linear.method ?? 'regularized') === 'equal_rank' ? <>
            <dt className="muted">等权截面秩</dt>
            <dd>零参数全段合成</dd>
            <dd>{c.scope_universe && c.predict_scope !== 'all' ? '子池外无信号' : '缺失填 0'}</dd>
          </> : c.linear.method === 'winsor_zscore' ? <>
            <dt className="muted">去极值 Z-score 等权</dt>
            <dd>截断 {c.linear.clip_sigma ?? 3}σ</dd>
            <dd>零参数全段合成</dd>
          </> : c.linear.method === 'ic_ir_linear' ? <>
            <dt className="muted">滚动 IC-IR 加权</dt>
            <dd>收缩 {c.linear.shrinkage ?? 0}{(c.linear.non_negative ?? true) ? ' · 非负' : ''}</dd>
            <dd>{c.linear.time_decay_halflife ? `半衰期 ${c.linear.time_decay_halflife} 日` : '等权日统计'}</dd>
          </> : c.linear.method === 'fixed_weights' ? <>
            <dt className="muted">固定权重多腿元合成</dt>
            <dd>{c.preprocess === 'cs_rank' ? '截面排名' : `去极值 Z-score (${c.linear.clip_sigma ?? 3}σ)`}</dd>
            <dd>{c.linear.missing_policy === 'renormalize' ? '缺失重归一化' : '缺失填 0'} · 零参数全段</dd>
          </> : <>
            <dt className="muted">正则化线性 · {c.linear.loss === 'huber' ? 'Huber' : '平方损失'}</dt>
            <dd>L1 比例 {c.linear.l1_ratio}{c.linear.non_negative ? ' · 非负' : ''}</dd>
            <dd>{c.linear.alpha_grid?.length ? `网格 ${c.linear.alpha_grid.length} 档` : `α = ${c.linear.alpha}`}</dd>
          </>
        ) : <>
          <dt className="muted">{objectives[t.objective]}</dt>
          <dd>{t.num_leaves}叶 / 深{t.max_depth}</dd><dd>学习率 {t.learning_rate}，{t.num_boost_round}轮</dd>
        </>}</div>
      </dl>
      <ErrorText message={detail.error} retry={detail.retry} />
      <section className="surface factor-card"><h3>训练日志</h3>
        <pre className="combine-log mono">{detail.data?.log_text || (detail.loading ? '正在加载…' : '暂无日志')}</pre>
      </section>
    </div>
  </Dialog>;
}

export default function CombineJobsView({ study, canCombine, notify, onMutated, onCreate, onModel, submitted }: CombineViewProps & {
  onModel: (id: number) => void; submitted?: Run;
}) {
  const [engine, setEngine] = useState<EngineFilter>('all');
  const [tab, setTab] = useState<JobTab>();
  const [opened, setOpened] = useState<number>();
  const [gruId, setGruId] = useState<number>();
  const [creatingGru, setCreatingGru] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const previous = useRef(new Set(submitted && active(submitted) ? [submitted.id] : []));
  const query = useQuery(useCallback((signal: AbortSignal) =>
    api.studyCombineRuns(study.id, { limit: 200 }, signal), [study.id]), { interval: listInterval });
  const gruQuery = useQuery(useCallback((signal: AbortSignal) =>
    api.studyGruCombines(study.id, signal), [study.id]), { interval: 3000 });
  const gruRuns = engine === 'lgbm' ? [] : gruQuery.data ?? [];
  useEffect(() => {
    if (!query.data) return;
    const completed = query.data.some((r) => previous.current.has(r.id) && r.status === 'completed');
    previous.current = new Set(query.data.filter(active).map((r) => r.id));
    if (completed) onMutated();
  }, [query.data, onMutated]);

  const groups: Record<JobTab, Run[]> = { running: [], queued: [], ended: [] };
  if (engine !== 'gru') {
    for (const r of query.data ?? []) {
      groups[r.status === 'queued' || r.status === 'running' ? r.status : 'ended'].push(r);
    }
  }
  const gruGroups: Record<JobTab, GruMiningRunRecord[]> = { running: [], queued: [], ended: [] };
  for (const r of gruRuns) {
    gruGroups[runTab(r)].push(r);
  }
  const selected = tab ?? tabs.find((key) => groups[key].some((r) => r.id === submitted?.id))
    ?? tabs.find((key) => groups[key].length || gruGroups[key].length) ?? 'running';
  const linkedId = Number(new URLSearchParams(location.search).get('task')) || undefined;
  const handledLinked = useRef<number>();
  useEffect(() => {
    if (!linkedId || handledLinked.current === linkedId) return;
    handledLinked.current = linkedId;
    setOpened(linkedId);
  }, [linkedId]);
  const inList = query.data?.find((r) => r.id === opened);
  const linkedQuery = useQuery(
    useCallback((signal: AbortSignal) => api.studyCombineRun(study.id, opened!, signal), [study.id, opened]),
    { enabled: Boolean(opened && !inList), interval: 3000 },
  );
  const drawer = inList ?? (linkedQuery.data?.id === opened ? linkedQuery.data : undefined);

  async function cancel(run: Run) {
    setBusy(true);
    setError(undefined);
    try {
      const result = await api.cancelStudyCombineRun(study.id, run.id);
      query.update((runs) => runs.map((r) => r.id === run.id ? result : r));
      onMutated();
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      query.retry();
      setBusy(false);
    }
  }

  function action(r: Run, inDrawer = false) {
    if (active(r)) return <button className="button danger" disabled={busy} onClick={() => cancel(r)}>
      {inDrawer ? '取消任务' : '取消'}</button>;
    const id = r.result_factor_id;
    if (r.status === 'completed') return id != null && <button className="text-button blue" onClick={() => onModel(id)}>
      {inDrawer ? '打开产出组合模型' : '查看模型'} #{id} →</button>;
    if (!canRefillCombineRun(r)) {
      return canCombine && <button
        className="button"
        disabled
        title="固定权重多腿元合成暂请通过 CLI 重新提交"
      >{inDrawer ? '修改参数重新提交' : '重填参数'}</button>;
    }
    return canCombine && <button className="button" onClick={() => {
      setOpened(undefined);
      const added = new Set(r.combine_diff?.added_factors.map((f) => f.id));
      onCreate({
        factorSetId: r.factor_set_id, baseFactorId: r.base_factor_id, initialFeatureIds: r.input_factor_ids,
        baseFactorFeatureIds: r.combine_diff ? [...r.input_factor_ids.filter((id) => !added.has(id)),
          ...r.combine_diff.removed_factors.map((f) => f.id)] : undefined,
        initialConfig: r.combine_config, initialName: r.target_name ?? '', initialDescription: r.description ?? '',
      });
    }}>{inDrawer ? '修改参数重新提交' : '重填参数'}</button>;
  }

  return <section className="view combine-view" aria-label="合成任务">
    <div className="toolbar">
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 12, alignItems: 'center' }}>
        <div className="filter-list" role="group" aria-label="合成引擎筛选">
          {([['all', '全部'], ['lgbm', 'LightGBM'], ['gru', 'GRU 合成']] as const).map(([key, label]) => (
            <button key={key} aria-pressed={engine === key}
              className={`filter ${engine === key ? 'selected' : ''}`}
              onClick={() => setEngine(key)}>{label}</button>
          ))}
        </div>
        <div className="filter-list">{tabs.map((key) => <button key={key} aria-pressed={selected === key}
          className={`filter ${selected === key ? 'selected' : ''}`} onClick={() => setTab(key)}>
          {key === 'ended' ? '已结束' : statuses[key]}
          <span className="mono muted">{groups[key].length + gruGroups[key].length}</span>
        </button>)}</div>
      </div>
      {canCombine && (
        <div className="toolbar-actions">
          <button className="button" onClick={() => setCreatingGru(true)}>新建 GRU 合成</button>
          <button className="button primary" onClick={() => onCreate({})}>新建 LightGBM 合成</button>
        </div>
      )}
    </div>
    <ErrorText message={query.error} retry={query.retry} />
    <ErrorText message={gruQuery.error} retry={gruQuery.retry} />
    {!drawer && <ErrorText message={error} />}
    <div className="surface table-scroll">
      <table className="data-table compact factor-table">
        <thead><tr><th className="numeric">任务 ID</th><th>目标模型名称 / 实验说明</th><th>状态</th><th className="numeric">特征数</th>
          <th>预测与滚动设置</th><th>折 / 试验进度</th><th className="numeric">耗时</th><th className="numeric">操作</th></tr></thead>
        <tbody>
          {gruGroups[selected].map((r) => (
            <tr className="clickable-row" key={'gru-' + r.id} onClick={() => setGruId(r.id)}>
              <td className="numeric mono">
                <div><a className="text-button" onClick={(e) => e.stopPropagation()} href={'/tasks/' + r.id}>#{r.id}</a></div>
                <div className="muted nowrap">{dateLabel(r.started_at)}</div>
              </td>
              <td className="factor-name">
                <div className="inline-actions">
                  <span className="factor-kind cyan mono">GRU</span>
                  <button className="text-button mono">GRU 合成 #{r.id}</button>
                </div>
                {r.error_message && <div className="truncate red" title={r.error_message}>{r.error_message}</div>}
              </td>
              <td>{runStates[r.status]}</td>
              <td className="numeric mono">—</td>
              <td className="muted">因子集 + 行情序列</td>
              <td className="mono">{r.trials_completed} / {r.trials_total} 试验</td>
              <td className="numeric mono muted">—</td>
              <td className="numeric nowrap"><button className="text-button muted">详情</button></td>
            </tr>
          ))}
          {groups[selected].map((r) => {
          const c = r.combine_config;
          const schedule = formatCombineRowSchedule(c);
          const elapsed = r.started_at ? Math.max(0, Math.floor(((r.finished_at ? Date.parse(r.finished_at) : Date.now())
            - Date.parse(r.started_at)) / 1000)) : null;
          return <tr className="clickable-row" key={r.id} onClick={() => { setError(undefined); setOpened(r.id); }}>
            <td className="numeric mono"><div><AppLink className="text-button" stopPropagation href={'/tasks/' + r.id}>#{r.id}</AppLink></div><div className="muted nowrap">{dateLabel(r.created_at)}</div></td>
            <td className="factor-name">
              <div className="inline-actions">
                <button className="text-button mono">{runName(r)}</button>
                <SetBadge run={r} />
                {r.base_factor_id && <span className="factor-kind blue">源自 #{r.base_factor_id}</span>}
              </div>
              {(r.error_message || r.description) && <div className={`truncate ${r.error_message ? 'red' : 'muted'}`}
                title={r.error_message ?? r.description ?? undefined}>{r.error_message ?? r.description}</div>}
            </td>
            <td><RunStatus run={r} /></td>
            <td className="numeric mono">{r.input_factor_ids.length}</td>
            <td className="nowrap">{schedule.primary}
              <div className="muted">{schedule.secondary}</div></td>
            <td><Progress run={r} /></td>
            <td className="numeric nowrap mono muted">{elapsed == null ? '—' : durationLabel(elapsed)}</td>
            <td className="numeric nowrap" onClick={(e) => e.stopPropagation()}>{action(r)}</td>
          </tr>;
        })}</tbody>
      </table>
      {!groups[selected].length && !gruGroups[selected].length && (
        <Empty>{query.loading || gruQuery.loading ? '正在加载任务…' : '暂无合成任务'}</Empty>
      )}
    </div>
    {drawer && <CombineJobDrawer run={drawer} onClose={() => setOpened(undefined)} action={action} busy={busy} error={error} />}
    {gruId !== undefined && (
      <GruRunDrawer
        id={gruId}
        studyId={study.id}
        canEdit={canCombine}
        notify={notify}
        onClose={() => setGruId(undefined)}
        onChanged={() => { gruQuery.retry(); onMutated(); }}
      />
    )}
    {creatingGru && canCombine && (
      <NewGruRunModal
        study={study}
        onClose={() => setCreatingGru(false)}
        onCreated={(run) => {
          setCreatingGru(false);
          gruQuery.retry();
          setTab(runTab(run));
          setGruId(run.id);
          onMutated();
          notify(`已提交 GRU 合成任务 #${run.id}`, 'green');
        }}
      />
    )}
  </section>;
}
