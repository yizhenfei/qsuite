import { qualityDiagnostics } from './ConsoleUI';
import { useCallback, useMemo, useState } from 'react';
import { api } from '../api/client';
import type { GruMiningAttemptRecord, GruMiningRunRecord, GruTrainConfig } from '../api/types';
import FactorDrawer from './FactorDrawer';
import { features, losses, runStates, runTab } from './gru';
import { ModelScopeSummary } from './ScopeFields';
import { gruRunScope } from './scopeUniverse';
import { Dialog, Empty, ErrorText, errorMessage, useQuery } from './ui';
import type { Notify } from './ui';

const outcomes = {
  accepted: '已采纳', quality_failed: '质量筛选未达标', too_correlated: '相关性去重拦截', hash_dup: '哈希重复', train_failed: '失败',
};
function interval(run: GruMiningRunRecord) {
  return runTab(run) === 'ended' ? undefined : 3000;
}

function candidate(attempt: GruMiningAttemptRecord) {
  try {
    const c: GruTrainConfig = JSON.parse(attempt.candidate_json).train_config;
    return <>{features[c.feature_set]} · 回看 {c.seq_len} 天 · {c.gru.hidden_size} × {c.gru.num_layers} 层
      <div className="muted">{losses[c.gru.loss]} · 预测 {c.label_horizon} 天 · 学习率 {c.gru.learning_rate}
        {' · '}丢弃率 {c.gru.dropout} · 种子 {c.gru.seeds.join(', ')}</div></>;
  } catch {
    return '—';
  }
}

export default function GruRunDrawer({
  arenaId,
  studyId,
  id,
  onClose,
  onChanged,
  notify,
  canEdit,
}: {
  arenaId?: number;
  studyId?: number;
  id: number;
  onClose: () => void;
  onChanged: () => void;
  notify: Notify;
  canEdit: boolean;
}) {
  const isRange = arenaId != null;
  const read = useCallback(
    (signal: AbortSignal) => isRange
      ? api.rangeGruRunDetail(arenaId, id, signal)
      : api.studyGruCombineDetail(studyId!, id, signal),
    [isRange, arenaId, studyId, id],
  );
  const { data, error, retry, loading } = useQuery(read, { interval });
  const config = data?.config_toml;
  const scope = useMemo(() => !isRange && config && gruRunScope(config), [isRange, config]);
  const [selected, select] = useState<number>();
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<string>();

  async function stop() {
    setBusy(true);
    setFailure(undefined);
    try {
      if (isRange) await api.cancelRangeGruRun(arenaId, id);
      else await api.cancelStudyGruCombine(studyId!, id);
      retry();
      onChanged();
    } catch (e) {
      setFailure(errorMessage(e));
    } finally {
      setBusy(false);
    }
  }
  return (
    <Dialog drawer title={(isRange ? 'GRU 挖掘 #' : 'GRU 合成 #') + id} onClose={onClose} busy={busy}>
      <div className="drawer-body view">
        <ErrorText message={error} retry={retry} />
        <ErrorText message={failure ?? data?.error_message ?? undefined} />
        {loading && <Empty>正在加载任务…</Empty>}
        {data && <>
          <div className="toolbar">
            <span>{runStates[data.status]}　尝试进度 <span className="mono">{data.trials_completed} / {data.trials_total}</span></span>
            {runTab(data) !== 'ended' && (
              <button className="button red" disabled={busy} onClick={stop}>
                {busy ? '停止中…' : '停止任务'}
              </button>
            )}
          </div>
          {scope && <ModelScopeSummary selectionUniverse={data.selection_universe} config={scope} />}
          {runTab(data) !== 'ended' && data.live_progress && (
            <div className="surface gru-contract">
              <span>{data.live_progress.stage}</span>
              <span className="muted">试验 #{data.live_progress.trial_index + 1} · {data.live_progress.detail}</span>
            </div>
          )}
          <div className="surface gru-contract">
            {Object.entries(outcomes).map(([key, label]) => (
              <span className="muted" key={key}>
                {label}　<strong className={key === 'accepted' ? 'green mono' : 'mono'}>
                  {key === 'accepted' ? data.total_accepted : data.attempts.filter((a) => a.outcome === key).length}
                </strong>
              </span>
            ))}
          </div>
          <div className="surface table-scroll">
            <table className="data-table">
              <thead><tr><th>序号</th><th>训练参数</th><th>结果</th><th className="numeric">耗时（秒）</th></tr></thead>
              <tbody>
                {!data.attempts.length && <tr><td colSpan={4}><Empty>暂无尝试记录</Empty></td></tr>}
                {data.attempts.map((a) => {
                  const factor = a.outcome === 'accepted' ? a.factor_id : null;
                  return (
                    <tr key={a.id} className={factor ? 'clickable-row' : undefined} onClick={() => factor && select(factor)}>
                      <td className="mono">{a.trial_index + 1}</td>
                      <td>{candidate(a)}</td>
                      <td>
                        {factor ? <button className="text-button green">已采纳 #{factor}</button> : outcomes[a.outcome]}
                        {a.outcome === 'quality_failed' && qualityDiagnostics(a.diagnostic_json).map(reason =>
                          <div className="muted" key={reason}>{reason}</div>)}
                      </td>
                      <td className="numeric mono">{(a.elapsed_ms / 1000).toFixed(2)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </>}
      </div>
      {selected !== undefined && (
        <FactorDrawer
          studyId={isRange ? undefined : studyId}
          rangeContext={isRange ? { arenaId, arenaName: `靶场 #${arenaId}` } : undefined}
          id={selected}
          canEditStatus={!isRange && canEdit}
          notify={notify}
          onNavigate={select}
          onClose={() => select(undefined)}
          onUpdated={onChanged}
        />
      )}
    </Dialog>
  );
}
