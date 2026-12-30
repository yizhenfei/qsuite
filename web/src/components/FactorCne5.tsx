import { useCallback, useState } from 'react';
import { api } from '../api/client';
import { pollDiagnosis, readDiagnosis, submitDiagnosis, type RetKind } from '../api/factorCne5';
import type { StudyRecord } from '../api/types';
import { label, statuses, waitReasonLabel } from './ConsoleUI';
import { errorMessage, ErrorText, useQuery } from './ui';
import { universeLabel } from './studyLabels';
import FactorCne5Results from './FactorCne5Results';
import './FactorCne5.css';

export default function FactorCne5({ study, factorId }: { study: StudyRecord; factorId: number }) {
  const [retKind, setRetKind] = useState<RetKind>('o2o');
  const [segment, setSegment] = useState(study.current_segment_seq);
  const segments = study.segments.filter(s => s.seq <= study.current_segment_seq);
  const selected = segments.find(s => s.seq === segment);
  const path = `/studies/${study.id}/factors/${factorId}/cne5`;
  const auth = useQuery(api.authMe, { enabled: study.status === 'active' });
  const canRun = study.status === 'active' && !!auth.data?.authenticated
    && (auth.data.role === 'research' || auth.data.role === 'admin');

  return <div className="factor-cne5">
    <div className="cne-row">
      <label>样本段 <select value={segment} onChange={e => setSegment(Number(e.target.value))}>
        {segments.map(s => <option key={s.seq} value={s.seq}>{s.seq} · {s.name}</option>)}
      </select></label>
      <span className="muted">{selected?.start_date} 至 {selected?.end_date ?? '最新'} · {universeLabel(study.universe)}</span>
      <label>收益口径 <select value={retKind} onChange={e => setRetKind(e.target.value as RetKind)}>
        <option value="o2o">开盘至开盘</option><option value="c2c">收盘至收盘</option>
      </select></label>
    </div>
    <ErrorText message={auth.error} retry={auth.retry} />
    {selected && <Diagnosis key={`${path}/${segment}/${retKind}`} path={path} segment={segment} retKind={retKind}
      canRun={canRun} hint={study.status !== 'active' ? '课题已关闭，仅可查看已有结果。'
        : auth.data && !canRun ? '当前账号仅可查看已有结果。' : ''} />}
  </div>;
}

function Diagnosis({ path, retKind, segment, canRun, hint }: {
  path: string; retKind: RetKind; segment: number; canRun: boolean; hint: string;
}) {
  const [submission, setSubmission] = useState<Awaited<ReturnType<typeof submitDiagnosis>>>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const read = useCallback((signal: AbortSignal) => readDiagnosis(path, retKind, segment,
    submission && 'task_id' in submission ? submission.task_id : undefined, signal),
  [path, retKind, segment, submission]);
  const query = useQuery(read, { interval: pollDiagnosis });
  const data = query.data;
  const task = data && 'task' in data ? data.task : undefined;

  async function command(action: 'submit' | 'cancel') {
    if (action === 'cancel' && !window.confirm(`确认取消诊断任务 #${task?.task_id}？`)) return;
    setBusy(true);
    setError(undefined);
    try {
      if (action === 'submit') {
        setSubmission(await submitDiagnosis(path, retKind, segment));
      } else if (task) {
        await api.taskCommand(task.task_id, 'cancel', { expected_state_version: task.state_version });
        query.retry();
      }
    } catch (e) {
      setError(errorMessage(e));
    } finally {
      setBusy(false);
    }
  }

  if (data && 'status' in data && data.status === 'completed') return <FactorCne5Results report={data} />;
  const active = task && data && pollDiagnosis(data) !== undefined;
  return <section className="surface factor-card cne-empty">
    <ErrorText message={query.error} retry={query.retry} />
    {query.loading && <p role="status">正在读取诊断结果…</p>}
    {task && <p role="status">任务 #{task.task_id} · {statuses[task.status]}
      {active && [label(task.stage, ''), waitReasonLabel(task.wait_reason, ''),
        task.progress_total ? `${task.progress_done}/${task.progress_total}` : ''].filter(Boolean).map((item, i) =>
        <span key={i}> · {item}</span>)}</p>}
    {task?.status === 'failed' && <ErrorText message={task.error_message || task.stop_reason || '诊断失败'} />}
    {data && !task && <p role="status">该因子在当前样本段尚未计算风格暴露与纯 Alpha。</p>}
    {data && hint && <p className="muted">{hint}</p>}
    <ErrorText message={error} />
    {data && canRun && (active
      ? task.allowed_actions.includes('cancel') && task.status !== 'cancelling' &&
        <button className="button" type="button" disabled={busy} onClick={() => void command('cancel')}>取消诊断</button>
      : <button className="button primary" type="button" disabled={busy} onClick={() => void command('submit')}>
        {busy ? '正在提交…' : task ? '重新运行 CNE5 诊断' : '运行 CNE5 诊断'}
      </button>)}
  </section>;
}
