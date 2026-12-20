import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { ApiRequestError, api } from '../api/client';
import type { Job, JobDetail, MiningLlmReconcileAction, MiningMessage } from '../api/types';
import { MiningConfigBody, parseTomlToForm } from './JobConfigForm';
import type { ConfigMode } from './JobConfigForm';
import {
  Costs, DEFAULT_USD_TO_CNY, Dialog, Empty, ErrorText, JobState, Pagination, ReasoningBadge, cnyToUsd,
  dateLabel, decimalInput, durationLabel, errorMessage, isJobRetrying, isUsd,
  modelCurrencyToCnyInput, money, moneyInCny, tierLabel, useQuery,
} from './ui';
import type { Notify } from './ui';

const pageSize = 50;
const compactTokens = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });

function RoundDetails({ id, usdToCny }: { id: number; usdToCny: string }) {
  const [page, setPage] = useState(0);
  const readMetrics = useCallback(
    (signal: AbortSignal) => api.metrics(id, pageSize + 1, page * pageSize, signal),
    [id, page],
  );
  const metrics = useQuery(readMetrics, { interval: page === 0 ? 3000 : undefined });
  return (
    <>
      <ErrorText message={metrics.error && `轮次明细 · ${metrics.error}`} retry={metrics.retry} />
      <div className="surface table-scroll">
        <table className="data-table compact mono" aria-label="逐轮成交明细">
          <thead><tr>
            <th scope="col">时间 / 轮次</th>
            <th scope="col">计价</th>
            <th className="numeric" scope="col">Hit / Miss / Out</th>
            <th className="numeric" scope="col">通过</th>
            <th className="numeric" scope="col">费用</th>
          </tr></thead>
          <tbody>
            {!metrics.data?.length && <tr><td colSpan={5}><Empty>
              {metrics.loading ? '正在加载轮次…' : metrics.error ? '轮次明细暂不可用' : '暂无轮次记录'}
            </Empty></td></tr>}
            {metrics.data?.slice(0, pageSize).map((round) => {
              const tokens = [round.input_cache_hit_tokens, round.input_cache_miss_tokens, round.output_tokens];
              return (
                <tr key={round.id}>
                  <td>
                    <time className="muted" title={round.recorded_at} dateTime={round.recorded_at}>{dateLabel(round.recorded_at, true)}</time>
                    {' '}<span title={`第 ${round.wave_no} 波 · 第 ${round.round_no} 轮`}>R{round.round_no}</span>
                  </td>
                  <td className={round.pricing_tier === 'off_peak' ? 'green' : 'muted'}
                    title={round.pricing_tier === 'provider_reported' ? '由服务商接口实报费用' : undefined}>
                    {tierLabel(round.pricing_tier)}
                  </td>
                  <td className="numeric muted" title={tokens.join(' / ')}>
                    {tokens.map((value) => compactTokens.format(value).toLowerCase()).join(' / ')}
                  </td>
                  <td className={`numeric ${round.accepted ? 'green strong' : 'muted'}`}
                    title={`语法与复杂度 ${round.rejected_syntax} · Hash重复 ${round.hash_dup} · 质量拦截 ${round.quality_failed} · 相关去重 ${round.too_correlated}`}>
                    +{round.accepted}/{round.generated}
                  </td>
                  <td className="numeric"
                    title={isUsd(round.currency)
                      ? `原价 ${money(round.round_cost, round.currency, 4)} · 按 1 USD = ¥${usdToCny} 折算`
                      : undefined}>
                    {isUsd(round.currency)
                      ? moneyInCny(round.round_cost, round.currency, usdToCny, 1, 4)
                      : money(round.round_cost, round.currency, 4)}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <Pagination page={page} hasNext={(metrics.data?.length ?? 0) > pageSize} onChange={setPage} />
    </>
  );
}

function LogStream({ id, active }: { id: number; active: boolean }) {
  const [content, setContent] = useState('');
  const [loaded, setLoaded] = useState(false);
  const [error, setError] = useState<string>();
  const offset = useRef(0);
  const panel = useRef<HTMLDivElement>(null);
  const follow = useRef(true);

  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    let timer: number | undefined;

    async function read() {
      let delay = 1500;
      try {
        const chunk = await api.logs(id, offset.current, controller.signal);
        if (controller.signal.aborted) return;
        setError(undefined);
        if (chunk.offset < offset.current) {
          offset.current = 0;
          setContent('');
          delay = 0;
        } else {
          const advanced = chunk.next_offset > offset.current;
          offset.current = chunk.next_offset;
          if (chunk.content) setContent((text) => text + chunk.content);
          setLoaded(true);
          if (advanced && !chunk.eof) delay = 0;
        }
      } catch (cause) {
        if (!controller.signal.aborted) setError(errorMessage(cause));
      } finally {
        if (!controller.signal.aborted) timer = window.setTimeout(read, delay);
      }
    }

    void read();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [id, active]);

  useLayoutEffect(() => {
    const node = panel.current;
    if (active && node && follow.current) node.scrollTop = node.scrollHeight;
  }, [content, active]);

  return (
    <div className="log-stream" hidden={!active}>
      <ErrorText message={error && `日志流 · ${error}`} />
      <div className="surface log-panel" ref={panel} tabIndex={0} role="region" aria-label="实时日志流"
        onScroll={(event) => {
          const { scrollHeight, scrollTop, clientHeight } = event.currentTarget;
          follow.current = scrollHeight - scrollTop - clientHeight < 24;
        }}>
        {content ? <pre className="mono">{content}</pre> : (
          <Empty>{loaded ? '暂无日志' : error ? '日志暂不可用' : '正在加载日志…'}</Empty>
        )}
      </div>
    </div>
  );
}

function formatDurationMs(ms: number) {
  return ms >= 1000 ? `${(ms / 1000).toFixed(1)}s` : `${ms}ms`;
}

function tryPrettyJson(text: string): string | null {
  try {
    return JSON.stringify(JSON.parse(text), null, 2);
  } catch {
    return null;
  }
}

function CopyButton({ text }: { text: string }) {
  const [copied, setCopied] = useState(false);
  const timer = useRef<number>();
  useEffect(() => () => window.clearTimeout(timer.current), []);

  async function onCopy() {
    try {
      await navigator.clipboard.writeText(text);
      setCopied(true);
      window.clearTimeout(timer.current);
      timer.current = window.setTimeout(() => setCopied(false), 1500);
    } catch {
      // Ignore clipboard permission failures in non-HTTPS environments.
    }
  }

  return (
    <button type="button" className="conv-action" onClick={onCopy}>
      {copied ? '已复制' : '复制'}
    </button>
  );
}

function MessageCard({ message }: { message: MiningMessage }) {
  const prettyJson = useMemo(
    () => (message.role === 'assistant' ? tryPrettyJson(message.content) : null),
    [message.role, message.content],
  );
  const [rawMode, setRawMode] = useState(false);

  const roleLabel = message.role === 'system'
    ? 'System'
    : message.role === 'user'
      ? (message.round_no === 0 ? 'User · 开场 Prompt' : `User · R${message.round_no} 反馈`)
      : `Assistant · R${message.round_no}`;

  const tokenSummary = useMemo(() => {
    if (message.prompt_tokens === null && message.completion_tokens === null) return null;
    const hit = message.cached_tokens ?? 0;
    const prompt = message.prompt_tokens ?? 0;
    const miss = Math.max(0, prompt - hit);
    const out = message.completion_tokens ?? 0;
    return {
      compact: [hit, miss, out].map((v) => compactTokens.format(v).toLowerCase()).join(' / '),
      exact: `Hit ${hit} / Miss ${miss} / Out ${out}`,
    };
  }, [message.prompt_tokens, message.cached_tokens, message.completion_tokens]);

  const bodyText = prettyJson && !rawMode ? prettyJson : message.content;

  return (
    <article className={`surface conv-card conv-role-${message.role}${message.parse_error ? ' conv-error' : ''}`}>
      <header className="conv-header">
        <span className="conv-badge mono">{roleLabel}</span>
        <div className="conv-meta mono muted">
          {tokenSummary && <span title={tokenSummary.exact}>{tokenSummary.compact}</span>}
          {message.llm_ms !== null && <span title="LLM 耗时">{formatDurationMs(message.llm_ms)}</span>}
          <time title={message.created_at} dateTime={message.created_at}>
            {dateLabel(message.created_at, true)}
          </time>
          {prettyJson && (
            <button type="button" className="conv-action" onClick={() => setRawMode((v) => !v)}>
              {rawMode ? '格式化' : '原文'}
            </button>
          )}
          <CopyButton text={message.content} />
        </div>
      </header>

      {message.parse_error && (
        <div className="conv-parse-error mono" role="alert">
          解析失败：{message.parse_error}
        </div>
      )}

      {message.reasoning_content && (
        <details className="conv-fold conv-reasoning">
          <summary className="muted">
            思考过程（{message.reasoning_content.length} 字符）
          </summary>
          <pre className="conv-pre mono">{message.reasoning_content}</pre>
        </details>
      )}

      {message.role === 'system' ? (
        <details className="conv-fold">
          <summary className="muted">
            展开 System Prompt（{message.content.length} 字符）
          </summary>
          <pre className="conv-pre mono">{message.content}</pre>
        </details>
      ) : (
        <pre className="conv-pre mono">{bodyText}</pre>
      )}
    </article>
  );
}

function ConversationView({ id, running }: { id: number; running: boolean }) {
  const readConversations = useCallback(
    (signal: AbortSignal) => api.conversations(id, signal),
    [id],
  );
  const query = useQuery(readConversations, { interval: running ? 3000 : undefined });
  const runs = query.data?.runs ?? [];
  const [selectedRunId, setSelectedRunId] = useState<number | null>(null);

  const activeRun = useMemo(() => {
    if (!runs.length) return undefined;
    if (selectedRunId !== null) {
      const found = runs.find((run) => run.run_id === selectedRunId);
      if (found) return found;
    }
    return runs[runs.length - 1];
  }, [runs, selectedRunId]);

  return (
    <div className="conv-view">
      <ErrorText message={query.error && `对话记录 · ${query.error}`} retry={query.retry} />
      {runs.length > 1 && (
        <div className="conv-runs" role="tablist" aria-label="挖掘波次">
          {runs.map((run) => (
            <button
              key={`${run.wave_no}-${run.run_id}`}
              type="button"
              role="tab"
              aria-selected={activeRun?.run_id === run.run_id}
              className="conv-run-pill mono"
              onClick={() => setSelectedRunId(run.run_id)}
            >
              W{run.wave_no} · #{run.run_id}
              <span className="muted"> ({run.messages.length})</span>
            </button>
          ))}
        </div>
      )}
      {activeRun && (
        <div className="conv-run-bar mono muted">
          <span>Wave {activeRun.wave_no} · Run #{activeRun.run_id}</span>
          {activeRun.model && <span> · {activeRun.model}</span>}
          {activeRun.status && <span> · {activeRun.status}</span>}
          <span> · {activeRun.messages.length} 条消息</span>
        </div>
      )}
      {!activeRun || !activeRun.messages.length ? (
        <div className="surface">
          <Empty>
            {query.loading
              ? '正在加载对话记录…'
              : query.error
                ? '对话记录暂不可用'
                : '暂无对话记录（仅支持新启动的挖掘任务）'}
          </Empty>
        </div>
      ) : (
        <div className="conv-list">
          {activeRun.messages.map((message) => (
            <MessageCard key={message.id} message={message} />
          ))}
        </div>
      )}
    </div>
  );
}

function JobConfigTab({
  job,
  configToml,
  configLoading,
  usdToCny,
  onSaved,
}: {
  job: Job;
  configToml: string | null | undefined;
  configLoading: boolean;
  usdToCny: string;
  onSaved: (updated: Job) => void;
}) {
  const providers = useQuery(api.providers);
  const universes = useQuery(api.miningUniverses);
  const models = useQuery(api.models);
  const selectedModel = models.data?.find((item) => item.id === job.model_id);
  const provider = providers.data?.find((item) => item.id === selectedModel?.provider_id);
  const usdModel = isUsd(job.currency);
  const editable = (job.status === 'queued' || job.status === 'running') && job.stop_reason === null;

  const initialMaxCost = useMemo(
    () => job.max_cost_per_factor === null ? '' : modelCurrencyToCnyInput(job.max_cost_per_factor, job.currency, usdToCny),
    [job.max_cost_per_factor, job.currency, usdToCny],
  );
  const initialMinutes = useMemo(
    () => String(Math.max(1, Math.round(job.window_secs / 60))),
    [job.window_secs],
  );
  const initialTotal = useMemo(
    () => (job.max_total_cost ? modelCurrencyToCnyInput(job.max_total_cost, job.currency, usdToCny) : ''),
    [job.max_total_cost, job.currency, usdToCny],
  );

  const initialTokenLimit = job.max_total_output_tokens != null ? String(job.max_total_output_tokens) : '';
  const [maxTotalOutputTokens, setMaxTotalOutputTokens] = useState(initialTokenLimit);
  const [maxCost, setMaxCost] = useState(initialMaxCost);
  const [minutes, setMinutes] = useState(initialMinutes);
  const [total, setTotal] = useState(initialTotal);
  const [mode, setMode] = useState<ConfigMode>('ui');
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string>();

  useEffect(() => {
    setMaxCost(initialMaxCost);
    setMinutes(initialMinutes);
    setTotal(initialTotal);
    setMaxTotalOutputTokens(initialTokenLimit);
  }, [initialMaxCost, initialMinutes, initialTotal, initialTokenLimit]);

  const { form: parsedForm, error: configParseError } = useMemo(() => parseTomlToForm(configToml), [configToml]);
  const maxCostChanged = maxCost.trim() !== initialMaxCost;
  const minutesChanged = minutes.trim() !== initialMinutes;
  const totalChanged = total.trim() !== initialTotal;
  const dirty = maxCostChanged || minutesChanged || totalChanged || maxTotalOutputTokens.trim() !== initialTokenLimit;

  const maxCostUsdHint = usdModel && maxCost.trim() && decimalInput(maxCost, true)
    ? `≈ $${maxCostChanged || job.max_cost_per_factor === null ? cnyToUsd(maxCost.trim(), usdToCny, 2) : Number(job.max_cost_per_factor).toFixed(2)}`
    : undefined;
  const totalUsdHint = usdModel && total.trim() && decimalInput(total, true)
    ? `≈ $${totalChanged || !job.max_total_cost ? cnyToUsd(total.trim(), usdToCny, 2) : Number(job.max_total_cost).toFixed(2)}`
    : undefined;

  function resetCostFields() {
    setMaxCost(initialMaxCost);
    setMinutes(initialMinutes);
    setTotal(initialTotal);
    setMaxTotalOutputTokens(initialTokenLimit);
    setError(undefined);
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!editable || !dirty) return;
    setError(undefined);
    const trimmedMaxCost = maxCost.trim();
    const trimmedMinutes = minutes.trim();
    const trimmedTotal = total.trim();
    const windowSecs = Number(trimmedMinutes) * 60;
    if ((trimmedMaxCost && !decimalInput(trimmedMaxCost, true)) || (trimmedTotal && !decimalInput(trimmedTotal, true))) {
      return setError('费用上限须为大于零的十进制金额');
    }
    if (!/^\d+$/.test(trimmedMinutes) || !Number.isSafeInteger(windowSecs) || windowSecs <= 0) {
      return setError('时间窗口须为正整数分钟');
    }
    const tokenLimit = maxTotalOutputTokens.trim();
    if (tokenLimit && (!Number.isSafeInteger(Number(tokenLimit)) || Number(tokenLimit) <= 0)) {
      return setError('总输出 Token 上限须为正整数');
    }

    const nextMaxCost = !trimmedMaxCost
      ? null
      : maxCostChanged
        ? (usdModel ? cnyToUsd(trimmedMaxCost, usdToCny, 4) : trimmedMaxCost)
        : job.max_cost_per_factor;
    const nextWindowSecs = minutesChanged ? windowSecs : job.window_secs;
    const nextMaxTotal = !trimmedTotal
      ? null
      : totalChanged
        ? (usdModel ? cnyToUsd(trimmedTotal, usdToCny, 4) : trimmedTotal)
        : job.max_total_cost;

    setSaving(true);
    try {
      const updated = await api.updateJobCostPolicy(job.id, {
        max_cost_per_factor: nextMaxCost,
        window_secs: nextWindowSecs,
        max_total_cost: nextMaxTotal,
        max_total_output_tokens: tokenLimit ? Number(tokenLimit) : null,
      });
      onSaved(updated);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setSaving(false);
    }
  }

  return (
    <form className="form-stack" onSubmit={save}>
      <div className="field-grid two">
        <label>任务名称
          <input value={job.title} disabled />
        </label>
        <label>
          <span className="label-row">
            <span>选择模型</span>
            {provider && <span className="muted">{provider.name}</span>}
          </span>
          <select value={job.pricing_model} disabled>
            <option value={job.pricing_model}>{selectedModel?.display_name ?? job.pricing_model}</option>
          </select>
        </label>
      </div>

      <div className="field-grid two">
        <label>
          <span className="label-row">
            <span>单因子上限 (¥)（可选）</span>
            {maxCostUsdHint && <span className="mono muted" title={`按 1 USD = ¥${usdToCny} 折算`}>{maxCostUsdHint}</span>}
          </span>
          <input className="mono" placeholder="不限" inputMode="decimal" disabled={!editable || saving}
            value={maxCost} onChange={(event) => setMaxCost(event.target.value)} />
        </label>
        <label>时间窗口（分钟）
          <input className="mono" type="number" min={1} step={1} required disabled={!editable || saving}
            value={minutes} onChange={(event) => setMinutes(event.target.value)} />
        </label>
        <label>
          <span className="label-row">
            <span>总费用上限 (¥)（可选）</span>
            {totalUsdHint && <span className="mono muted" title={`按 1 USD = ¥${usdToCny} 折算`}>{totalUsdHint}</span>}
          </span>
          <input className="mono" inputMode="decimal" placeholder="不限" disabled={!editable || saving}
            value={total} onChange={(event) => setTotal(event.target.value)} />
        </label>
        <label>
          <span className="label-row">
            <span>总输出 Token 上限（可选）</span>
            {job.total_output_tokens > 0 && (
              <span className="mono muted">已用 {compactTokens.format(job.total_output_tokens).toLowerCase()}</span>
            )}
          </span>
          <input className="mono" type="number" min={1} step={1} placeholder="不限" disabled={!editable || saving}
            value={maxTotalOutputTokens} onChange={(event) => setMaxTotalOutputTokens(event.target.value)} />
        </label>
      </div>

      <div className="config-heading">
        <span className="muted" style={{ fontSize: 12 }}>
          {editable
            ? '可在线调整上方 4 项成本熔断与预算参数（下一轮结算立即生效）；下方挖掘配置已锁定。'
            : '当前任务已结束或正在停止，所有配置均为锁定只读状态。'}
        </span>
        {editable && (
          <span className="inline-actions">
            {dirty && (
              <button type="button" className="button muted" onClick={resetCostFields} disabled={saving}>
                重置
              </button>
            )}
            <button type="submit" className="button primary" disabled={!dirty || saving}>
              {saving ? '保存中…' : '保存修改'}
            </button>
          </span>
        )}
      </div>

      <ErrorText message={error} />
      <ErrorText message={configParseError} />

      <ErrorText message={universes.error} retry={universes.retry} />
      {configLoading && configToml === undefined ? (
        <div className="surface"><Empty>正在加载任务配置…</Empty></div>
      ) : (
        <MiningConfigBody
          universes={universes.data}
          mode={mode}
          onModeChange={setMode}
          form={parsedForm}
          selectedModel={selectedModel}
          toml={configToml ?? ''}
          locked
        />
      )}
    </form>
  );
}

export default function JobDrawer({ initialJob, usdToCny = DEFAULT_USD_TO_CNY, notify, onChanged, onClose }: {
  initialJob: Job;
  usdToCny?: string;
  notify?: Notify;
  onChanged?: () => void;
  onClose: () => void;
}) {
  const id = initialJob.id;
  const [tab, setTab] = useState<'rounds' | 'conversations' | 'logs' | 'config'>('rounds');
  const [retrying, setRetrying] = useState(false);
  const [retryError, setRetryError] = useState<string>();
  const [reconcileOpen, setReconcileOpen] = useState(false);
  const [reconcileAction, setReconcileAction] = useState<MiningLlmReconcileAction>();
  const [reconciling, setReconciling] = useState(false);
  const [reconcileError, setReconcileError] = useState<string>();
  const readJob = useCallback((signal: AbortSignal) => api.job(id, signal), [id]);
  const detail = useQuery(readJob, { interval: 3000 });
  const job: Job | JobDetail = detail.data ?? initialJob;
  const running = job.status === 'queued' || job.status === 'running';
  const unconfirmedCount = detail.data?.unconfirmed_llm_requests ?? 0;
  const reconcileActions = detail.data?.reconcile_actions ?? [];
  const canReconcile = unconfirmedCount > 0 && reconcileActions.length > 0;
  const canResumeFromReconcile = reconcileActions.includes('discard_and_resume');
  const canAbortFromReconcile = reconcileActions.includes('abort');

  async function submitReconcile(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!reconcileAction || !detail.data || reconciling) return;
    setReconciling(true);
    setReconcileError(undefined);
    try {
      await api.reconcileJobLlmRequest(id, {
        expected_state_version: detail.data.state_version,
        action: reconcileAction,
      });
      setReconcileOpen(false);
      setReconcileAction(undefined);
      detail.retry();
      onChanged?.();
      notify?.(
        reconcileAction === 'discard_and_resume'
          ? `已丢弃任务 #${id} 的未确认请求并重新排队`
          : `已对账并终止任务 #${id}`,
        reconcileAction === 'discard_and_resume' ? 'green' : 'muted',
      );
    } catch (cause) {
      if (cause instanceof ApiRequestError && cause.status === 409) {
        detail.retry();
        setReconcileAction(undefined);
        setReconcileError('任务状态已变化，已刷新，请核对后重新决定。');
      } else {
        setReconcileError(errorMessage(cause));
      }
    } finally {
      setReconciling(false);
    }
  }

  async function retryNow() {
    setRetrying(true);
    setRetryError(undefined);
    try {
      await api.retryJob(id);
      notify?.(`已触发任务 #${id} 立即重试`, 'green');
      detail.retry();
      onChanged?.();
    } catch (error) {
      setRetryError(`立即重试失败 · ${errorMessage(error)}`);
    } finally {
      setRetrying(false);
    }
  }

  return (
    <Dialog drawer onClose={onClose} title={
      <span className="drawer-title">
        <span className="mono muted">#{job.id}</span>
        <span className="truncate" title={job.title}>{job.title}</span>
        <ReasoningBadge effort={job.reasoning_effort} />
        <JobState job={job} />
        {job.status === 'running' && !!job.active_workers?.length && (
          <span className="muted truncate" title={job.active_workers.join(', ')}>执行节点：{job.active_workers.join(', ')}</span>
        )}
      </span>
    }>
      <div className="drawer-toolbar">
        <div className="drawer-tabs" role="group" aria-label="任务详情">
          <button type="button" aria-pressed={tab === 'rounds'} onClick={() => setTab('rounds')}>逐轮成交明细</button>
          <button type="button" aria-pressed={tab === 'conversations'} onClick={() => setTab('conversations')}>对话记录</button>
          <button type="button" aria-pressed={tab === 'logs'} onClick={() => setTab('logs')}>实时日志流</button>
          <button type="button" aria-pressed={tab === 'config'} onClick={() => setTab('config')}>任务配置</button>
        </div>
        <span className="drawer-summary mono" title="边际成本 / 上限 · 累计花费 / 上限">
          <span className="muted">{durationLabel(job.window_secs)} </span><Costs job={job} usdToCny={usdToCny} marginal />
          <span className="muted"> · </span><Costs job={job} usdToCny={usdToCny} />
        </span>
      </div>
      <div className="drawer-body">
        <ErrorText message={retryError} />
        <ErrorText message={detail.error && `任务详情 · ${detail.error}`} retry={detail.retry} />
        {canReconcile && (
          <div className="surface settings-card toolbar" role="alert">
            <span className="amber">
              有 {unconfirmedCount} 笔模型请求未收到响应。请先核对服务商账单，确认是否已扣费。
            </span>
            <button
              type="button"
              className="button primary"
              disabled={reconciling}
              onClick={() => {
                setReconcileAction(undefined);
                setReconcileError(undefined);
                setReconcileOpen(true);
              }}
            >
              处理未确认请求
            </button>
          </div>
        )}
        <ErrorText message={job.error_message ?? undefined}
          retry={isJobRetrying(job) && !retrying ? () => void retryNow() : undefined} />
        {tab === 'rounds' && <RoundDetails id={id} usdToCny={usdToCny} />}
        {tab === 'conversations' && <ConversationView id={id} running={running} />}
        <LogStream id={id} active={tab === 'logs'} />
        {tab === 'config' && (
          <JobConfigTab
            job={job}
            configToml={detail.data?.config_toml}
            configLoading={detail.loading}
            usdToCny={usdToCny}
            onSaved={(updated) => {
              detail.update((previous) => ({ ...previous, ...updated }));
              onChanged?.();
              notify?.(`已更新任务 #${id} 熔断与预算配置`, 'green');
            }}
          />
        )}
      </div>
      {reconcileOpen && (
        <Dialog
          title={`处理任务 #${job.id} 的 ${unconfirmedCount} 笔请求`}
          busy={reconciling}
          onClose={() => setReconcileOpen(false)}
        >
          <form className="dialog-form" onSubmit={submitReconcile}>
            <div className="dialog-body form-stack">
              <p>两种操作都会把这 {unconfirmedCount} 笔未确认请求标记为已丢弃。已发生的费用不会退回。</p>
              {canResumeFromReconcile ? (
                <label className="form-stack">
                  <span>
                    <input
                      type="radio"
                      name="reconcile_action"
                      value="discard_and_resume"
                      checked={reconcileAction === 'discard_and_resume'}
                      disabled={reconciling}
                      onChange={() => setReconcileAction('discard_and_resume')}
                    />{' '}
                    丢弃并重新排队
                  </span>
                  <span className="amber">任务恢复后可能再次请求模型并产生费用。</span>
                </label>
              ) : (
                <p className="muted">当前课题已不在挖掘阶段，仅支持终止任务。</p>
              )}
              {canAbortFromReconcile && (
                <label className="form-stack">
                  <span>
                    <input
                      type="radio"
                      name="reconcile_action"
                      value="abort"
                      checked={reconcileAction === 'abort'}
                      disabled={reconciling}
                      onChange={() => setReconcileAction('abort')}
                    />{' '}
                    终止任务
                  </span>
                  <span className="muted">保留已保存的研究结果，任务将无法继续。</span>
                </label>
              )}
              <ErrorText message={reconcileError} />
            </div>
            <footer className="dialog-footer">
              <button type="button" className="button muted" disabled={reconciling} onClick={() => setReconcileOpen(false)}>
                返回
              </button>
              <button type="submit" className="button primary" disabled={!reconcileAction || reconciling}>
                {reconciling ? '处理中…' : '确认处理'}
              </button>
            </footer>
          </form>
        </Dialog>
      )}
    </Dialog>
  );
}
