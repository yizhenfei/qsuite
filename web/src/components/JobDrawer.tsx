import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import type { Job } from '../api/types';
import {
  Costs, Dialog, Empty, ErrorText, JobState, Pagination, dateLabel, durationLabel,
  errorMessage, money, tierLabel, useQuery,
} from './ui';

const pageSize = 50;
const compactTokens = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });

function RoundDetails({ id }: { id: number }) {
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
            <th scope="col">时段</th>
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
                  <td className={round.pricing_tier === 'off_peak' ? 'green' : 'muted'}>{tierLabel(round.pricing_tier)}</td>
                  <td className="numeric muted" title={tokens.join(' / ')}>
                    {tokens.map((value) => compactTokens.format(value).toLowerCase()).join(' / ')}
                  </td>
                  <td className={`numeric ${round.accepted ? 'green strong' : 'muted'}`}
                    title={`语法/G0 ${round.rejected_syntax} · Hash重复 ${round.hash_dup} · Gate1 ${round.gate1_failed} · Gate2 ${round.gate2_dup}`}>
                    +{round.accepted}/{round.generated}
                  </td>
                  <td className="numeric">{money(round.round_cost, round.currency, 4)}</td>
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

export default function JobDrawer({ initialJob, onClose }: { initialJob: Job; onClose: () => void }) {
  const id = initialJob.id;
  const [tab, setTab] = useState<'rounds' | 'logs'>('rounds');
  const readJob = useCallback((signal: AbortSignal) => api.job(id, signal), [id]);
  const detail = useQuery(readJob, { interval: 3000 });
  const job = detail.data ?? initialJob;

  return (
    <Dialog drawer onClose={onClose} title={
      <span className="drawer-title">
        <span className="mono muted">#{job.id}</span><span className="truncate" title={job.title}>{job.title}</span><JobState job={job} />
      </span>
    }>
      <div className="drawer-toolbar">
        <div className="drawer-tabs" role="group" aria-label="任务详情">
          <button type="button" aria-pressed={tab === 'rounds'} onClick={() => setTab('rounds')}>逐轮成交明细</button>
          <button type="button" aria-pressed={tab === 'logs'} onClick={() => setTab('logs')}>实时日志流</button>
        </div>
        <span className="drawer-summary mono" title="边际成本 / 上限 · 累计花费 / 上限">
          <span className="muted">{durationLabel(job.window_secs)} </span><Costs job={job} marginal />
          <span className="muted"> · </span><Costs job={job} />
        </span>
      </div>
      <div className="drawer-body">
        <ErrorText message={detail.error && `任务详情 · ${detail.error}`} retry={detail.retry} />
        <ErrorText message={job.error_message ?? undefined} />
        {tab === 'rounds' && <RoundDetails id={id} />}
        <LogStream id={id} active={tab === 'logs'} />
      </div>
    </Dialog>
  );
}
