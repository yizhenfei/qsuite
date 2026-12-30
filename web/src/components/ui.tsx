import { useEffect, useId, useRef, useState } from 'react';
import type { ReactNode } from 'react';
import { statuses } from './taskLabels';
import type { Job, JobStatus, PriceRates, TierRule, Weekday } from '../api/types';

type IconName = 'columns' | 'grip' | 'up' | 'down';

export function Icon({ name, size = 13 }: { name: IconName; size?: number }) {
  const paths: Record<IconName, ReactNode> = {
    columns: <><rect width="18" height="18" x="3" y="3" rx="2" /><path d="M9 3v18m6-18v18" /></>,
    grip: <path d="M9 5h.01M15 5h.01M9 12h.01M15 12h.01M9 19h.01M15 19h.01" />,
    up: <path d="M12 19V5m-6 6 6-6 6 6" />,
    down: <path d="M12 5v14m-6-6 6 6 6-6" />,
  };
  return (
    <svg aria-hidden="true" width={size} height={size} viewBox="0 0 24 24" fill="none"
      stroke="currentColor" strokeWidth={name === 'grip' ? 3 : 2}
      strokeLinecap="round" strokeLinejoin="round">
      {paths[name]}
    </svg>
  );
}

export function BrandMark({ size = 20 }: { size?: number }) {
  return (
    <svg className="brand-mark" aria-hidden="true" width={size} height={size} viewBox="0 0 64 64" fill="none">
      <path d="M 34 51 L 23 51 A 10 10 0 0 1 13 41 L 13 23 A 10 10 0 0 1 23 13 L 41 13 A 10 10 0 0 1 51 23 L 51 42"
        stroke="currentColor" strokeWidth="6.5" strokeLinecap="butt" strokeLinejoin="round" />
      <rect x="38.5" y="46.5" width="15.75" height="7.75" rx="1.5" fill="var(--red)" />
    </svg>
  );
}

export type Notify = (message: string, tone?: 'green' | 'amber' | 'red' | 'muted') => void;

type Reader<T> = (signal: AbortSignal) => Promise<T>;

export function useQuery<T>(
  read: Reader<T>,
  { refresh = 0, interval, errorRetryMs, enabled = true }: {
    refresh?: number;
    interval?: number | ((data: T) => number | undefined);
    errorRetryMs?: number;
    enabled?: boolean;
  } = {},
) {
  const [snapshot, setSnapshot] = useState<{ read: Reader<T>; data?: T; error?: string }>();
  const [retryCount, setRetryCount] = useState(0);
  useEffect(() => {
    if (!enabled) return;
    const controller = new AbortController();
    let timer: number | undefined;

    let delay = typeof interval === 'number' ? interval : undefined;
    async function load() {
      try {
        const data = await read(controller.signal);
        if (!controller.signal.aborted) {
          delay = typeof interval === 'function' ? interval(data) : interval;
          setSnapshot({ read, data });
        }
      } catch (error) {
        if (!controller.signal.aborted) {
          if (errorRetryMs !== undefined) delay = errorRetryMs;
          setSnapshot((previous) => ({
            read,
            data: previous?.read === read ? previous.data : undefined,
            error: errorMessage(error),
          }));
        }
      } finally {
        if (!controller.signal.aborted && delay !== undefined) {
          timer = window.setTimeout(load, delay);
        }
      }
    }

    void load();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [read, refresh, interval, errorRetryMs, enabled, retryCount]);

  const data = snapshot?.read === read ? snapshot.data : undefined;
  const error = snapshot?.read === read ? snapshot.error : undefined;
  return {
    data, error, loading: data === undefined && !error,
    retry: () => setRetryCount((count) => count + 1),
    update: (apply: (current: T) => T) => setSnapshot((previous) =>
      previous?.read === read && previous.data !== undefined ? { read, data: apply(previous.data) } : previous),
  };
}

export function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : String(error);
}

export function ErrorText({ message, retry }: { message?: string; retry?: () => void }) {
  if (!message) return null;
  return (
    <div className="error-text" role="alert">
      <span>{message}</span>
      {retry && <button type="button" className="text-button" onClick={retry}>重试</button>}
    </div>
  );
}

export function Empty({ children }: { children: ReactNode }) {
  return <div className="empty-state">{children}</div>;
}

export function Pagination({ page, hasNext, onChange }: {
  page: number;
  hasNext: boolean;
  onChange: (page: number) => void;
}) {
  if (!page && !hasNext) return null;
  return (
    <nav className="pagination" aria-label="分页">
      <button type="button" className="button" disabled={!page} onClick={() => onChange(page - 1)}>上一页</button>
      <span className="mono muted">{page + 1}</span>
      <button type="button" className="button" disabled={!hasNext} onClick={() => onChange(page + 1)}>下一页</button>
    </nav>
  );
}

export function Dialog({ title, children, onClose, busy, drawer, wide, closeOnBackdrop = Boolean(drawer) }: {
  title: ReactNode;
  children: ReactNode;
  onClose: () => void;
  busy?: boolean;
  drawer?: boolean;
  wide?: boolean;
  closeOnBackdrop?: boolean;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  useEffect(() => {
    const dialog = ref.current!;
    const trigger = document.activeElement;
    dialog.showModal();
    const autofocus = dialog.querySelector<HTMLElement>('[data-autofocus], [autofocus]');
    (autofocus ?? dialog).focus({ preventScroll: true });
    return () => {
      dialog.close();
      if (trigger instanceof HTMLElement && trigger.isConnected) trigger.focus();
    };
  }, []);

  return (
    <dialog ref={ref} tabIndex={-1} className={drawer ? (wide ? 'dialog drawer drawer-wide' : 'dialog drawer') : wide ? 'dialog dialog-wide' : 'dialog'}
      aria-labelledby={titleId}
      onCancel={(event) => { event.preventDefault(); if (!busy) onClose(); }}
      onClick={(event) => {
        if (!closeOnBackdrop || event.target !== event.currentTarget || busy) return;
        const bounds = event.currentTarget.getBoundingClientRect();
        if (event.clientX < bounds.left || event.clientX > bounds.right ||
            event.clientY < bounds.top || event.clientY > bounds.bottom) onClose();
      }}>
      <div className="dialog-panel max-h-[85vh] flex flex-col overflow-hidden">
        <header className="dialog-header shrink-0">
          <h2 id={titleId}>{title}</h2>
          <button type="button" className="text-button muted" onClick={onClose} disabled={busy}>关闭</button>
        </header>
        {children}
      </div>
    </dialog>
  );
}

export const jobStatusLabels: Record<JobStatus, string> = {
  running: statuses.running,
  queued: statuses.queued,
  completed: '成本熔断',
  cancelled: statuses.cancelled,
  failed: statuses.failed,
};

const jobStatusTone: Record<JobStatus, string> = {
  running: 'green', queued: 'muted', completed: 'amber', cancelled: 'muted', failed: 'red',
};

export function isJobRetrying(job: Job) {
  return job.status === 'running' && job.consecutive_failures > 0 && job.wait_reason === 'backoff' && job.stop_reason === null;
}

export function ReasoningBadge({ effort }: { effort?: string | null }) {
  const value = effort?.trim();
  if (!value || value.toLowerCase() === 'none') return null;
  return (
    <span className="reasoning-pill mono" title={`Reasoning Effort: ${value}`}>
      {value}
    </span>
  );
}

export function JobState({ job }: { job: Job }) {
  const retrying = isJobRetrying(job);
  const label = job.status === 'completed' && job.stop_reason === 'total_output_tokens_exceeded'
    ? 'Token熔断'
    : jobStatusLabels[job.status];
  return (
    <span className={`job-state ${retrying ? 'amber' : jobStatusTone[job.status]}`} title={job.error_message ?? job.stop_reason ?? undefined}>
      {job.status === 'running' && <span className="dot live" aria-hidden="true" />}
      {retrying ? `重试等待 (${job.consecutive_failures})` : label}
    </span>
  );
}

export const rateFields = {
  input_cache_hit_per_1m: 'Cache Hit',
  input_cache_miss_per_1m: 'Cache Miss',
  output_per_1m: 'Output',
} satisfies Record<keyof PriceRates, string>;

export const weekdays = {
  mon: '周一', tue: '周二', wed: '周三', thu: '周四', fri: '周五', sat: '周六', sun: '周日',
} satisfies Record<Weekday, string>;

export const weekdayOrder = Object.keys(weekdays) as Weekday[];

export function tierLabel(tier: string) {
  if (tier === 'peak') return '忙时';
  if (tier === 'off_peak') return '闲时';
  if (tier === 'standard') return '标准';
  if (tier === 'provider_reported') return '实计';
  return tier;
}

export function timeZoneLabel(offset: number) {
  const minutes = Math.abs(offset);
  const remainder = minutes % 60;
  return `UTC${offset < 0 ? '−' : '+'}${Math.floor(minutes / 60)}${remainder ? `:${String(remainder).padStart(2, '0')}` : ''}`;
}

export function weekdayLabel(days: Weekday[]) {
  const ordered = weekdayOrder.filter((day) => days.includes(day));
  if (ordered.length === 7) return '每天';
  if (ordered.join(',') === 'mon,tue,wed,thu,fri') return '周一至周五';
  if (ordered.join(',') === 'sat,sun') return '周末';
  return ordered.map((day) => weekdays[day]).join('、');
}

export function describeRule(rule: TierRule) {
  const windows = rule.windows.map(({ start, end }) => `${start}–${end}${end < start ? '（次日）' : ''}`);
  return `${weekdayLabel(rule.weekdays)} ${windows.join(', ')}${rule.exclude_cn_holidays ? '（法定节假日除外）' : ''}`;
}

const timestamp = new Intl.DateTimeFormat('zh-CN', { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' });
const clock = new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });

export function dateLabel(value: string | null, timeOnly = false) {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : (timeOnly ? clock : timestamp).format(date);
}

export function durationLabel(seconds: number) {
  if (!seconds) return '0m';
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const remainder = seconds % 60;
  return [hours && `${hours}h`, minutes && `${minutes}m`, remainder && `${remainder}s`].filter(Boolean).join(' ');
}

function decimalParts(value: string) {
  const [whole, fraction = ''] = value.split('.');
  return { units: BigInt(whole + fraction), precision: fraction.length };
}

function scaledCompare(left: string, right: string, leftMultiplier: bigint, rightMultiplier: bigint) {
  const a = decimalParts(left);
  const b = decimalParts(right);
  const precision = Math.max(a.precision, b.precision);
  return a.units * leftMultiplier * 10n ** BigInt(precision - a.precision)
    > b.units * rightMultiplier * 10n ** BigInt(precision - b.precision);
}

export function currencySymbol(currency: string) {
  const code = currency.trim().toUpperCase();
  return code === 'CNY' ? '¥' : code === 'USD' ? '$' : `${currency} `;
}

export function decimalText(value: string, minimum = 2) {
  const [whole, fraction = ''] = value.split('.');
  const padded = fraction.replace(/0+$/, '').padEnd(minimum, '0');
  return padded ? `${whole}.${padded}` : whole;
}

export function money(value: string, currency: string, minimum = 2) {
  return currencySymbol(currency) + decimalText(value, minimum);
}

export const DEFAULT_USD_TO_CNY = '6.68';

export function isUsd(currency: string) {
  return currency.trim().toUpperCase() === 'USD';
}

function cnyScaled(value: string, currency: string, usdToCny = DEFAULT_USD_TO_CNY, count = 1, decimals = 2) {
  const base = decimalParts(value);
  const rate = isUsd(currency) ? decimalParts(usdToCny) : { units: 1n, precision: 0 };
  const units = base.units * rate.units;
  const scale = 10n ** BigInt(decimals);
  const divisor = BigInt(count) * 10n ** BigInt(base.precision + rate.precision);
  return (units * 2n * scale + divisor) / (2n * divisor);
}

function cnyCents(value: string, currency: string, usdToCny = DEFAULT_USD_TO_CNY, count = 1) {
  return cnyScaled(value, currency, usdToCny, count, 2);
}

export function moneyInCny(
  value: string,
  currency: string,
  usdToCny = DEFAULT_USD_TO_CNY,
  count = 1,
  decimals = 2,
) {
  const scaled = cnyScaled(value, currency, usdToCny, count, decimals);
  const scale = 10n ** BigInt(decimals);
  return `¥${scaled / scale}.${String(scaled % scale).padStart(decimals, '0')}`;
}

export function modelCurrencyToCnyInput(value: string, currency: string, usdToCny = DEFAULT_USD_TO_CNY) {
  if (!isUsd(currency)) return decimalText(value, 2);
  const cents = cnyCents(value, currency, usdToCny, 1);
  return `${cents / 100n}.${String(cents % 100n).padStart(2, '0')}`;
}

export function cnyToUsd(cnyValue: string, usdToCny = DEFAULT_USD_TO_CNY, decimals = 4) {
  const cny = decimalParts(cnyValue);
  const rate = decimalParts(usdToCny);
  const scale = 10n ** BigInt(decimals);
  const numerator = cny.units * 10n ** BigInt(rate.precision + decimals);
  const denominator = rate.units * 10n ** BigInt(cny.precision);
  if (denominator === 0n) return '0';
  let scaled = (numerator * 2n + denominator) / (2n * denominator);
  if (scaled === 0n && cny.units > 0n) scaled = 1n;
  return `${scaled / scale}.${String(scaled % scale).padStart(decimals, '0')}`;
}

export function unitCostTone(
  totalCost: string,
  accepted: number,
  currency: string,
  usdToCny = DEFAULT_USD_TO_CNY,
) {
  const cents = cnyCents(totalCost, currency, usdToCny, accepted);
  if (cents > 300n) return 'red';
  if (cents >= 100n) return 'amber';
  if (cents >= 50n) return '';
  return 'green';
}

export function averageMoney(value: string, count: number, currency: string) {
  const { units, precision } = decimalParts(value);
  const divisor = BigInt(count) * 10n ** BigInt(precision);
  const cents = (units * 200n + divisor) / (2n * divisor);
  return `${currencySymbol(currency)}${cents / 100n}.${String(cents % 100n).padStart(2, '0')}`;
}

export function decimalInput(value: string, positive = false) {
  const trimmed = value.trim();
  if (!/^[0-9]+(?:\.[0-9]+)?$/.test(trimmed)) return false;
  return !positive || decimalParts(trimmed).units > 0n;
}

export function MarginalCost({ job, usdToCny }: { job: Job; usdToCny?: string }) {
  const { cost_per_factor, window_cost, window_accepted } = job.window;
  if (job.status === 'queued') return <span className="muted">—</span>;
  const limit = job.max_cost_per_factor;
  if (cost_per_factor === null) {
    return decimalParts(window_cost).units > 0n ? <strong className={limit ? 'red' : 'muted'}>∞</strong> : <span className="muted">热身中</span>;
  }
  const accepted = BigInt(window_accepted);
  const rate = usdToCny ?? DEFAULT_USD_TO_CNY;
  const convert = Boolean(usdToCny && isUsd(job.currency));
  const display = convert
    ? (accepted > 0n ? moneyInCny(window_cost, job.currency, rate, window_accepted) : moneyInCny(cost_per_factor, job.currency, rate))
    : (accepted > 0n ? averageMoney(window_cost, window_accepted, job.currency) : money(cost_per_factor, job.currency));
  const orig = accepted > 0n ? averageMoney(window_cost, window_accepted, job.currency) : money(cost_per_factor, job.currency);
  const hint = convert
    ? `近 ${durationLabel(job.window_secs)} · 原价 ${orig}（1 USD = ¥${rate}）`
    : `近 ${durationLabel(job.window_secs)} · ${money(cost_per_factor, job.currency)}`;
  if (limit === null) return <span title={hint}>{display}</span>;
  const exceeded = scaledCompare(window_cost, limit, 1n, accepted);
  const nearLimit = scaledCompare(window_cost, limit, 5n, 4n * accepted);
  return <span className={exceeded ? 'red strong' : nearLimit ? 'amber' : 'green'} title={hint}>{display}</span>;
}

export function Costs({ job, marginal = false, usdToCny }: { job: Job; marginal?: boolean; usdToCny?: string }) {
  const limit = marginal ? job.max_cost_per_factor : job.max_total_cost;
  const rate = usdToCny ?? DEFAULT_USD_TO_CNY;
  const convert = Boolean(usdToCny && isUsd(job.currency));
  const totalDisplay = convert ? moneyInCny(job.total_cost, job.currency, rate) : averageMoney(job.total_cost, 1, job.currency);
  const limitDisplay = limit === null ? '—' : (convert ? moneyInCny(limit, job.currency, rate) : averageMoney(limit, 1, job.currency));
  const hint = marginal
    ? undefined
    : convert
      ? `原价 ${money(job.total_cost, job.currency)}（1 USD = ¥${rate}）`
      : money(job.total_cost, job.currency);
  return (
    <span className="mono nowrap" title={hint}>
      {marginal ? <MarginalCost job={job} usdToCny={usdToCny} /> : totalDisplay}
      <span className="muted"> / {limitDisplay}</span>
    </span>
  );
}
