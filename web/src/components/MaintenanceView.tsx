import { useCallback, useEffect, useState } from 'react';
import { api } from '../api/client';
import type { EventStatus, MaintenanceEvent, ModelSchedule, PriceRates, PricingDiff, PricingEventPayload, TierRule } from '../api/types';
import {
  Empty, ErrorText, Pagination, dateLabel, decimalText, errorMessage, money, rateFields,
  tierLabel, timeZoneLabel, useQuery, weekdayOrder, weekdays,
} from './ui';
import type { Notify } from './ui';

const filters = {
  pending: '待确认', verified: '自动核验', approved: '已生效', rejected: '已驳回', superseded: '已取代', resolved: '已关闭', all: '全部',
};
const storageAlerts = new Set(['disk_low_space', 'backup_failed', 'db_integrity_error', 'storage_alert']);
type Filter = keyof typeof filters;
const pageSize = 30;
const rateKeys = Object.keys(rateFields) as (keyof PriceRates)[];

function weeklyIntervals(rule: TierRule) {
  const dayMinutes = 24 * 60;
  const weekMinutes = 7 * dayMinutes;
  const asMinutes = (time: string) => Number(time.slice(0, 2)) * 60 + Number(time.slice(3));
  return rule.weekdays.flatMap((day) => rule.windows.flatMap(({ start, end }) => {
    const base = weekdayOrder.indexOf(day) * dayMinutes;
    const from = base + asMinutes(start);
    const to = base + asMinutes(end) + (end < start ? dayMinutes : 0);
    return to > weekMinutes ? [[from, weekMinutes], [0, to - weekMinutes]] : [[from, to]];
  }));
}

function canonicalRules(schedule: ModelSchedule) {
  const encoder = new TextEncoder();
  const remaining = schedule.override_rules.map((rule) => {
    const normalized = {
      name: rule.name,
      weekdays: weekdayOrder.filter((day) => rule.weekdays.includes(day)),
      exclude_cn_holidays: rule.exclude_cn_holidays,
      windows: [...rule.windows].sort((a, b) => (a.start + a.end).localeCompare(b.start + b.end)),
      rates: {
        input_cache_hit_per_1m: decimalText(rule.rates.input_cache_hit_per_1m, 0),
        input_cache_miss_per_1m: decimalText(rule.rates.input_cache_miss_per_1m, 0),
        output_per_1m: decimalText(rule.rates.output_per_1m, 0),
      },
    };
    return { rule, key: encoder.encode(JSON.stringify(normalized)), intervals: weeklyIntervals(rule) };
  });
  const overlaps = (a: typeof remaining[number], b: typeof remaining[number]) =>
    a.intervals.some(([start, end]) => b.intervals.some(([from, to]) => Math.max(start, from) < Math.min(end, to)));
  const earlierKey = (a: Uint8Array, b: Uint8Array) => {
    for (let i = 0; i < Math.min(a.length, b.length); i++) {
      if (a[i] !== b[i]) return a[i] < b[i];
    }
    return a.length < b.length;
  };
  const result: TierRule[] = [];
  while (remaining.length) {
    let next = 0;
    for (let i = 1; i < remaining.length; i++) {
      if (earlierKey(remaining[i].key, remaining[next].key) &&
          !remaining.slice(0, i).some((earlier) => overlaps(earlier, remaining[i]))) next = i;
    }
    result.push(remaining.splice(next, 1)[0].rule);
  }
  return result;
}

function diffTier(field: string, schedule?: ModelSchedule) {
  if (!schedule) return undefined;
  if (field === 'default_tier_name' || field.startsWith('default_tier.')) return tierLabel(schedule.default_tier_name);
  const ruleIndex = /^override_rules\[(\d+)\]/.exec(field)?.[1];
  if (ruleIndex === undefined) return undefined;
  const rule = schedule.override_rules[Number(ruleIndex)];
  return rule ? tierLabel(rule.name) : undefined;
}

function diffField(field: string, rate?: keyof PriceRates) {
  if (rate) return rateFields[rate];
  if (field === 'model') return '模型报价';
  if (field === 'currency') return '币种';
  if (field === 'timezone_offset_minutes') return '时区';
  if (field === 'default_tier_name' || field.endsWith('.name')) return '时段名称';
  if (field === 'override_rules') return '覆盖规则';
  if (field.includes('.weekdays')) return '适用日期';
  if (field.includes('.windows')) {
    if (field.endsWith('.start')) return '开始时间';
    if (field.endsWith('.end')) return '结束时间';
    return '时间区间';
  }
  if (field.endsWith('.exclude_cn_holidays')) return '排除中国法定节假日';
  return field;
}

function DiffValue({ value, diff, schedule, rate }: {
  value: string;
  diff: PricingDiff;
  schedule?: ModelSchedule;
  rate?: keyof PriceRates;
}) {
  if (!value) return '—';
  const field = diff.field;
  if (rate && schedule) return money(value, schedule.currency);
  if (field === 'timezone_offset_minutes') return timeZoneLabel(Number(value));
  if (field === 'default_tier_name' || field.endsWith('.name')) return tierLabel(value);
  if (field.endsWith('.exclude_cn_holidays')) return value === 'true' ? '是' : '否';
  if (field.includes('.weekdays')) {
    const day = weekdayOrder.find((item) => item === value);
    if (day) return weekdays[day];
  }
  const isModelSchedule = field === 'model' && (diff.change_kind === 'added' || diff.change_kind === 'removed');
  if (isModelSchedule || field === 'override_rules' || /^override_rules\[\d+\]\.(weekdays|windows)$/.test(field)) {
    let data: unknown;
    try {
      data = JSON.parse(value);
    } catch {
      return value;
    }
    const label = field === 'model' && schedule
      ? [schedule.currency, ...schedule.override_rules.map((rule) => tierLabel(rule.name)), tierLabel(schedule.default_tier_name)].join(' · ')
      : `${Array.isArray(data) ? data.length : ''} 项详情`;
    return <details className="diff-value"><summary>{label}</summary><pre>{JSON.stringify(data, null, 2)}</pre></details>;
  }
  return value;
}

function isPricingPayload(payload: MaintenanceEvent['payload']): payload is PricingEventPayload {
  return payload !== null && typeof payload === 'object' && !Array.isArray(payload)
    && Array.isArray(payload.before) && Array.isArray(payload.after) && Array.isArray(payload.diffs);
}

function DiffTable({ payload }: { payload: PricingEventPayload }) {
  const { diffs, before, after } = payload;
  const indexSchedules = (schedules: ModelSchedule[]) => new Map(schedules.map((schedule) => [
    schedule.model, { ...schedule, override_rules: canonicalRules(schedule) },
  ]));
  const oldSchedules = indexSchedules(before);
  const newSchedules = indexSchedules(after);
  return (
    <div className="table-scroll">
      <table className="data-table diff-table mono" aria-label="报价变动明细">
        <thead><tr>
          <th scope="col">模型</th><th scope="col">时段 / 字段</th>
          <th scope="col" className="numeric">原值</th><th scope="col" className="numeric">新值</th>
        </tr></thead>
        <tbody>
          {diffs.map((diff) => {
            const previous = oldSchedules.get(diff.model);
            const current = newSchedules.get(diff.model);
            const oldTier = diffTier(diff.field, previous);
            const newTier = diffTier(diff.field, current);
            const tier = oldTier && newTier && oldTier !== newTier ? `${oldTier} → ${newTier}` : oldTier ?? newTier;
            const rate = rateKeys.find((key) => diff.field.endsWith(`.${key}`));
            return (
              <tr key={`${diff.model}\u0000${diff.field}`}>
                <td>{diff.model}</td>
                <td className="muted" title={diff.field}>{tier && `${tier} · `}{diffField(diff.field, rate)}</td>
                <td className="numeric diff-old muted"><DiffValue value={diff.old_value} diff={diff} schedule={previous} rate={rate} /></td>
                <td className="numeric diff-new green strong"><DiffValue value={diff.new_value} diff={diff} schedule={current} rate={rate} /></td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

export default function MaintenanceView({ tab, onTabChange, refreshStatus, notify }: {
  tab: Filter;
  onTabChange: (tab: Filter) => void;
  refreshStatus: () => void;
  notify: Notify;
}) {
  const filter = tab;
  const [page, setPage] = useState(0);
  const [revision, setRevision] = useState(0);
  const [resolving, setResolving] = useState<number>();
  const [actionError, setActionError] = useState<string>();

  useEffect(() => {
    setPage(0);
    setActionError(undefined);
  }, [tab]);
  const readEvents = useCallback((signal: AbortSignal) =>
    api.events(filter === 'all' ? undefined : filter, pageSize + 1, page * pageSize, signal), [filter, page]);
  const events = useQuery(readEvents, { refresh: revision, interval: 15000 });
  const items = events.data?.slice(0, pageSize) ?? [];

  async function resolve(id: number, action: 'approve' | 'reject') {
    setResolving(id);
    setActionError(undefined);
    try {
      const event = await api.resolveEvent(id, action);
      notify(`事件 #${event.id} ${filters[event.status]}`, action === 'approve' ? 'green' : 'muted');
    } catch (cause) {
      setActionError(`事件 #${id} · ${errorMessage(cause)}`);
    } finally {
      setResolving(undefined);
      setRevision((value) => value + 1);
      refreshStatus();
    }
  }

  function selectFilter(next: EventStatus | 'all') {
    onTabChange(next);
    setPage(0);
    setActionError(undefined);
  }

  return (
    <section className="view" aria-label="维护事件">
      <div className="toolbar">
        <div className="filter-list" role="group" aria-label="事件状态">
          {(Object.keys(filters) as Filter[]).map((item) => (
            <button type="button" key={item} className={`filter ${filter === item ? 'selected' : ''}`}
              aria-pressed={filter === item} onClick={() => selectFilter(item)}>{filters[item]}</button>
          ))}
        </div>
      </div>
      <ErrorText message={events.error && `维护事件 · ${events.error}`} retry={events.retry} />
      <ErrorText message={actionError} />
      {!items.length && <div className="surface"><Empty>
        {events.loading ? '正在加载事件…' : events.error ? '维护事件暂不可用' : '暂无事件'}
      </Empty></div>}
      {items.map((event) => {
        const isPricingChange = event.event_type === 'pricing_change';
        const pendingAlert = event.status === 'pending' && storageAlerts.has(event.event_type);
        const pricingPayload = isPricingChange && isPricingPayload(event.payload) ? event.payload : undefined;
        const resolutionNote = !isPricingChange && event.event_type !== 'pricing_check' && event.resolution_note;
        return (
          <article className="surface event-card" key={event.id} aria-busy={resolving === event.id}>
            <header className="event-header">
              <div className="event-title">
                <span className="mono muted">#{event.id}</span><h2>{event.title}</h2>
                <time className="mono muted" title={event.created_at} dateTime={event.created_at}>{dateLabel(event.created_at)}</time>
              </div>
              {pendingAlert ? (
                <button type="button" className="button" disabled={resolving !== undefined}
                  onClick={() => void resolve(event.id, 'approve')}>确认关闭</button>
              ) : isPricingChange && event.status === 'pending' ? (
                <div className="row-buttons">
                  <button type="button" className="button muted" disabled={resolving !== undefined} onClick={() => void resolve(event.id, 'reject')}>驳回</button>
                  <button type="button" className="button success" disabled={resolving !== undefined} onClick={() => void resolve(event.id, 'approve')}>确认生效</button>
                </div>
              ) : event.status === 'verified' ? <span className="green">自动核验 · 无需确认</span> : <span className="muted">{filters[event.status]}</span>}
            </header>
            {pricingPayload?.diffs.length ? <DiffTable payload={pricingPayload} /> : (
              <div className="event-summary muted">
                <div className="event-diagnostics">{event.summary}</div>
                {pendingAlert && <div>确认仅关闭本次告警。下次巡检若仍有异常，将再次告警。</div>}
                {resolutionNote && <div>{resolutionNote}</div>}
              </div>
            )}
          </article>
        );
      })}
      <Pagination page={page} hasNext={(events.data?.length ?? 0) > pageSize} onChange={setPage} />
    </section>
  );
}
