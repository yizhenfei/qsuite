import { useEffect, useRef, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { MarketDomain, StudyRecord, StudySegmentInput, StudyTemplate } from '../api/types';
import { Dialog, ErrorText, errorMessage, useQuery } from './ui';
import { UniverseSelect, universeCoverageText } from './UniverseSelect';
import { phases } from './study';
import { cryptoInstrumentOptions, cryptoIntervalOptions } from './crypto';
import { STUDY_FEE_INPUT_ATTRS, defaultStudyFeeBps, parseStudyFeeBps } from './studyFee';
import { execPriceLabel, isStockOnlyNeutralize, neutralizeLabel, neutralizeOptions } from './studyLabels';

const holdout = ['2025-01-02', null];
const validation = ['2023-01-03', '2024-12-31'];
const dates: Record<number, (string | null)[][]> = {
  2: [['2016-01-04', '2024-12-31'], holdout],
  3: [['2016-01-04', '2022-12-30'], validation, holdout],
  4: [['2016-01-04', '2020-12-31'], ['2021-01-04', '2022-12-30'], validation, holdout],
};
const cryptoDates: Record<number, (string | null)[][]> = {
  2: [['2020-01-01', '2024-12-31'], ['2025-01-01', null]],
  3: [['2020-01-01', '2022-12-31'], ['2023-01-01', '2024-12-31'], ['2025-01-01', null]],
  4: [['2020-01-01', '2021-12-31'], ['2022-01-01', '2023-12-31'], ['2024-01-01', '2024-12-31'], ['2025-01-01', null]],
};

function boundLabels(template: StudyTemplate, seq: number) {
  return phases
    .filter((p) => template.phases.some((b) => b.phase_kind === p.kind && b.segment_seq === seq))
    .map((p) => p.label)
    .join(' · ');
}

function phasesMatch(template: StudyTemplate, study: StudyRecord): boolean {
  if (template.phases.length !== study.phases.length) return false;
  const sig = (list: { phase_kind: string; segment_seq: number }[]) =>
    list.map((p) => `${p.phase_kind}:${p.segment_seq}`).sort().join(',');
  return sig(template.phases) === sig(study.phases);
}

function largeGapWarnings(segments: StudySegmentInput[]): string[] {
  const out: string[] = [];
  for (let i = 1; i < segments.length; i += 1) {
    const prevEnd = segments[i - 1].end_date;
    const curStart = segments[i].start_date;
    if (!prevEnd || !curStart) continue;
    const diffDays = Math.round((Date.parse(curStart) - Date.parse(prevEnd)) / 86_400_000);
    if (Number.isFinite(diffDays) && diffDays > 14) {
      out.push(`「${segments[i - 1].name}」与「${segments[i].name}」之间存在 ${diffDays} 天间隔`);
    }
  }
  return out;
}

const fallbackBenchmarks = [
  { id: '000300.SH', name: '沪深300' },
  { id: '000905.SH', name: '中证500' },
  { id: '000852.SH', name: '中证1000' },
  { id: '000016.SH', name: '上证50' },
];

export default function NewStudyModal({
  market = 'cn_a',
  initialStudy,
  onClose,
  onCreated,
}: {
  market?: MarketDomain;
  initialStudy?: StudyRecord;
  onClose: () => void;
  onCreated: (id: number) => void;
}) {
  const effectiveMarket = initialStudy?.market ?? market;
  const isCrypto = effectiveMarket === 'crypto';
  const templates = useQuery(api.studyTemplates);
  const universes = useQuery(api.miningUniverses, { enabled: !isCrypto });
  const benchmarks = useQuery(api.miningBenchmarks, { enabled: !isCrypto });
  const [template, setTemplate] = useState<StudyTemplate>();
  const [segments, setSegments] = useState<StudySegmentInput[]>([]);
  const [datesDirty, setDatesDirty] = useState(false);
  const [dateResetNotice, setDateResetNotice] = useState<string>();
  const initializedRef = useRef(false);

  const [universe, setUniverse] = useState(
    initialStudy?.universe ?? (isCrypto ? 'BTCUSDT-PERP.BINANCE' : 'all-stock'),
  );
  const [barInterval, setBarInterval] = useState(initialStudy?.bar_interval ?? '1h');
  const [feeBps, setFeeBps] = useState(
    String(initialStudy?.fee_bps ?? defaultStudyFeeBps(effectiveMarket)),
  );
  const [benchmark, setBenchmark] = useState(initialStudy?.benchmark ?? '000300.SH');
  const [neutralize, setNeutralize] = useState(initialStudy?.neutralize ?? 'sector');
  const [holdoutPolicy, setHoldoutPolicy] = useState<'frozen_last_fold' | 'rolling_continuation'>(
    initialStudy?.holdout_policy ?? 'frozen_last_fold',
  );
  const [ignoreWatermark, setIgnoreWatermark] = useState(
    Boolean(initialStudy?.ignore_discovery_watermark),
  );
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  const marketBenchmarks = benchmarks.data ?? [];
  const benchmarkOptions = marketBenchmarks.length > 0 ? marketBenchmarks : fallbackBenchmarks;
  const hasBenchmark = benchmarkOptions.some((item) => item.id === benchmark);
  const selectedUniverseHint = !isCrypto
    ? universeCoverageText(universes.data?.find((item) => item.id === universe))
    : undefined;
  const hasNonDefaultAdvanced = holdoutPolicy !== 'frozen_last_fold' || ignoreWatermark;
  const gapWarnings = largeGapWarnings(segments);

  function choose(item: StudyTemplate, preserveDates = false) {
    setTemplate(item);
    setError(undefined);
    if (preserveDates && datesDirty && segments.length === item.segments.length) {
      setDateResetNotice(undefined);
      setSegments(item.segments.map(({ name }, i) => ({
        name,
        start_date: segments[i].start_date,
        end_date: segments[i].end_date,
      })));
      return;
    }
    if (preserveDates && datesDirty && segments.length !== item.segments.length) {
      setDateResetNotice('已切换为新模板默认起止日期');
      setDatesDirty(false);
    } else {
      setDateResetNotice(undefined);
    }
    const table = isCrypto ? cryptoDates : dates;
    setSegments(item.segments.map(({ name }, i) => {
      const [start, end] = table[item.segments.length]?.[i] ?? [];
      return { name, start_date: start ?? '', end_date: end ?? null };
    }));
  }

  useEffect(() => {
    if (!templates.data?.length || initializedRef.current) return;
    initializedRef.current = true;
    if (initialStudy) {
      const matched = templates.data.find((t) => phasesMatch(t, initialStudy))
        ?? templates.data.find((t) => t.segments.length === initialStudy.segments.length)
        ?? templates.data.find((t) => t.is_default)
        ?? templates.data[0];
      setTemplate(matched);
      setSegments(initialStudy.segments.map((s) => ({
        name: s.name,
        start_date: s.start_date,
        end_date: s.end_date,
      })));
      setDatesDirty(true);
      return;
    }
    const item = templates.data.find((t) => t.is_default) ?? templates.data[0];
    if (item) choose(item, false);
  }, [templates.data, initialStudy]);

  function edit(index: number, patch: Pick<Partial<StudySegmentInput>, 'start_date' | 'end_date'>) {
    setDatesDirty(true);
    setDateResetNotice(undefined);
    setSegments(segments.map((s, i) => i === index ? { ...s, ...patch } : s));
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!template) return;
    const form = new FormData(event.currentTarget);
    const name = String(form.get('name')).trim();
    const description = String(form.get('description') ?? '').trim();
    if (!name) return setError('请填写课题名称');
    const parsedFee = parseStudyFeeBps(feeBps);
    if (!parsedFee.ok) return setError(parsedFee.error);
    for (const [i, segment] of segments.entries()) {
      if (segment.end_date && segment.start_date > segment.end_date) return setError(`「${segment.name}」结束日期早于起始日期`);
      if (i && segment.start_date <= segments[i - 1].end_date!) return setError(`「${segment.name}」须在上一段结束后开始`);
    }
    setBusy(true);
    setError(undefined);
    try {
      const study = await api.createStudy(isCrypto ? {
        market: 'crypto',
        bar_interval: barInterval,
        fee_bps: parsedFee.value,
        name,
        ...(description ? { description } : {}),
        universe,
        benchmark: 'BTCUSDT.BINANCE',
        neutralize: 'none',
        exec_price: String(form.get('price')),
        min_list_days: 0,
        ignore_discovery_watermark: ignoreWatermark,
        holdout_policy: holdoutPolicy,
        segments,
        phases: template.phases,
      } : {
        market: 'cn_a',
        fee_bps: parsedFee.value,
        name,
        ...(description ? { description } : {}),
        universe,
        benchmark: benchmark.trim(),
        neutralize,
        exec_price: String(form.get('price')),
        min_list_days: Number(form.get('days')),
        ignore_discovery_watermark: ignoreWatermark,
        holdout_policy: holdoutPolicy,
        segments,
        phases: template.phases,
      });
      onCreated(study.id);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog
      title={initialStudy ? `复制新建课题（基于 #${initialStudy.id}）` : isCrypto ? '新建加密货币课题' : '新建研究课题'}
      wide
      onClose={onClose}
      busy={busy}
    >
      <form className="dialog-form" onSubmit={submit}>
        <div className="dialog-body form-stack">
          <label htmlFor="new-study-name">
            课题名称 *
            <input
              id="new-study-name"
              name="name"
              data-autofocus
              autoFocus
              autoComplete="off"
              required
              defaultValue={initialStudy ? `${initialStudy.name} 副本` : ''}
              placeholder="例如：中证500 反转与流动性因子增强"
            />
          </label>
          <label htmlFor="new-study-description">
            课题说明（可选）
            <input
              id="new-study-description"
              name="description"
              autoComplete="off"
              defaultValue={initialStudy?.description ?? ''}
              placeholder="简述研究假设、因子方向或对比基线"
            />
          </label>
          {isCrypto ? (
            <div className="field-grid two">
              <label htmlFor="new-study-universe">
                交易标的
                <select id="new-study-universe" name="universe" value={universe} onChange={(e) => setUniverse(e.target.value)}>
                  {cryptoInstrumentOptions.map((o) => <option key={o.id} value={o.id}>{o.label}</option>)}
                </select>
              </label>
              <label htmlFor="new-study-interval">
                K 线周期
                <select id="new-study-interval" name="bar_interval" value={barInterval} onChange={(e) => setBarInterval(e.target.value)}>
                  {cryptoIntervalOptions.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
                </select>
              </label>
              <label htmlFor="new-study-price">
                成交价口径
                <select id="new-study-price" name="price" defaultValue={initialStudy?.exec_price ?? 'open'}>
                  {(['open', 'vwap'] as const).map((v) => <option key={v} value={v}>{execPriceLabel(v, 'crypto')}</option>)}
                </select>
              </label>
              <label htmlFor="new-study-fee" title="1 bps = 0.01%，默认 5 bps">
                单边手续费率 (bps)
                <input
                  id="new-study-fee"
                  name="fee_bps"
                  className="mono"
                  required
                  {...STUDY_FEE_INPUT_ATTRS}
                  value={feeBps}
                  onChange={(e) => setFeeBps(e.target.value)}
                />
              </label>
            </div>
          ) : (
            <div className="study-contract-grid">
              <div className="field-grid three">
                <label htmlFor="new-study-universe">
                  股票池
                  <UniverseSelect
                    id="new-study-universe"
                    name="universe"
                    hideHint
                    options={universes.data}
                    value={universe}
                    onChange={(value) => {
                      setUniverse(value);
                      if (value.endsWith('.SH') || value.endsWith('.SZ')) setBenchmark(value);
                      if (value === 'all-etf' && isStockOnlyNeutralize(neutralize)) setNeutralize('none');
                    }}
                  />
                </label>
                <label htmlFor="new-study-benchmark">
                  基准指数
                  <select
                    id="new-study-benchmark"
                    name="benchmark"
                    value={benchmark}
                    disabled={!benchmarks.data && !benchmarks.error}
                    onChange={(e) => setBenchmark(e.target.value)}
                  >
                    {!hasBenchmark && <option value={benchmark}>{benchmark}</option>}
                    {benchmarkOptions.map((item) => (
                      <option key={item.id} value={item.id}>{item.name}（{item.id}）</option>
                    ))}
                  </select>
                </label>
                <label htmlFor="new-study-neutralize">
                  中性化方式
                  <select id="new-study-neutralize" name="neutralize" value={neutralize} onChange={(e) => setNeutralize(e.target.value)}>
                    {neutralizeOptions.map((v) => (
                      <option key={v} value={v} disabled={universe === 'all-etf' && isStockOnlyNeutralize(v)}>
                        {neutralizeLabel(v)}
                      </option>
                    ))}
                  </select>
                </label>
              </div>
              {selectedUniverseHint && <span className="muted study-field-hint">{selectedUniverseHint}</span>}
              <div className="field-grid three">
                <label htmlFor="new-study-price">
                  成交价口径
                  <select id="new-study-price" name="price" defaultValue={initialStudy?.exec_price ?? 'open'}>
                    {(['open', 'vwap'] as const).map((v) => <option key={v} value={v}>{execPriceLabel(v, 'cn_a')}</option>)}
                  </select>
                </label>
                <label htmlFor="new-study-days">
                  最少上市天数
                  <input
                    id="new-study-days"
                    name="days"
                    className="mono"
                    required
                    type="number"
                    min={0}
                    defaultValue={initialStudy?.min_list_days ?? 60}
                  />
                </label>
                <label htmlFor="new-study-fee" title="1 bps = 0.01%，0 表示免佣基线">
                  单边手续费率 (bps)
                  <input
                    id="new-study-fee"
                    name="fee_bps"
                    className="mono"
                    required
                    {...STUDY_FEE_INPUT_ATTRS}
                    value={feeBps}
                    onChange={(e) => setFeeBps(e.target.value)}
                  />
                </label>
              </div>
            </div>
          )}
          {!isCrypto && <ErrorText message={universes.error} retry={universes.retry} />}
          {!isCrypto && <ErrorText message={benchmarks.error} retry={benchmarks.retry} />}
          <ErrorText message={templates.error} retry={templates.retry} />
          <div className="study-template-section">
            <span className="muted" id="study-template-heading">工作流模板</span>
            <div className="field-grid two" role="group" aria-labelledby="study-template-heading">
              {templates.data?.map((t) => (
                <button
                  type="button"
                  className="button study-template"
                  key={t.id}
                  aria-pressed={template?.id === t.id}
                  onClick={() => choose(t, true)}
                >
                  {t.name}
                </button>
              ))}
            </div>
            <span className="muted">{templates.loading ? '正在加载模板…' : template?.description}</span>
            {dateResetNotice && <span className="amber">{dateResetNotice}</span>}
            {template && segments.map((s, i) => (
              <div className="surface segment-fields" key={`${template.id}-${i}`}>
                <div className="segment-info">
                  <strong>{s.name}</strong>
                  <span className="muted">{boundLabels(template, i + 1)}</span>
                </div>
                <label htmlFor={`seg-start-${i}`}>
                  起始日期
                  <input
                    id={`seg-start-${i}`}
                    name={`seg_start_${i}`}
                    className="mono"
                    required
                    type="date"
                    value={s.start_date}
                    onChange={(e) => edit(i, { start_date: e.target.value })}
                  />
                </label>
                <label htmlFor={`seg-end-${i}`}>
                  结束日期{i === segments.length - 1 && '（可选）'}
                  <input
                    id={`seg-end-${i}`}
                    name={`seg_end_${i}`}
                    className="mono"
                    type="date"
                    required={i < segments.length - 1}
                    value={s.end_date ?? ''}
                    onChange={(e) => edit(i, { end_date: e.target.value || null })}
                  />
                </label>
              </div>
            ))}
            {gapWarnings.length > 0 && (
              <div className="study-warning amber">{gapWarnings.join('；')}，请确认是否符合预期。</div>
            )}
          </div>
          <details className="study-advanced" open={hasNonDefaultAdvanced || undefined}>
            <summary>高级契约设置</summary>
            <div className="study-advanced-body">
              <label htmlFor="new-study-holdout-policy">
                留出段合成策略
                <select
                  id="new-study-holdout-policy"
                  name="holdout_policy"
                  value={holdoutPolicy}
                  onChange={(e) => setHoldoutPolicy(e.target.value as 'frozen_last_fold' | 'rolling_continuation')}
                >
                  <option value="frozen_last_fold">末折冻结推理（默认）</option>
                  <option value="rolling_continuation">滚动续训推理</option>
                </select>
              </label>
              <label className="check-label" htmlFor="new-study-ignore-watermark">
                <input
                  id="new-study-ignore-watermark"
                  name="ignore_discovery_watermark"
                  type="checkbox"
                  checked={ignoreWatermark}
                  onChange={(e) => setIgnoreWatermark(e.target.checked)}
                />
                <span>忽略因子发现水印（关闭时间防火墙，慎用）</span>
              </label>
            </div>
          </details>
        </div>
        <footer className="dialog-footer study-footer">
          <ErrorText message={error} />
          <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
          <button className="button primary" disabled={!template || busy}>{busy ? '创建中…' : '创建课题'}</button>
        </footer>
      </form>
    </Dialog>
  );
}
