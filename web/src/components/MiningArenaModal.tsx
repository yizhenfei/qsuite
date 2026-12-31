import { PeriodGateFields } from './PeriodGateFields';
import { parsePeriodGates, periodGateEntries, periodGateInputs, periodGateUpdate } from './periodGates';
import { StyleGateFields } from './StyleGateFields';
import { parseStyleGate, styleConstraints, styleInputs } from './styleGate';
import { useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { MarketDomain, MiningArenaDetail, MiningArenaRecord, PeriodGateConfig, StyleGateConfig } from '../api/types';
import { marketLabels } from './crypto';
import { Dialog, ErrorText, errorMessage, useQuery } from './ui';
import { execPriceLabel, isStockOnlyNeutralize, neutralizeLabel, neutralizeOptions } from './studyLabels';
import { ARENA_GATE_INPUT_ATTRS, parseArenaAdmissionGates } from './miningArenaForm';

const cryptoBarIntervals = ['15m', '1h', '4h', '1d'];
const cnAIntervals = ['1d'];
const execPriceOptions = ['open', 'vwap'];

export default function MiningArenaModal({
  market,
  existing,
  onClose,
  onSaved,
}: {
  market: MarketDomain;
  existing?: MiningArenaDetail;
  onClose: () => void;
  onSaved: (record: MiningArenaRecord) => void;
}) {
  const isEdit = existing != null;
  const isLocked = existing?.is_locked ?? false;
  const initialMarket = existing?.arena.market ?? market;
  const isCrypto = initialMarket === 'crypto';

  const universes = useQuery(api.miningUniverses, { enabled: !isCrypto && !isLocked });
  const benchmarks = useQuery(api.miningBenchmarks, { enabled: !isCrypto && !isLocked });

  const [name, setName] = useState(existing?.arena.name ?? '');
  const [description, setDescription] = useState(existing?.arena.description ?? '');
  const [universe, setUniverse] = useState(
    existing?.arena.universe ?? (isCrypto ? 'BTCUSDT-PERP.BINANCE' : 'all-stock'),
  );
  const [benchmark, setBenchmark] = useState(
    existing?.arena.benchmark ?? (isCrypto ? 'BTCUSDT-PERP.BINANCE' : '000300.SH'),
  );
  const [barInterval, setBarInterval] = useState(
    existing?.arena.bar_interval ?? (isCrypto ? '1h' : '1d'),
  );
  const [feeBps, setFeeBps] = useState(String(existing?.arena.fee_bps ?? (isCrypto ? 5 : 0)));
  const [minListDays, setMinListDays] = useState(String(existing?.arena.min_list_days ?? (isCrypto ? 0 : 60)));
  const [neutralize, setNeutralize] = useState(existing?.arena.neutralize ?? (isCrypto ? 'none' : 'sector'));
  const [execPrice, setExecPrice] = useState(existing?.arena.exec_price ?? 'open');
  const [startDate, setStartDate] = useState(existing?.arena.start_date ?? (isCrypto ? '2023-01-01' : '2016-01-04'));
  const [endDate, setEndDate] = useState(existing?.arena.end_date ?? (isCrypto ? '2024-12-31' : '2022-12-30'));
  const [icHorizon, setIcHorizon] = useState(String(existing?.arena.ic_horizon ?? 1));
  const [maxTurnover, setMaxTurnover] = useState(
    existing?.arena.max_two_sided_turnover != null ? String(existing.arena.max_two_sided_turnover) : '',
  );
  const [minMarginBps, setMinMarginBps] = useState(
    existing?.arena.min_margin_bps != null ? String(existing.arena.min_margin_bps) : '',
  );
  const [minRankAutocorr, setMinRankAutocorr] = useState(
    existing?.arena.min_rank_autocorr_1d != null ? String(existing.arena.min_rank_autocorr_1d) : '',
  );
  const [minRankIc, setMinRankIc] = useState(
    existing?.arena.min_rank_ic != null ? String(existing.arena.min_rank_ic) : '',
  );
  const [minRankIcAnnIr, setMinRankIcAnnIr] = useState(
    existing?.arena.min_rank_ic_ann_ir != null ? String(existing.arena.min_rank_ic_ann_ir) : '',
  );
  const [periods, setPeriods] = useState(() => periodGateInputs(existing?.arena));
  const [style, setStyle] = useState(() => styleInputs(existing?.arena));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const trimmedName = name.trim();
    if (!trimmedName) return setError('请输入靶场名称');
    const parsedIcHorizon = isCrypto ? 1 : Number(icHorizon);
    let parsedMaxTurnover: number | null = null;
    let parsedMinMarginBps: number | null = null;
    let parsedMinRankAutocorr: number | null = null;
    let parsedMinRankIc: number | null = null;
    let parsedMinRankIcAnnIr: number | null = null;
    let parsedPeriods: PeriodGateConfig = {};
    let parsedStyle: StyleGateConfig = {};
    if (!isLocked) {
      if (!startDate || !endDate) return setError('挖掘靶场必须指定闭合时间窗（起止日期均必填）');
      if (startDate > endDate) return setError('起始日期不能晚于截止日期');
      if (!universe.trim() || !benchmark.trim()) return setError('请填写股票池/标的与基准');
      const parsedFee = Number(feeBps);
      if (!Number.isFinite(parsedFee) || parsedFee < 0) return setError('单边手续费率须为非负数值');
      const parsedDays = Number(minListDays);
      if (!isCrypto && (!Number.isInteger(parsedDays) || parsedDays < 0)) {
        return setError('最小上市天数须为非负整数');
      }
      if (!isCrypto) {
        if (parsedIcHorizon !== 1 && parsedIcHorizon !== 5) {
          return setError('主准入周期仅支持 1d 或 5d');
        }
        const gates = parseArenaAdmissionGates({
          maxTurnover,
          minMarginBps,
          minRankAutocorr,
          minRankIc,
          minRankIcAnnIr,
        });
        if (!gates.ok) return setError(gates.error);
        const periodLimits = parsePeriodGates(periods);
        if (!periodLimits.ok) return;
        parsedPeriods = periodLimits.value;
        const limits = parseStyleGate(style, universe, isEdit);
        if (!limits.ok) return;
        parsedStyle = limits.value;
        parsedMaxTurnover = gates.value.max_two_sided_turnover;
        parsedMinMarginBps = gates.value.min_margin_bps;
        parsedMinRankAutocorr = gates.value.min_rank_autocorr_1d;
        parsedMinRankIc = gates.value.min_rank_ic;
        parsedMinRankIcAnnIr = gates.value.min_rank_ic_ann_ir;
      }
    }

    setBusy(true);
    try {
      if (isEdit) {
        const updated = await api.updateMiningArena(existing.arena.id, isLocked
          ? { name: trimmedName, description: description.trim() }
          : {
              name: trimmedName,
              description: description.trim(),
              bar_interval: barInterval,
              fee_bps: Number(feeBps),
              universe: universe.trim(),
              benchmark: benchmark.trim(),
              min_list_days: isCrypto ? 0 : Number(minListDays),
              neutralize: isCrypto ? 'none' : neutralize,
              exec_price: execPrice,
              start_date: startDate,
              end_date: endDate,
              ...(isCrypto ? {} : {
                ...parsedStyle,
                ...periodGateUpdate(parsedPeriods, existing.arena),
                ic_horizon: parsedIcHorizon,
                max_two_sided_turnover: parsedMaxTurnover,
                min_margin_bps: parsedMinMarginBps,
                min_rank_autocorr_1d: parsedMinRankAutocorr,
                min_rank_ic: parsedMinRankIc,
                min_rank_ic_ann_ir: parsedMinRankIcAnnIr,
              }),
            });
        onSaved(updated.arena);
      } else {
        const created = await api.createMiningArena({
          market: initialMarket,
          bar_interval: barInterval,
          fee_bps: Number(feeBps),
          name: trimmedName,
          description: description.trim(),
          universe: universe.trim(),
          benchmark: benchmark.trim(),
          min_list_days: isCrypto ? 0 : Number(minListDays),
          neutralize: isCrypto ? 'none' : neutralize,
          exec_price: execPrice,
          start_date: startDate,
          end_date: endDate,
          ...(isCrypto ? {} : {
            ...parsedStyle,
            ...parsedPeriods,
            ic_horizon: parsedIcHorizon,
            max_two_sided_turnover: parsedMaxTurnover ?? undefined,
            min_margin_bps: parsedMinMarginBps ?? undefined,
            min_rank_autocorr_1d: parsedMinRankAutocorr ?? undefined,
            min_rank_ic: parsedMinRankIc ?? undefined,
            min_rank_ic_ann_ir: parsedMinRankIcAnnIr ?? undefined,
          }),
        });
        onSaved(created);
      }
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  const universeOptions = universes.data ?? [];
  const benchmarkOptions = benchmarks.data ?? [];

  return (
    <Dialog title={isEdit ? `编辑挖掘靶场 #${existing.arena.id}` : `新建挖掘靶场（${marketLabels[initialMarket]}）`} wide busy={busy} onClose={onClose}>
      <form className="dialog-form" onSubmit={submit}>
        <div className="dialog-body form-stack">
          <div className="field-grid two">
            <label>靶场名称 *
              <input value={name} required placeholder={isCrypto ? '如：BTC永续_1h_2023_2024' : '如：全A量价_2016_2022'}
                onChange={(e) => setName(e.target.value)} />
            </label>
            <label>市场域
              <input value={marketLabels[initialMarket]} disabled />
            </label>
          </div>
          <label>用途说明（可选）
            <textarea rows={2} value={description} onChange={(e) => setDescription(e.target.value)}
              placeholder="说明该靶场服务的下游课题或口径约定" />
          </label>

          {isLocked && existing ? (
            <div className="surface factor-card">
              <div className="muted" style={{ marginBottom: 6 }}>
                该靶场已产生任务或因子记录，口径与闭合区间锁定只读，保障跨模型对比公平与发现水印一致。
              </div>
              <div className="mono" style={{ display: 'flex', flexWrap: 'wrap', gap: '8px 18px' }}>
                <span>标的池 {existing.arena.universe}</span>
                <span>基准 {existing.arena.benchmark}</span>
                <span>周期 {existing.arena.bar_interval}</span>
                <span>手续费 {existing.arena.fee_bps} bps</span>
                {!isCrypto && <span>中性化 {neutralizeLabel(existing.arena.neutralize)}</span>}
                <span>成交价 {execPriceLabel(existing.arena.exec_price, existing.arena.market)}</span>
                <span>窗口 {existing.arena.start_date} ~ {existing.arena.end_date}</span>
                {!isCrypto && (existing.arena.ic_horizon ?? 1) !== 1 && (
                  <span>主准入周期 {existing.arena.ic_horizon}d</span>
                )}
                {existing.arena.max_two_sided_turnover != null && (
                  <span>最大双边换手 {existing.arena.max_two_sided_turnover}</span>
                )}
                {existing.arena.min_margin_bps != null && (
                  <span>最低单位换手收益 {existing.arena.min_margin_bps} bps</span>
                )}
                {existing.arena.min_rank_autocorr_1d != null && (
                  <span>最低 1 日秩自相关 {existing.arena.min_rank_autocorr_1d}</span>
                )}
                {!isCrypto && periodGateEntries(existing.arena).map(([label, value]) =>
                  <span key={label}>{label} {value}</span>)}
                {styleConstraints(existing.arena).map((text) => <span key={text}>{text}</span>)}
                {existing.arena.min_rank_ic != null && (
                  <span>最低主周期 RankIC {existing.arena.min_rank_ic}</span>
                )}
                {existing.arena.min_rank_ic_ann_ir != null && (
                  <span>最低主周期年化 RankIC IR {existing.arena.min_rank_ic_ann_ir}</span>
                )}
              </div>
            </div>
          ) : (
            <>
              <div className="field-grid two">
                {isCrypto ? (
                  <>
                    <label>交易标的（规范 ID）*
                      <input className="mono" value={universe} required placeholder="BTCUSDT-PERP.BINANCE"
                        onChange={(e) => setUniverse(e.target.value)} />
                    </label>
                    <label>基准标的（规范 ID）*
                      <input className="mono" value={benchmark} required placeholder="BTCUSDT-PERP.BINANCE"
                        onChange={(e) => setBenchmark(e.target.value)} />
                    </label>
                  </>
                ) : (
                  <>
                    <label>股票池 *
                      {universeOptions.length ? (
                        <select value={universe} onChange={(e) => {
                          const next = e.target.value;
                          setUniverse(next);
                          if (next === 'all-etf' && isStockOnlyNeutralize(neutralize)) setNeutralize('market');
                        }}>
                          {!universeOptions.some((u) => u.id === universe) && <option value={universe}>{universe}</option>}
                          {universeOptions.map((u) => <option key={u.id} value={u.id}>{u.name} ({u.id})</option>)}
                        </select>
                      ) : (
                        <input className="mono" value={universe} required onChange={(e) => {
                          const next = e.target.value;
                          setUniverse(next);
                          if (next === 'all-etf' && isStockOnlyNeutralize(neutralize)) setNeutralize('market');
                        }} />
                      )}
                    </label>
                    <label>基准指数 *
                      {benchmarkOptions.length ? (
                        <select value={benchmark} onChange={(e) => setBenchmark(e.target.value)}>
                          {!benchmarkOptions.some((b) => b.id === benchmark) && <option value={benchmark}>{benchmark}</option>}
                          {benchmarkOptions.map((b) => <option key={b.id} value={b.id}>{b.name} ({b.id})</option>)}
                        </select>
                      ) : (
                        <input className="mono" value={benchmark} required onChange={(e) => setBenchmark(e.target.value)} />
                      )}
                    </label>
                  </>
                )}
              </div>

              <div className="field-grid three">
                <label>K 线周期
                  <select value={barInterval} onChange={(e) => setBarInterval(e.target.value)}>
                    {(isCrypto ? cryptoBarIntervals : cnAIntervals).map((iv) => (
                      <option key={iv} value={iv}>{iv}</option>
                    ))}
                  </select>
                </label>
                <label>单边手续费 (bps)
                  <input className="mono" type="number" min="0" step="any" value={feeBps}
                    onChange={(e) => setFeeBps(e.target.value)} />
                </label>
                <label>成交价口径
                  <select value={execPrice} onChange={(e) => setExecPrice(e.target.value)}>
                    {execPriceOptions.map((p) => <option key={p} value={p}>{execPriceLabel(p, market)}</option>)}
                  </select>
                </label>
              </div>

              {!isCrypto && (
                <>
                  <div className="field-grid two">
                    <label>中性化方式
                      <select value={neutralize} onChange={(e) => setNeutralize(e.target.value)}>
                        {neutralizeOptions.map((n) => (
                          <option key={n} value={n} disabled={universe === 'all-etf' && isStockOnlyNeutralize(n)}>
                            {neutralizeLabel(n)}
                          </option>
                        ))}
                      </select>
                    </label>
                    <label>最小上市天数
                      <input className="mono" type="number" min="0" step="1" value={minListDays}
                        onChange={(e) => setMinListDays(e.target.value)} />
                    </label>
                  </div>
                  <div className="field-grid three">
                    <label>主准入周期
                      <select value={icHorizon} onChange={(e) => setIcHorizon(e.target.value)}>
                        <option value="1">1d</option>
                        <option value="5">5d</option>
                      </select>
                    </label>
                    <label>最低主周期 RankIC（可选）
                      <input className="mono" {...ARENA_GATE_INPUT_ATTRS.minRankIc}
                        value={minRankIc} onChange={(e) => setMinRankIc(e.target.value)} />
                    </label>
                    <label>最低主周期年化 RankIC IR（可选）
                      <input className="mono" {...ARENA_GATE_INPUT_ATTRS.minRankIcAnnIr}
                        value={minRankIcAnnIr} onChange={(e) => setMinRankIcAnnIr(e.target.value)} />
                    </label>
                  </div>
                  <div className="field-grid three">
                    <label>最大双边换手（可选）
                      <input className="mono" {...ARENA_GATE_INPUT_ATTRS.maxTurnover}
                        value={maxTurnover} onChange={(e) => setMaxTurnover(e.target.value)} />
                    </label>
                    <label>最低单位换手收益 bps（可选）
                      <input className="mono" {...ARENA_GATE_INPUT_ATTRS.minMarginBps}
                        value={minMarginBps} onChange={(e) => setMinMarginBps(e.target.value)} />
                    </label>
                    <label>最低 1 日秩自相关（可选）
                      <input className="mono" {...ARENA_GATE_INPUT_ATTRS.minRankAutocorr}
                        value={minRankAutocorr} onChange={(e) => setMinRankAutocorr(e.target.value)} />
                    </label>
                  </div>
                  <PeriodGateFields values={periods} onChange={setPeriods} />
                  <StyleGateFields values={style} onChange={setStyle} universe={universe} />
                </>
              )}

              <div className="field-grid two">
                <label>起始日期（必填）*
                  <input className="mono" type="date" required value={startDate}
                    onChange={(e) => setStartDate(e.target.value)} />
                </label>
                <label>截止日期（必填闭合）*
                  <input className="mono" type="date" required value={endDate}
                    onChange={(e) => setEndDate(e.target.value)} />
                </label>
              </div>
              <p className="muted">
                挖掘靶场强制使用闭合时间窗，其产出因子会自动记录发现截止水印，保护下游课题验证与留出段零泄露。
              </p>
            </>
          )}
          <ErrorText message={error} />
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button muted" disabled={busy} onClick={onClose}>取消</button>
          <button type="submit" className="button primary" disabled={busy}>
            {busy ? '保存中…' : isEdit ? '保存修改' : '创建靶场'}
          </button>
        </footer>
      </form>
    </Dialog>
  );
}
