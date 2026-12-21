import { useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type { MarketDomain, MiningRangeDetail, MiningRangeRecord } from '../api/types';
import { marketLabels } from './crypto';
import { Dialog, ErrorText, errorMessage, useQuery } from './ui';
import { execPriceLabel, isStockOnlyNeutralize, neutralizeLabel, neutralizeOptions } from './studyLabels';

const cryptoBarIntervals = ['15m', '1h', '4h', '1d'];
const cnAIntervals = ['1d'];
const execPriceOptions = ['open', 'vwap'];

export default function MiningRangeModal({
  market,
  existing,
  onClose,
  onSaved,
}: {
  market: MarketDomain;
  existing?: MiningRangeDetail;
  onClose: () => void;
  onSaved: (record: MiningRangeRecord) => void;
}) {
  const isEdit = existing != null;
  const isLocked = existing?.is_locked ?? false;
  const initialMarket = existing?.range.market ?? market;
  const isCrypto = initialMarket === 'crypto';

  const universes = useQuery(api.miningUniverses, { enabled: !isCrypto && !isLocked });
  const benchmarks = useQuery(api.miningBenchmarks, { enabled: !isCrypto && !isLocked });

  const [name, setName] = useState(existing?.range.name ?? '');
  const [description, setDescription] = useState(existing?.range.description ?? '');
  const [universe, setUniverse] = useState(
    existing?.range.universe ?? (isCrypto ? 'BTCUSDT-PERP.BINANCE' : 'all-stock'),
  );
  const [benchmark, setBenchmark] = useState(
    existing?.range.benchmark ?? (isCrypto ? 'BTCUSDT-PERP.BINANCE' : '000300.SH'),
  );
  const [barInterval, setBarInterval] = useState(
    existing?.range.bar_interval ?? (isCrypto ? '1h' : '1d'),
  );
  const [feeBps, setFeeBps] = useState(String(existing?.range.fee_bps ?? (isCrypto ? 5 : 0)));
  const [minListDays, setMinListDays] = useState(String(existing?.range.min_list_days ?? (isCrypto ? 0 : 60)));
  const [neutralize, setNeutralize] = useState(existing?.range.neutralize ?? (isCrypto ? 'none' : 'sector'));
  const [execPrice, setExecPrice] = useState(existing?.range.exec_price ?? 'open');
  const [startDate, setStartDate] = useState(existing?.range.start_date ?? (isCrypto ? '2023-01-01' : '2016-01-04'));
  const [endDate, setEndDate] = useState(existing?.range.end_date ?? (isCrypto ? '2024-12-31' : '2022-12-30'));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(undefined);
    const trimmedName = name.trim();
    if (!trimmedName) return setError('请输入靶场名称');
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
    }

    setBusy(true);
    try {
      if (isEdit) {
        const updated = await api.updateMiningRange(existing.range.id, isLocked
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
            });
        onSaved(updated.range);
      } else {
        const created = await api.createMiningRange({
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
    <Dialog title={isEdit ? `编辑挖掘靶场 #${existing.range.id}` : `新建挖掘靶场（${marketLabels[initialMarket]}）`} wide busy={busy} onClose={onClose}>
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
                <span>标的池 {existing.range.universe}</span>
                <span>基准 {existing.range.benchmark}</span>
                <span>周期 {existing.range.bar_interval}</span>
                <span>手续费 {existing.range.fee_bps} bps</span>
                {!isCrypto && <span>中性化 {neutralizeLabel(existing.range.neutralize)}</span>}
                <span>成交价 {execPriceLabel(existing.range.exec_price)}</span>
                <span>窗口 {existing.range.start_date} ~ {existing.range.end_date}</span>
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
                    {execPriceOptions.map((p) => <option key={p} value={p}>{execPriceLabel(p)}</option>)}
                  </select>
                </label>
              </div>

              {!isCrypto && (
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
