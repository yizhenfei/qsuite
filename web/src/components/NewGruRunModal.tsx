import { PeriodGateFields } from './PeriodGateFields';
import { parsePeriodGates, periodGateInputs } from './periodGates';
import { useCallback, useEffect, useState } from 'react';
import type { FormEvent } from 'react';
import { ApiRequestError, api } from '../api/client';
import type { GruDevice, GruFeature, GruLoss, GruMiningRunRecord, MiningArenaRecord, SampleOptions, StartGruRunRequest, StudyFactorSetRecord, StudyRecord } from '../api/types';
import { features, losses } from './gru';
import { execPriceLabel, neutralizeLabel, useStudyLabels } from './studyLabels';
import { Dialog, Empty, ErrorText, Pagination, errorMessage, useQuery } from './ui';
import { TrainingScope } from './ScopeFields';
import { setTrainingScope, supportsScope } from './scopeUniverse';

const SET_PAGE_SIZE = 6;

const dimensions = [
  ['seq', '回看窗口（天）', '20', '20, 40, 60'],
  ['hidden', '隐藏层宽度', '32', '32, 64'],
  ['layers', '网络层数（1–3）', '1', '1, 2'],
  ['dropout', '丢弃率', '0.1', '0.1, 0.2'],
  ['horizon', '预测周期（天）', '5', '5'],
  ['rate', '学习率', '0.001', '0.001'],
] as const;

function numbers(raw: string, key: string, label: string) {
  const values = raw.split(/[,，]/).map((v) => (v.trim() ? Number(v) : NaN));
  const valid = values.every((n) => {
    if (key === 'dropout') return n >= 0 && n < 1;
    if (key === 'rate') return Number.isFinite(n) && n > 0;
    return Number.isSafeInteger(n) && n >= (key === 'seeds' ? 0 : 1) && (key !== 'layers' || n <= 3);
  });
  if (!valid || new Set(values).size !== values.length) throw new Error(label + '需填写有效且不重复的数值');
  return values;
}

function Choices({ name, options, multiple }: { name: string; options: Record<string, string>; multiple: boolean }) {
  return (
    <div className="gru-choices">
      {Object.entries(options).map(([value, label], i) => (
        <label key={value}>
          <input type={multiple ? 'checkbox' : 'radio'} name={name} value={value} defaultChecked={i === 0} /> {label}
        </label>
      ))}
    </div>
  );
}

function buildRequest(form: FormData, mine: boolean, isRangeMode: boolean, factorSetId: number | null, scope: SampleOptions): StartGruRunRequest {
  const value = (key: string) => String(form.get(key) ?? '');
  const [seq, hidden, layers, dropout, horizon, rate] = dimensions.map(([key, label]) => numbers(value(key), key, label));
  const seeds = value('seeds').split(/[;；]/).map((group) => numbers(group, 'seeds', '随机种子'));
  const featureSets = form.getAll('feature') as GruFeature[];
  const selectedLosses = form.getAll('loss') as GruLoss[];
  const factor_set_id = isRangeMode ? null : factorSetId;
  if (!featureSets.length || !selectedLosses.length) throw new Error('请选择内置特征和损失函数');
  if (isRangeMode && featureSets.includes('none')) throw new Error('全局纯行情 GRU 挖掘不允许禁用内置特征');
  if (!isRangeMode && !factor_set_id) throw new Error('课题 GRU 合成必须选择一个已就绪的因子集');
  const device = value('device') as GruDevice;
  const common = { epochs: Number(value('epochs')), early_stopping_patience: Number(value('patience')), device };
  if (!mine) {
    if (seeds.length > 1) throw new Error('单次训练只能填写一组随机种子');
    return {
      mode: 'train',
      factor_set_id,
      device,
      gru_config: {
        ...scope,
        feature_set: featureSets[0],
        seq_len: seq[0],
        label_horizon: horizon[0],
        gru: {
          ...common,
          hidden_size: hidden[0],
          num_layers: layers[0],
          dropout: dropout[0],
          loss: selectedLosses[0],
          learning_rate: rate[0],
          seeds: seeds[0],
        },
      },
    };
  }
  return {
    mode: 'mine',
    factor_set_id,
    device,
    mine_config: {
      walk_forward: {
        ...scope,
        window_mode: 'rolling',
        train_window: 240,
        valid_window: 40,
        retrain_every: 20,
        embargo_days: null,
        label_mode: 'cs_rank',
        preprocess: 'cs_zscore',
      },
      search: {
        ...common,
        strategy: 'random',
        search_seed: 42,
        days_per_batch: 4,
        max_trials: Number(value('trials')),
        max_accepted: Number(value('accepted')),
        feature_sets: featureSets,
        seq_lens: seq,
        hidden_sizes: hidden,
        num_layers: layers,
        dropouts: dropout,
        losses: selectedLosses,
        label_horizons: horizon,
        learning_rates: rate,
        seeds_groups: seeds,
      },
    },
  };
}

export default function NewGruRunModal({
  range,
  ranges,
  study,
  onClose,
  onCreated,
}: {
  range?: MiningArenaRecord;
  ranges?: MiningArenaRecord[];
  study?: StudyRecord;
  onClose: () => void;
  onCreated: (run: GruMiningRunRecord) => void;
}) {
  const isRangeMode = study == null;
  const activeRanges = (ranges ?? (range ? [range] : [])).filter((r) => r.status === 'active');
  const [selectedRangeId, setSelectedRangeId] = useState<number | undefined>(range?.id ?? activeRanges[0]?.id);
  const targetRange = range ?? activeRanges.find((r) => r.id === selectedRangeId) ?? activeRanges[0];

  const labels = useStudyLabels();
  const segment = study?.segments.find((s) => s.seq === study.current_segment_seq);
  const [searchInput, setSearchInput] = useState('');
  const [searchQuery, setSearchQuery] = useState('');
  const [setPage, setSetPage] = useState(0);
  const [selectedSet, setSelectedSet] = useState<StudyFactorSetRecord | null>(null);
  const [scope, setScope] = useState<SampleOptions>({});

  function changeSet(next: StudyFactorSetRecord | null) {
    setSelectedSet(next);
    setScope(setTrainingScope(scope, next?.spec.scope_universe));
  }
  const [periods, setPeriods] = useState(() => periodGateInputs());
  const [mine, setMine] = useState(isRangeMode);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  useEffect(() => {
    const trimmed = searchInput.trim();
    const timer = window.setTimeout(() => {
      setSearchQuery((prev) => {
        if (prev !== trimmed) setSetPage(0);
        return trimmed;
      });
    }, 200);
    return () => window.clearTimeout(timer);
  }, [searchInput]);

  const readSets = useCallback(
    (signal: AbortSignal) => api.studyFactorSetsPage(study!.id, {
      status: 'ready',
      q: searchQuery || undefined,
      limit: SET_PAGE_SIZE,
      offset: setPage * SET_PAGE_SIZE,
    }, signal),
    [study?.id, searchQuery, setPage],
  );
  const sets = useQuery(readSets, { enabled: !isRangeMode && study != null });
  const setItems = sets.data?.items ?? [];
  const totalSets = sets.data?.total ?? 0;

  if (isRangeMode && !targetRange) {
    return (
      <Dialog title="新建纯行情 GRU 挖掘" onClose={onClose}>
        <div className="dialog-body">
          <p className="muted">当前市场暂无启用中的挖掘靶场，请先创建一个闭合靶场。</p>
        </div>
        <footer className="dialog-footer">
          <button type="button" className="button" onClick={onClose}>关闭</button>
        </footer>
      </Dialog>
    );
  }

  const featureOptions = isRangeMode
    ? Object.fromEntries(Object.entries(features).filter(([k]) => k !== 'none'))
    : features;

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setBusy(true);
    setError(undefined);
    try {
      const payload = buildRequest(new FormData(event.currentTarget), mine, isRangeMode, selectedSet?.id ?? null,
        supportsScope(study) ? scope : {});
      if (payload.mode === 'mine' && targetRange?.market === 'cn_a') {
        const limits = parsePeriodGates(periods, targetRange);
        if (!limits.ok) return;
        if (Object.keys(limits.value).length) payload.mine_config.quality_gate = limits.value;
      }
      const created = isRangeMode
        ? await api.startArenaGruRun(targetRange!.id, payload)
        : await api.startStudyGruCombine(study!.id, payload);
      onCreated(created);
    } catch (e) {
      if (e instanceof ApiRequestError && e.status === 409) {
        sets.retry();
        setError(`${e.message}。已刷新就绪因子集列表，请核对或重新选择后再提交。`);
      } else {
        setError(errorMessage(e));
      }
    } finally {
      setBusy(false);
    }
  }
  return (
    <Dialog title={isRangeMode ? '新建纯行情 GRU 挖掘' : '新建 GRU 因子合成'} wide busy={busy} onClose={onClose}>
      <form className="dialog-form" onSubmit={submit}>
        <div className="dialog-body form-stack">
          {isRangeMode && !range && (
            <label>目标挖掘靶场 *
              <select value={targetRange!.id} onChange={(e) => { setSelectedRangeId(Number(e.target.value)); setPeriods({}); }}>
                {activeRanges.map((r) => (
                  <option key={r.id} value={r.id}>
                    {r.name}（{r.universe} · {r.start_date} ~ {r.end_date}）
                  </option>
                ))}
              </select>
            </label>
          )}
          <div className="surface muted gru-contract">
            {isRangeMode ? (
              <>
                <span>股票池/标的　{labels.universe(targetRange!.universe)}</span>
                <span>闭合窗　{targetRange!.start_date} ~ {targetRange!.end_date}</span>
                <span>中性化　{neutralizeLabel(targetRange!.neutralize)}</span>
                <span>成交价　{execPriceLabel(targetRange!.exec_price, targetRange!.market)}</span>
                {targetRange!.market !== 'crypto' && <span>主周期　{targetRange!.ic_horizon ?? 1}d IC</span>}
              </>
            ) : (
              <>
                <span>股票池　{labels.universe(study!.universe)}</span>
                <span>{segment?.name}　{segment?.start_date} – {segment?.end_date ?? '至今'}</span>
                <span>中性化　{neutralizeLabel(study!.neutralize)}</span>
                <span>成交价　{execPriceLabel(study!.exec_price, study!.market)}</span>
              </>
            )}
          </div>
          <div className="filter-list flex-none">
            {[true, false].map((mode) => (
              <button
                type="button"
                key={String(mode)}
                className={mode === mine ? 'filter selected' : 'filter'}
                aria-pressed={mode === mine}
                disabled={busy}
                onClick={() => { setMine(mode); setError(undefined); }}
              >
                {mode ? '批量搜索' : '单次定向训练'}
              </button>
            ))}
          </div>
          <div className="field-grid two scope-fields">
            {!isRangeMode && (
              <section className="surface job-section form-stack" aria-label="输入因子集">
                <div className="toolbar">
                  <strong>输入因子集 *</strong>
                  <span className="muted" aria-live="polite">
                    {selectedSet ? `已选 #${selectedSet.id} ${selectedSet.name}` : '未选择'}
                  </span>
                </div>
                <div className="toolbar-actions">
                  <input
                    type="search"
                    aria-label="搜索就绪因子集"
                    placeholder="搜索名称或编号"
                    value={searchInput}
                    disabled={busy}
                    onKeyDown={(e) => { if (e.key === 'Enter' && !e.nativeEvent.isComposing) e.preventDefault(); }}
                    onChange={(e) => setSearchInput(e.target.value)}
                  />
                  {selectedSet && (
                    <button type="button" className="button muted" disabled={busy} onClick={() => changeSet(null)}>
                      清除选择
                    </button>
                  )}
                </div>
                <ErrorText message={sets.error} retry={sets.retry} />
                <div role="radiogroup" aria-label="可选就绪因子集" className="form-stack">
                  {!setItems.length && (
                    <Empty>{sets.loading ? '正在加载就绪因子集…' : sets.error ? '就绪因子集暂不可用' : '没有匹配的就绪因子集'}</Empty>
                  )}
                  {setItems.map((s) => (
                    <label key={s.id} className="toolbar">
                      <span>
                        <input
                          type="radio"
                          name="factorSetChoice"
                          value={s.id}
                          disabled={busy || !s.factor_count}
                          checked={selectedSet?.id === s.id}
                          onChange={() => changeSet(s)}
                        />{' '}
                        {s.name} <span className="mono muted">#{s.id}</span>
                        {s.spec.scope_universe && <span className="mono blue"> · {s.spec.scope_universe}</span>}
                      </span>
                      <span className="mono muted">{s.factor_count} 项</span>
                    </label>
                  ))}
                </div>
                <div className="toolbar">
                  <span className="muted mono">共 {totalSets} 项</span>
                  <Pagination
                    page={setPage}
                    hasNext={(setPage + 1) * SET_PAGE_SIZE < totalSets}
                    onChange={setSetPage}
                  />
                </div>
              </section>
            )}
            <div className="form-stack">
              <label>计算设备
                <select name="device">
                  <option value="auto">自动优先 GPU</option>
                  <option value="cuda">CUDA</option>
                  <option value="metal">Metal</option>
                  <option value="cpu">CPU</option>
                </select>
              </label>
              {supportsScope(study) && selectedSet && <fieldset disabled={busy}>
                <TrainingScope stacked universes={labels.universes} inherited={selectedSet.spec.scope_universe}
                  config={scope} change={setScope} />
              </fieldset>}
            </div>
          </div>
          <div key={String(mine)} className="form-stack">
            <div>内置行情特征{mine && '（可多选）'}<Choices name="feature" options={featureOptions} multiple={mine} /></div>
            <div>损失函数<Choices name="loss" options={losses} multiple={mine} /></div>
            {mine && <span className="muted">搜索参数可用逗号分隔多个值，随机种子组之间用分号分隔。</span>}
            <div className="field-grid three">
              {dimensions.map(([key, label, single, batch]) => (
                <label key={key}>{label}
                  <input name={key} required type={mine ? 'text' : 'number'} step="any" defaultValue={mine ? batch : single} />
                </label>
              ))}
              <label>随机种子<input name="seeds" required defaultValue="42" /></label>
              <label>训练轮数<input name="epochs" required type="number" min="1" defaultValue="30" /></label>
              <label>早停耐心轮数<input name="patience" required type="number" min="0" defaultValue="5" /></label>
              {mine && <>
                <label>最大尝试数<input name="trials" required type="number" min="1" defaultValue="20" /></label>
                <label>目标采纳数<input name="accepted" required type="number" min="1" defaultValue="5" /></label>
              </>}
            </div>
          </div>
          {mine && targetRange?.market === 'cn_a' && (
            <PeriodGateFields values={periods} onChange={setPeriods} arena={targetRange} />
          )}
          <ErrorText message={error} />
        </div>
        <div className="dialog-footer">
          <button type="button" className="button" disabled={busy} onClick={onClose}>取消</button>
          <button className="button primary" disabled={busy}>
            {busy ? '提交中…' : mine ? '开始运行' : '开始训练'}
          </button>
        </div>
      </form>
    </Dialog>
  );
}
