import { PeriodGateFields } from './PeriodGateFields';
import { parsePeriodGates, periodGateInputs } from './periodGates';
import { StyleGateFields } from './StyleGateFields';
import { parseStyleGate, styleInputs } from './styleGate';
import { useCallback, useMemo, useState } from 'react';
import type { FormEvent } from 'react';
import { api } from '../api/client';
import type {
  GpFieldGroup,
  GpMineConfig,
  GpMiningRunRecord,
  GpSeedMode,
  GpSeedSource,
  MiningArenaRecord,
} from '../api/types';
import { factorName } from './FactorDrawer';
import { stripArenaGovernedGpDefaults } from './arenaJobConfig';
import { execPriceLabel, neutralizeLabel, useStudyLabels } from './studyLabels';
import { Dialog, Empty, ErrorText, Pagination, errorMessage, useQuery } from './ui';

const SEED_PICKER_PAGE_SIZE = 8;

const fieldGroupOptions: [GpFieldGroup, string][] = [
  ['price_volume', '量价基础'],
  ['daily_basic', '估值与股本'],
  ['money_flow', '资金流'],
  ['margin_trading', '两融数据'],
  ['financial_report', '财报基本面'],
  ['events', '事件特征'],
  ['intraday', '日内量价'],
  ['ownership', '企业属性'],
];

const seedModeOptions: [GpSeedMode, string, string][] = [
  ['hybrid', '混合注入', '结合既有优质积木与随机探索'],
  ['random', '纯随机演化', '从零生成初始种群'],
  ['seed_only', '纯种子演化', '仅基于选定种子交叉变异'],
];

function defaultConfig(): GpMineConfig {
  return {
    name: '',
    seed: {
      mode: 'hybrid',
      source: 'arena_accepted',
      seed_factor_ids: [],
      seed_ratio: 0.30,
      building_block_prob: 0.40,
    },
    space: {
      field_groups: ['price_volume'],
      window_grid: [5, 10, 20, 60, 120],
      constants: [-1.0, 0.0, 0.5, 1.0, 2.0],
      max_ast_depth: 5,
      max_ast_nodes: 20,
      min_ast_nodes: 3,
    },
    evolution: {
      population_size: 200,
      generations: 30,
      rng_seed: 42,
      elitism_count: 10,
      tournament_size: 5,
      parsimony_prob: 0.70,
      crossover_prob: 0.65,
      subtree_mut_prob: 0.15,
      point_mut_prob: 0.12,
      hoist_mut_prob: 0.08,
      max_per_skeleton: 2,
      max_accepted: 15,
    },
    split: {
      evo_train_ratio: 0.70,
      min_val_icir_ratio: 0.40,
      min_val_icir: 0.50,
    },
    fitness: {
      min_coverage_ratio: 0.70,
      max_tie_ratio: 0.30,
      min_ic_periods: 120,
      min_rank_autocorr: 0.35,
      turnover_target: 0.75,
      turnover_penalty: 0.50,
      corr_threshold: 0.50,
      corr_penalty: 0.85,
      size_free_nodes: 10,
      size_penalty: 0.03,
    },
    window_probe: {
      enabled: true,
      grid: [5, 20, 60, 120],
      require_neighbor_support: true,
    },
    quality_gate: {
      auto_flip_sign: true,
      min_coverage_ratio: 0.70,
      max_limit_up_blocked_ratio: 0.05,
      min_rank_ic_mean: 0.015,
      min_rank_ic_ann_ir: 1.00,
      min_rank_ic_t_stat: 2.00,
      min_monotonicity_corr: 0.70,
      min_ir: 0.80,
      min_fitness: 0.25,
      min_margin_bps: 2.0,
      max_two_sided_turnover: 1.20,
    },
    dedup_gate: {
      max_abs_rank_corr: 0.60,
      coarse_margin: 0.10,
      sample_days: 60,
      low_coverage_fallback: 0.50,
      allow_replace: false,
      replace_min_fitness_gain: 0.20,
      replace_max_turnover_ratio: 1.10,
    },
  };
}

function approxSplitDates(start: string, end: string, ratio: number): { trainEnd: string; valStart: string; valDays: number } | null {
  const s = Date.parse(`${start}T00:00:00Z`);
  const e = Date.parse(`${end}T00:00:00Z`);
  if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) return null;
  const totalDays = Math.round((e - s) / 86_400_000);
  const trainDays = Math.round(totalDays * ratio);
  const valDays = totalDays - trainDays;
  const trainEndMs = s + trainDays * 86_400_000;
  const valStartMs = trainEndMs + 86_400_000;
  const fmt = (ms: number) => new Date(ms).toISOString().slice(0, 10);
  return { trainEnd: fmt(trainEndMs), valStart: fmt(valStartMs), valDays };
}

function parseWindowGrid(raw: string): number[] {
  const nums = raw
    .split(/[,，\s]+/)
    .map((s) => s.trim())
    .filter(Boolean)
    .map(Number);
  if (!nums.length || nums.some((n) => !Number.isSafeInteger(n) || n < 1 || n > 252)) {
    throw new Error('窗口网格须为 1–252 之间的整数，用逗号分隔');
  }
  return [...new Set(nums)].sort((a, b) => a - b);
}

function SeedFactorPicker({
  arenaId,
  selectedIds,
  onToggle,
}: {
  arenaId: number;
  selectedIds: number[];
  onToggle: (id: number) => void;
}) {
  const [search, setSearch] = useState('');
  const [q, setQ] = useState('');
  const [page, setPage] = useState(0);

  const read = useCallback(
    (signal: AbortSignal) => api.miningArenaFactors(
      arenaId,
      {
        status: 'accepted',
        kind: 'expr',
        q: q || undefined,
        limit: SEED_PICKER_PAGE_SIZE,
        offset: page * SEED_PICKER_PAGE_SIZE,
      },
      signal,
    ),
    [arenaId, q, page],
  );
  const query = useQuery(read);
  const items = query.data?.items ?? [];
  const total = query.data?.total ?? 0;
  const hasNext = (page + 1) * SEED_PICKER_PAGE_SIZE < total;

  return (
    <div className="surface" style={{ padding: 10, display: 'grid', gap: 8 }}>
      <div style={{ display: 'flex', gap: 8, alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap' }}>
        <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
          <input
            type="search"
            placeholder="搜索已采纳公式因子…"
            value={search}
            style={{ width: 220, marginTop: 0 }}
            onChange={(e) => setSearch(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter') {
                e.preventDefault();
                setQ(search.trim());
                setPage(0);
              }
            }}
          />
          <button
            type="button"
            className="button"
            onClick={() => { setQ(search.trim()); setPage(0); }}
          >
            筛选
          </button>
        </div>
        <span className="muted mono" style={{ fontSize: 12 }}>
          已选 {selectedIds.length} 项
        </span>
      </div>
      <ErrorText message={query.error} retry={query.retry} />
      <div className="table-scroll">
        <table className="data-table factor-table">
          <thead>
            <tr>
              <th style={{ width: 32 }}></th>
              <th>因子</th>
              <th className="numeric">Fitness</th>
              <th className="numeric">IR</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => {
              const checked = selectedIds.includes(item.factor_id);
              return (
                <tr key={item.factor_id} className="clickable-row" onClick={() => onToggle(item.factor_id)}>
                  <td>
                    <input
                      type="checkbox"
                      checked={checked}
                      onChange={() => onToggle(item.factor_id)}
                      onClick={(e) => e.stopPropagation()}
                      aria-label={`选择种子因子 #${item.factor_id}`}
                    />
                  </td>
                  <td className="mono">
                    <span className="muted">#{item.factor_id}</span> {factorName(item.name)}
                  </td>
                  <td className="numeric mono">{item.eval.fitness != null ? item.eval.fitness.toFixed(2) : '—'}</td>
                  <td className="numeric mono">{item.eval.ir != null ? item.eval.ir.toFixed(2) : '—'}</td>
                </tr>
              );
            })}
            {!items.length && (
              <tr>
                <td colSpan={4}>
                  <Empty>{query.loading ? '正在加载因子…' : '暂无匹配的已采纳公式因子'}</Empty>
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
      <Pagination page={page} hasNext={hasNext} onChange={setPage} />
    </div>
  );
}

export default function NewGpRunModal({
  range,
  ranges = [],
  onClose,
  onCreated,
}: {
  range?: MiningArenaRecord;
  ranges?: MiningArenaRecord[];
  onClose: () => void;
  onCreated: (run: GpMiningRunRecord) => void;
}) {
  const labels = useStudyLabels();
  const cnaRanges = useMemo(
    () => ranges.filter((r) => r.status === 'active' && r.market === 'cn_a'),
    [ranges],
  );
  const [selectedRangeId, setSelectedRangeId] = useState<number | undefined>(range?.id ?? cnaRanges[0]?.id);
  const targetRange = range ?? cnaRanges.find((r) => r.id === selectedRangeId);

  const [name, setName] = useState('');
  const [seedMode, setSeedMode] = useState<GpSeedMode>('hybrid');
  const [seedSource, setSeedSource] = useState<GpSeedSource>('arena_accepted');
  const [seedFactorIds, setSeedFactorIds] = useState<number[]>([]);
  const [seedRatio, setSeedRatio] = useState('0.30');
  const [buildingBlockProb, setBuildingBlockProb] = useState('0.40');
  const [fieldGroups, setFieldGroups] = useState<GpFieldGroup[]>(['price_volume']);

  const [populationSize, setPopulationSize] = useState('200');
  const [generations, setGenerations] = useState('30');
  const [rngSeed, setRngSeed] = useState('42');
  const [maxAccepted, setMaxAccepted] = useState('15');
  const [maxAstDepth, setMaxAstDepth] = useState('5');
  const [maxAstNodes, setMaxAstNodes] = useState('20');
  const [windowGridText, setWindowGridText] = useState('5, 10, 20, 60, 120');

  const [evoTrainRatio, setEvoTrainRatio] = useState(0.70);
  const [minValIcirRatio, setMinValIcirRatio] = useState('0.40');
  const [minValIcir, setMinValIcir] = useState('0.50');
  const [corrThreshold, setCorrThreshold] = useState('0.50');
  const [corrPenalty, setCorrPenalty] = useState('0.85');

  const [periods, setPeriods] = useState(() => periodGateInputs());
  const [style, setStyle] = useState(() => styleInputs());
  const [showAdvanced, setShowAdvanced] = useState(false);
  const [minFitness, setMinFitness] = useState('0.25');
  const [minIr, setMinIr] = useState('0.80');
  const [maxTurnover, setMaxTurnover] = useState('1.20');
  const [maxAbsRankCorr, setMaxAbsRankCorr] = useState('0.60');
  const [coarseMargin, setCoarseMargin] = useState('0.10');

  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  const splitPreview = targetRange
    ? approxSplitDates(targetRange.start_date, targetRange.end_date, evoTrainRatio)
    : null;

  function toggleFieldGroup(group: GpFieldGroup) {
    setFieldGroups((prev) =>
      prev.includes(group)
        ? (prev.length > 1 ? prev.filter((g) => g !== group) : prev)
        : [...prev, group],
    );
  }

  function toggleSeedFactor(id: number) {
    setSeedFactorIds((prev) => (prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id]));
  }

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (!targetRange) {
      setError('请选择一个启用中的 A 股挖掘靶场');
      return;
    }
    setError(undefined);
    try {
      const cfg = defaultConfig();
      cfg.name = name.trim();
      cfg.seed.mode = seedMode;
      cfg.seed.source = seedSource;
      cfg.seed.seed_factor_ids = seedMode !== 'random' && seedSource === 'explicit' ? seedFactorIds : [];
      cfg.seed.seed_ratio = Number(seedRatio);
      cfg.seed.building_block_prob = Number(buildingBlockProb);
      if (seedMode !== 'random' && seedSource === 'explicit' && !seedFactorIds.length) {
        throw new Error('指定种子模式下请至少勾选一个已采纳公式因子');
      }

      cfg.space.field_groups = fieldGroups;
      cfg.space.window_grid = parseWindowGrid(windowGridText);
      cfg.space.max_ast_depth = Number(maxAstDepth);
      cfg.space.max_ast_nodes = Number(maxAstNodes);

      cfg.evolution.population_size = Number(populationSize);
      cfg.evolution.generations = Number(generations);
      cfg.evolution.rng_seed = Number(rngSeed);
      cfg.evolution.max_accepted = Number(maxAccepted);
      cfg.evolution.elitism_count = Math.min(10, Math.max(1, Math.floor(cfg.evolution.population_size / 5)));

      cfg.split.evo_train_ratio = evoTrainRatio;
      cfg.split.min_val_icir_ratio = Number(minValIcirRatio);
      cfg.split.min_val_icir = Number(minValIcir);

      cfg.fitness.corr_threshold = Number(corrThreshold);
      cfg.fitness.corr_penalty = Number(corrPenalty);

      const periodLimits = parsePeriodGates(periods, targetRange);
      if (!periodLimits.ok) return setShowAdvanced(true);
      const limits = parseStyleGate(style, targetRange.universe, false, targetRange);
      if (!limits.ok) return setShowAdvanced(true);
      if (Object.keys(limits.value).length) cfg.style_gate = limits.value;
      cfg.quality_gate.min_fitness = Number(minFitness);
      cfg.quality_gate.min_ir = Number(minIr);
      const tRaw = maxTurnover.trim();
      cfg.quality_gate.max_two_sided_turnover = tRaw ? Number(tRaw) : null;
      cfg.dedup_gate.max_abs_rank_corr = Number(maxAbsRankCorr);
      cfg.dedup_gate.coarse_margin = Number(coarseMargin);

      setBusy(true);
      const created = await api.startArenaGpRun(targetRange.id, {
        name: name.trim() || undefined,
        config: stripArenaGovernedGpDefaults(cfg, periodLimits.value),
      });
      onCreated(created);
    } catch (cause) {
      setError(errorMessage(cause));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog title="新建 GP 演化挖掘" busy={busy} onClose={onClose} wide>
      <form className="dialog-body form-stack" onSubmit={(e) => void submit(e)}>
        {targetRange && (
          <div className="surface" style={{ padding: '10px 12px', display: 'flex', flexWrap: 'wrap', gap: 12, justifyContent: 'space-between', fontSize: 12 }}>
            <div>
              <span className="muted">所属靶场：</span>
              <span className="strong">{targetRange.name}</span>
              <span className="muted"> · {labels.universe(targetRange.universe)} · {neutralizeLabel(targetRange.neutralize)} · {execPriceLabel(targetRange.exec_price)} · {targetRange.ic_horizon ?? 1}d IC{targetRange.min_rank_ic != null ? ` · RankIC≥${targetRange.min_rank_ic}` : ''}{targetRange.min_rank_ic_ann_ir != null ? ` · 年化IR≥${targetRange.min_rank_ic_ann_ir}` : ''}</span>
            </div>
            <div className="mono muted">
              {targetRange.start_date} ~ {targetRange.end_date}
            </div>
          </div>
        )}

        {!range && (
          <label>选择 A 股挖掘靶场
            <select
              value={selectedRangeId ?? ''}
              onChange={(e) => {
                setSelectedRangeId(e.target.value ? Number(e.target.value) : undefined);
                setSeedFactorIds([]);
                setPeriods({});
              }}
              required
            >
              {cnaRanges.map((r) => (
                <option key={r.id} value={r.id}>{r.name} ({r.start_date} ~ {r.end_date})</option>
              ))}
            </select>
          </label>
        )}

        <label>任务名称（可选）
          <input
            type="text"
            placeholder="例如：量价资金流混合演化"
            value={name}
            onChange={(e) => setName(e.target.value)}
          />
        </label>

        {/* Section 1: Seeds & Feature Groups */}
        <section className="surface" style={{ padding: 12, display: 'grid', gap: 10 }}>
          <strong style={{ fontSize: 13 }}>1. 种子注入与特征域</strong>
          <div className="field-grid three">
            {seedModeOptions.map(([mode, label, hint]) => (
              <label
                key={mode}
                className="surface"
                style={{
                  padding: '8px 10px',
                  cursor: 'pointer',
                  borderColor: seedMode === mode ? 'var(--blue)' : undefined,
                  display: 'grid',
                  gap: 2,
                }}
              >
                <span style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
                  <input
                    type="radio"
                    name="seed_mode"
                    checked={seedMode === mode}
                    onChange={() => setSeedMode(mode)}
                    style={{ width: 14, height: 14, margin: 0, accentColor: 'var(--blue)' }}
                  />
                  <span className="strong">{label}</span>
                </span>
                <span className="muted" style={{ fontSize: 11 }}>{hint}</span>
              </label>
            ))}
          </div>

          {seedMode !== 'random' && (
            <div style={{ display: 'grid', gap: 8 }}>
              <div className="field-grid three">
                <label>种子来源
                  <select
                    value={seedSource}
                    onChange={(e) => setSeedSource(e.target.value as GpSeedSource)}
                  >
                    <option value="arena_accepted">本靶场全部已采纳因子</option>
                    <option value="explicit">手动勾选指定因子</option>
                  </select>
                </label>
                <label>种子占比 (0–1)
                  <input
                    className="mono"
                    type="number"
                    step="0.05"
                    min="0"
                    max="1"
                    value={seedRatio}
                    onChange={(e) => setSeedRatio(e.target.value)}
                  />
                </label>
                <label>积木采样概率 (0–1)
                  <input
                    className="mono"
                    type="number"
                    step="0.05"
                    min="0"
                    max="1"
                    value={buildingBlockProb}
                    onChange={(e) => setBuildingBlockProb(e.target.value)}
                  />
                </label>
              </div>
              {seedSource === 'explicit' && targetRange && (
                <SeedFactorPicker
                  arenaId={targetRange.id}
                  selectedIds={seedFactorIds}
                  onToggle={toggleSeedFactor}
                />
              )}
            </div>
          )}

          <div>
            <span className="muted" style={{ display: 'block', marginBottom: 6 }}>允许特征域</span>
            <div className="gru-choices" style={{ display: 'flex', flexWrap: 'wrap', gap: 12 }}>
              {fieldGroupOptions.map(([group, label]) => (
                <label key={group} style={{ display: 'inline-flex', alignItems: 'center', gap: 5, cursor: 'pointer' }}>
                  <input
                    type="checkbox"
                    checked={fieldGroups.includes(group)}
                    onChange={() => toggleFieldGroup(group)}
                  />
                  <span>{label}</span>
                </label>
              ))}
            </div>
          </div>
        </section>

        {/* Section 2: Evolution & Complexity */}
        <section className="surface" style={{ padding: 12, display: 'grid', gap: 10 }}>
          <strong style={{ fontSize: 13 }}>2. 演化规模与树复杂度</strong>
          <div className="field-grid three">
            <label>种群规模
              <input className="mono" type="number" min="10" max="2000" value={populationSize} onChange={(e) => setPopulationSize(e.target.value)} />
            </label>
            <label>演化代数
              <input className="mono" type="number" min="1" max="500" value={generations} onChange={(e) => setGenerations(e.target.value)} />
            </label>
            <label>随机种子
              <input className="mono" type="number" min="0" value={rngSeed} onChange={(e) => setRngSeed(e.target.value)} />
            </label>
            <label>最大采纳数
              <input className="mono" type="number" min="1" max="100" value={maxAccepted} onChange={(e) => setMaxAccepted(e.target.value)} />
            </label>
            <label>最大树深度 (2–7)
              <input className="mono" type="number" min="2" max="7" value={maxAstDepth} onChange={(e) => setMaxAstDepth(e.target.value)} />
            </label>
            <label>最大 AST 节点 (5–40)
              <input className="mono" type="number" min="5" max="40" value={maxAstNodes} onChange={(e) => setMaxAstNodes(e.target.value)} />
            </label>
          </div>
          <label>离散时间窗口网格（逗号分隔，1–252）
            <input className="mono" type="text" value={windowGridText} onChange={(e) => setWindowGridText(e.target.value)} />
          </label>
        </section>

        {/* Section 3: Anti-overfitting & Gates */}
        <section className="surface" style={{ padding: 12, display: 'grid', gap: 10 }}>
          <strong style={{ fontSize: 13 }}>3. 防过拟合切分与门控</strong>
          <label>
            内部训练占比：<span className="mono strong">{Math.round(evoTrainRatio * 100)}%</span>
            {splitPreview && (
              <span className="muted mono" style={{ marginLeft: 10, fontSize: 12 }}>
                训练 {targetRange?.start_date} ~ {splitPreview.trainEnd} · 盲测验证 {splitPreview.valStart} ~ {targetRange?.end_date}（约 {splitPreview.valDays} 自然日）
              </span>
            )}
            <input
              type="range"
              min="0.50"
              max="0.85"
              step="0.05"
              value={evoTrainRatio}
              onChange={(e) => setEvoTrainRatio(Number(e.target.value))}
              style={{ width: '100%' }}
            />
          </label>
          {splitPreview && splitPreview.valDays < 45 && (
            <div className="study-warning amber">
              内部盲测验证窗不足 45 个自然日，请适当调低训练占比。
            </div>
          )}
          <div className="field-grid two">
            <label>验证 ICIR 衰减下限（Val / Train）
              <input className="mono" type="number" step="0.05" min="0" value={minValIcirRatio} onChange={(e) => setMinValIcirRatio(e.target.value)} />
            </label>
            <label>验证 ICIR 绝对下限
              <input className="mono" type="number" step="0.05" min="0" value={minValIcir} onChange={(e) => setMinValIcir(e.target.value)} />
            </label>
            <label>演化解耦惩罚相关性阈值
              <input className="mono" type="number" step="0.05" min="0" max="0.99" value={corrThreshold} onChange={(e) => setCorrThreshold(e.target.value)} />
            </label>
            <label>演化解耦惩罚力度 (0–1)
              <input className="mono" type="number" step="0.05" min="0" max="1" value={corrPenalty} onChange={(e) => setCorrPenalty(e.target.value)} />
            </label>
          </div>

          <button
            type="button"
            className="text-button muted"
            style={{ justifySelf: 'start' }}
            onClick={() => setShowAdvanced((v) => !v)}
          >
            {showAdvanced ? '收起高级门控' : '展开高级门控（风格、质量与去重阈值）'}
          </button>
          {showAdvanced && targetRange && (
            <>
              <PeriodGateFields values={periods} onChange={setPeriods} arena={targetRange} />
              <StyleGateFields values={style} onChange={setStyle} universe={targetRange.universe} inherited={targetRange} />
            </>
          )}
          {showAdvanced && (
            <div className="field-grid three">
              <label>最低 Fitness
                <input className="mono" type="number" step="0.05" value={minFitness} onChange={(e) => setMinFitness(e.target.value)} />
              </label>
              <label>最低 IR
                <input className="mono" type="number" step="0.05" value={minIr} onChange={(e) => setMinIr(e.target.value)} />
              </label>
              <label>最高双边换手（留空不限）
                <input className="mono" type="number" step="0.1" value={maxTurnover} onChange={(e) => setMaxTurnover(e.target.value)} />
              </label>
              <label>排斥圈最大 |Rank Corr|
                <input className="mono" type="number" step="0.05" min="0" max="1" value={maxAbsRankCorr} onChange={(e) => setMaxAbsRankCorr(e.target.value)} />
              </label>
              <label>粗筛安全裕度
                <input className="mono" type="number" step="0.02" min="0" max="1" value={coarseMargin} onChange={(e) => setCoarseMargin(e.target.value)} />
              </label>
            </div>
          )}
        </section>

        <ErrorText message={error} />
        <div className="dialog-actions">
          <button type="button" className="button" onClick={onClose} disabled={busy}>取消</button>
          <button type="submit" className="button primary" disabled={busy || !targetRange}>
            {busy ? '提交中…' : '启动 GP 演化'}
          </button>
        </div>
      </form>
    </Dialog>
  );
}
