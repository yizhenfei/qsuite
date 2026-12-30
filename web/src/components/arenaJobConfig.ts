import type { FactorEvalWithDetail, GpMineConfig, MiningArenaRecord, PeriodGateConfig } from '../api/types';
import { parse } from 'smol-toml';
import type { TomlTable } from 'smol-toml';

export interface ArenaBoundJobForm {
  startDate: string;
  endDate: string;
  universe: string;
  neutralize: string;
  execPrice: string;
  minListDays: string;
  icHorizon: string;
  minRankIc: string;
  maxTurnover: string;
}

export interface ExplicitArenaGates {
  icHorizon?: boolean;
  minIcPeriods?: boolean;
  minRankIcMean?: boolean;
  minRankIcAnnIr?: boolean;
  maxTwoSidedTurnover?: boolean;
}

/**
 * Extracts which arena-governed keys were explicitly present in a user-edited TOML document
 * so switching TOML -> Form -> Submit never silently strips explicit caller overrides
 * (even when their value numerically equals 1d site defaults like `200`, `0.015`, or `1.0`).
 */
export function extractExplicitArenaGatesFromToml(rawToml: string): ExplicitArenaGates {
  try {
    const doc = parse(rawToml, { integersAsBigInt: true, unsafeKeyBehaviour: 'throw' }) as Record<string, unknown>;
    const ev = doc.eval && typeof doc.eval === 'object' && !Array.isArray(doc.eval)
      ? (doc.eval as Record<string, unknown>)
      : undefined;
    const qg = doc.quality_gate && typeof doc.quality_gate === 'object' && !Array.isArray(doc.quality_gate)
      ? (doc.quality_gate as Record<string, unknown>)
      : undefined;
    return {
      icHorizon: ev !== undefined && 'ic_horizon' in ev,
      minIcPeriods: qg !== undefined && 'min_ic_periods' in qg,
      minRankIcMean: qg !== undefined && 'min_rank_ic_mean' in qg,
      minRankIcAnnIr: qg !== undefined && 'min_rank_ic_ann_ir' in qg,
      maxTwoSidedTurnover: qg !== undefined && 'max_two_sided_turnover' in qg,
    };
  } catch {
    return {};
  }
}

/**
 * Applies the selected mining arena's locked contract and effective admission defaults
 * onto a base mining job form state so the UI displays the arena's true 1d/5d horizon
 * and effective thresholds instead of stale 1d site defaults.
 */
export function applyArenaDefaultsToForm<T extends ArenaBoundJobForm>(
  base: T,
  range?: MiningArenaRecord,
): T {
  if (!range) return base;
  const horizon = range.ic_horizon ?? 1;
  const next: T = {
    ...base,
    startDate: range.start_date,
    endDate: range.end_date,
    universe: range.universe,
    neutralize: range.neutralize,
    execPrice: range.exec_price,
    minListDays: String(range.min_list_days),
    icHorizon: String(horizon),
  };
  if (range.min_rank_ic != null) {
    next.minRankIc = String(range.min_rank_ic);
  }
  if (range.max_two_sided_turnover != null) {
    const cur = Number(base.maxTurnover);
    const tightened = Number.isFinite(cur) && base.maxTurnover.trim() !== ''
      ? Math.min(cur, range.max_two_sided_turnover)
      : range.max_two_sided_turnover;
    next.maxTurnover = String(tightened);
  }
  return next;
}

/**
 * Removes untouched arena-governed `eval` / `quality_gate` defaults before serializing TOML:
 * - Always omits `eval.ic_horizon` on default form submits (required for `crypto` arenas
 *   which reject `eval.ic_horizon` overrides, and lets `cn_a` arenas inherit `arena.ic_horizon`).
 * - Preserves ANY key explicitly set via UI edits or TOML -> Form round-trip (`explicit.*`).
 */
export function stripUntouchedArenaGatesFromToml(
  config: Record<string, TomlTable>,
  range?: MiningArenaRecord,
  explicit?: ExplicitArenaGates,
): void {
  if (!range) return;
  const evalSection = config.eval;
  if (evalSection && (range.market === 'crypto' || !explicit?.icHorizon)) {
    delete evalSection.ic_horizon;
  }
  const qg = config.quality_gate;
  if (!qg) return;
  if (!explicit?.minIcPeriods) {
    delete qg.min_ic_periods;
  }
  if (!explicit?.minRankIcAnnIr) {
    delete qg.min_rank_ic_ann_ir;
  }
  if (!explicit?.minRankIcMean) {
    delete qg.min_rank_ic_mean;
  }
  if (!explicit?.maxTwoSidedTurnover && range.max_two_sided_turnover != null) {
    delete qg.max_two_sided_turnover;
  }
}

export function stripArenaGovernedGpDefaults(cfg: GpMineConfig, periods: PeriodGateConfig = {}): GpMineConfig {
  const { min_ic_periods: _fitPeriods, ...fitness } = cfg.fitness;
  const {
    min_ic_periods: _qgPeriods,
    min_positive_year_ratio: _positiveYear,
    max_single_year_pnl_share: _yearShare,
    min_positive_month_ratio: _positiveMonth,
    max_single_month_pnl_share: _monthShare,
    min_rank_ic_mean: _qgIc,
    min_rank_ic_ann_ir: _qgIr,
    ...quality_gate
  } = cfg.quality_gate;
  return { ...cfg, fitness, quality_gate: { ...quality_gate, ...periods } };
}

export function formatEvalHorizonTag(icHorizon: number | undefined): string {
  return `${icHorizon ?? 1}d IC`;
}

/**
 * Selects the default historical evaluation to display in `FactorDrawer`:
 * 1. Exact `preferredEvalId` bound to the active arena membership, if present;
 * 2. Otherwise the newest evaluation matching the active arena's `preferredIcHorizon`;
 * 3. Otherwise fallback to `items[0]`.
 */
export function selectDefaultFactorEval(
  items: FactorEvalWithDetail[],
  options: { preferredEvalId?: number; preferredIcHorizon?: number },
): FactorEvalWithDetail | undefined {
  if (!items.length) return undefined;
  if (options.preferredEvalId != null) {
    const exact = items.find((item) => item.id === options.preferredEvalId);
    if (exact) return exact;
  }
  if (options.preferredIcHorizon != null) {
    const byHorizon = items.find((item) => item.ic_horizon === options.preferredIcHorizon);
    if (byHorizon) return byHorizon;
  }
  return items[0];
}
