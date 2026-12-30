import type { TomlTable } from 'smol-toml';
import type { PeriodGateConfig, PeriodGateUpdate } from '../api/types';

export const periodGates = [
  ['min_ic_periods', '最少有效 IC 期数'],
  ['min_positive_year_ratio', '正超额年份占比下限'],
  ['max_single_year_pnl_share', '单年正超额贡献上限'],
  ['min_positive_month_ratio', '正超额月份占比下限'],
  ['max_single_month_pnl_share', '单月正超额贡献上限'],
] as const;

export type PeriodGateInputs = Partial<Record<keyof PeriodGateConfig, string | null>>;

export function periodGateInputs(config?: PeriodGateConfig): PeriodGateInputs {
  const inputs: PeriodGateInputs = {};
  for (const [key] of periodGates) {
    const v = config?.[key];
    if (v !== undefined) inputs[key] = v === null ? null : String(v);
  }
  return inputs;
}

export function periodGateEntries(config: PeriodGateConfig): [string, string][] {
  return periodGates.map(([key, label]) => {
    const v = config[key];
    return [label, v === undefined ? '继承默认值' : v === null ? '关闭' : String(v)];
  });
}

export function parsePeriodGates(
  inputs: PeriodGateInputs, arena?: PeriodGateConfig,
): { ok: true; value: PeriodGateConfig } | { ok: false; error: string } {
  const value: PeriodGateConfig = {};
  for (const [key, label] of periodGates) {
    const raw = inputs[key];
    if (raw === undefined) continue;
    const limit = arena?.[key];
    if (raw === null) {
      if (limit != null) return { ok: false, error: `${label}已由靶场启用，任务不能关闭` };
      value[key] = null;
      continue;
    }
    const n = Number(raw);
    if (key === 'min_ic_periods') {
      if (!/^\d+$/.test(raw.trim()) || !Number.isSafeInteger(n)) {
        return { ok: false, error: `${label}须为非负整数` };
      }
    } else if (!/^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(raw.trim()) || !Number.isFinite(n) || n < 0 || n > 1) {
      return { ok: false, error: `${label}须在 0 到 1 之间` };
    }
    if (limit != null && (key.startsWith('min_') ? n < limit : n > limit)) {
      return { ok: false, error: `${label}不能放宽靶场限制（${limit}）` };
    }
    value[key] = n;
  }
  return { ok: true, value };
}

export function periodGateUpdate(current: PeriodGateConfig, original: PeriodGateConfig): PeriodGateUpdate {
  const patch: PeriodGateUpdate = {};
  for (const [key] of periodGates) {
    if (current[key] !== original[key]) patch[key] = current[key] === undefined ? 'inherit' : current[key];
  }
  return patch;
}

export function periodInputsFromToml(table: TomlTable): PeriodGateInputs {
  const inputs: PeriodGateInputs = {};
  for (const [key, label] of periodGates) {
    const raw = table[key];
    if (raw === undefined) continue;
    if (raw === false) inputs[key] = null;
    else if (typeof raw === 'bigint' || (key !== 'min_ic_periods' && typeof raw === 'number')) inputs[key] = String(raw);
    else throw new Error(`${label}须为${key === 'min_ic_periods' ? '整数' : '数值'}或 false`);
  }
  const parsed = parsePeriodGates(inputs);
  if (!parsed.ok) throw new Error(parsed.error);
  return inputs;
}

// TOML has no null. Always remove inherited keys, including those from a previous base snapshot.
export function writePeriodGatesToToml(table: TomlTable, config: PeriodGateConfig) {
  for (const [key] of periodGates) {
    const v = config[key];
    if (v === undefined) delete table[key];
    else table[key] = v === null ? false : key === 'min_ic_periods' ? BigInt(v) : v;
  }
}
