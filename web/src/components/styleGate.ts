import type { StyleGateConfig } from '../api/types';

export type StyleInputs = Partial<Record<keyof StyleGateConfig, string>>;

export const styleMetrics = [
  { label: '市值', name: 'corr_size', keys: ['min_corr_size', 'max_corr_size', 'max_abs_corr_size'] },
  { label: '波动率', name: 'corr_vol', keys: ['min_corr_vol', 'max_corr_vol', 'max_abs_corr_vol'] },
] as const;

export function styleInputs(gate?: StyleGateConfig): StyleInputs {
  const values: StyleInputs = {};
  for (const { keys } of styleMetrics) {
    for (const key of keys) values[key] = String(gate?.[key] ?? '');
  }
  return values;
}

export function parseStyleGate(
  inputs: StyleInputs, universe: string, editing = false, inherited?: StyleGateConfig,
): { ok: true; value: StyleGateConfig } | { ok: false; error: string } {
  const value: StyleGateConfig = {};
  for (const { keys, name, label } of styleMetrics) {
    const disabled = name === 'corr_size' && universe.trim().toLowerCase() === 'all-etf';
    const [min, max, abs] = keys;
    for (const key of keys) {
      const raw = disabled ? '' : inputs[key]?.trim();
      if (!raw) {
        if (editing) value[key] = null;
        continue;
      }
      const n = Number(raw);
      const floor = key === abs ? 0 : -1;
      if (!Number.isFinite(n) || n < floor || n > 1) {
        return { ok: false, error: `${label}相关${key === abs ? '绝对值上限' : '阈值'}须在 [${floor}, 1] 之间` };
      }
      value[key] = n;
    }
    const cap = value[abs] ?? 1;
    if (Math.max(value[min] ?? -1, -cap) > Math.min(value[max] ?? 1, cap)) {
      return { ok: false, error: `${label}相关限制没有交集，请调整阈值` };
    }
    if (!disabled && inherited) {
      const bound = Math.min(cap, inherited[abs] ?? 1);
      const lo = Math.max(value[min] ?? -1, inherited[min] ?? -1, -bound);
      const hi = Math.min(value[max] ?? 1, inherited[max] ?? 1, bound);
      if (lo > hi) return { ok: false, error: `${label}相关限制与靶场门槛没有交集` };
    }
  }
  return { ok: true, value };
}

type EffectiveStyle = Partial<Record<`effective_${keyof StyleGateConfig}`, number | null>>;

export function styleConstraints(gate: StyleGateConfig & EffectiveStyle): string[] {
  const result: string[] = [];
  const read = (key: keyof StyleGateConfig) => gate[`effective_${key}`] ?? gate[key];
  for (const { name, keys } of styleMetrics) {
    const [min, max, abs] = keys.map(read);
    if (min != null) result.push(`${name} >= ${min}`);
    if (max != null) result.push(`${name} <= ${max}`);
    if (abs != null) result.push(`|${name}| <= ${abs}`);
  }
  return result;
}
