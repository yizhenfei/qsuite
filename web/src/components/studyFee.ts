import type { MarketDomain } from '../api/types';

export const STUDY_FEE_INPUT_ATTRS = {
  type: 'text',
  inputMode: 'decimal',
  autoComplete: 'off',
  placeholder: '0',
} as const;

export function defaultStudyFeeBps(market: MarketDomain | undefined): number {
  return market === 'crypto' ? 5 : 0;
}

export function formatStudyFeeBps(feeBps: number | undefined, market?: MarketDomain): string {
  const value = feeBps ?? defaultStudyFeeBps(market);
  return `${Object.is(value, -0) ? 0 : value} bps`;
}

export type StudyFeeParseResult =
  | { ok: true; value: number }
  | { ok: false; error: string };

export function parseStudyFeeBps(raw: string): StudyFeeParseResult {
  const trimmed = raw.trim();
  if (!trimmed) {
    return { ok: false, error: '请填写单边手续费率（0–500 bps）' };
  }
  const value = Number(trimmed);
  if (!Number.isFinite(value) || value < 0 || value > 500) {
    return { ok: false, error: '单边手续费率须为 0–500 之间的有限数字' };
  }
  return { ok: true, value: Object.is(value, -0) ? 0 : value };
}
