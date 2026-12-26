export interface ArenaAdmissionGateInputs {
  maxTurnover: string;
  minMarginBps: string;
  minRankAutocorr: string;
}

export interface ParsedArenaAdmissionGates {
  max_two_sided_turnover: number | null;
  min_margin_bps: number | null;
  min_rank_autocorr_1d: number | null;
}

export const ARENA_GATE_INPUT_ATTRS = {
  maxTurnover: {
    type: 'text' as const,
    inputMode: 'decimal' as const,
    autoComplete: 'off' as const,
    placeholder: '不限',
    title: '留空不限；填写 (0, 2] 内数值，例如 0.005 或 0.8',
  },
  minMarginBps: {
    type: 'text' as const,
    inputMode: 'decimal' as const,
    autoComplete: 'off' as const,
    placeholder: '不限',
    title: '留空不限；填写 >= 0 的数值（单位 bps）',
  },
  minRankAutocorr: {
    type: 'text' as const,
    inputMode: 'decimal' as const,
    autoComplete: 'off' as const,
    placeholder: '不限',
    title: '留空不限；填写 [-1, 1] 内数值',
  },
};

export function parseArenaAdmissionGates(
  inputs: ArenaAdmissionGateInputs,
): { ok: true; value: ParsedArenaAdmissionGates } | { ok: false; error: string } {
  let max_two_sided_turnover: number | null = null;
  let min_margin_bps: number | null = null;
  let min_rank_autocorr_1d: number | null = null;

  const rawMaxTurnover = inputs.maxTurnover.trim();
  if (rawMaxTurnover) {
    max_two_sided_turnover = Number(rawMaxTurnover);
    if (!Number.isFinite(max_two_sided_turnover) || max_two_sided_turnover <= 0 || max_two_sided_turnover > 2) {
      return { ok: false, error: '最大双边换手须在 (0, 2] 之间' };
    }
  }
  const rawMinMarginBps = inputs.minMarginBps.trim();
  if (rawMinMarginBps) {
    min_margin_bps = Number(rawMinMarginBps);
    if (!Number.isFinite(min_margin_bps) || min_margin_bps < 0) {
      return { ok: false, error: '最低单位换手收益须为非负数值' };
    }
  }
  const rawMinRankAutocorr = inputs.minRankAutocorr.trim();
  if (rawMinRankAutocorr) {
    min_rank_autocorr_1d = Number(rawMinRankAutocorr);
    if (!Number.isFinite(min_rank_autocorr_1d) || min_rank_autocorr_1d < -1 || min_rank_autocorr_1d > 1) {
      return { ok: false, error: '最低 1 日秩自相关须在 [-1, 1] 之间' };
    }
  }
  return {
    ok: true,
    value: { max_two_sided_turnover, min_margin_bps, min_rank_autocorr_1d },
  };
}
