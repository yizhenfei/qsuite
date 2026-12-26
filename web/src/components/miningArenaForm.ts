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
  maxTurnover: { min: 0, max: 2, step: 'any' as const },
  minMarginBps: { min: 0, step: 'any' as const },
  minRankAutocorr: { min: -1, max: 1, step: 'any' as const },
};

export function parseArenaAdmissionGates(
  inputs: ArenaAdmissionGateInputs,
): { ok: true; value: ParsedArenaAdmissionGates } | { ok: false; error: string } {
  let max_two_sided_turnover: number | null = null;
  let min_margin_bps: number | null = null;
  let min_rank_autocorr_1d: number | null = null;

  if (inputs.maxTurnover.trim()) {
    max_two_sided_turnover = Number(inputs.maxTurnover);
    if (!Number.isFinite(max_two_sided_turnover) || max_two_sided_turnover <= 0 || max_two_sided_turnover > 2) {
      return { ok: false, error: '最大双边换手须在 (0, 2] 之间' };
    }
  }
  if (inputs.minMarginBps.trim()) {
    min_margin_bps = Number(inputs.minMarginBps);
    if (!Number.isFinite(min_margin_bps) || min_margin_bps < 0) {
      return { ok: false, error: '最低单位换手收益须为非负数值' };
    }
  }
  if (inputs.minRankAutocorr.trim()) {
    min_rank_autocorr_1d = Number(inputs.minRankAutocorr);
    if (!Number.isFinite(min_rank_autocorr_1d) || min_rank_autocorr_1d < -1 || min_rank_autocorr_1d > 1) {
      return { ok: false, error: '最低 1 日秩自相关须在 [-1, 1] 之间' };
    }
  }
  return {
    ok: true,
    value: { max_two_sided_turnover, min_margin_bps, min_rank_autocorr_1d },
  };
}
