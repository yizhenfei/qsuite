export interface ArenaAdmissionGateInputs {
  maxTurnover: string;
  minMarginBps: string;
  minRankAutocorr: string;
  minRankIc?: string;
  minRankIcAnnIr?: string;
}

export interface ParsedArenaAdmissionGates {
  max_two_sided_turnover: number | null;
  min_margin_bps: number | null;
  min_rank_autocorr_1d: number | null;
  min_rank_ic: number | null;
  min_rank_ic_ann_ir: number | null;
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
  minRankIc: {
    type: 'text' as const,
    inputMode: 'decimal' as const,
    autoComplete: 'off' as const,
    placeholder: '默认 0.015',
    title: '留空沿用系统默认 0.015；填写 (0, 1] 内数值作为该靶场主准入基线，例如 0.009 或 0.025',
  },
  minRankIcAnnIr: {
    type: 'text' as const,
    inputMode: 'decimal' as const,
    autoComplete: 'off' as const,
    placeholder: '默认 1.00',
    title: '留空沿用系统默认 1.00；填写 > 0 的年化 RankIC IR（单期 ICIR × sqrt(242 / ic_horizon)，如 5d 单期 0.22 ≈ 1.531）',
  },
};

export function parseArenaAdmissionGates(
  inputs: ArenaAdmissionGateInputs,
): { ok: true; value: ParsedArenaAdmissionGates } | { ok: false; error: string } {
  let max_two_sided_turnover: number | null = null;
  let min_margin_bps: number | null = null;
  let min_rank_autocorr_1d: number | null = null;
  let min_rank_ic: number | null = null;
  let min_rank_ic_ann_ir: number | null = null;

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
  const rawMinRankIc = (inputs.minRankIc ?? '').trim();
  if (rawMinRankIc) {
    min_rank_ic = Number(rawMinRankIc);
    if (!Number.isFinite(min_rank_ic) || min_rank_ic <= 0 || min_rank_ic > 1) {
      return { ok: false, error: '最低主周期 RankIC 须在 (0, 1] 之间' };
    }
  }
  const rawMinRankIcAnnIr = (inputs.minRankIcAnnIr ?? '').trim();
  if (rawMinRankIcAnnIr) {
    min_rank_ic_ann_ir = Number(rawMinRankIcAnnIr);
    if (!Number.isFinite(min_rank_ic_ann_ir) || min_rank_ic_ann_ir <= 0) {
      return { ok: false, error: '最低主周期年化 RankIC IR 须大于 0' };
    }
  }
  return {
    ok: true,
    value: {
      max_two_sided_turnover,
      min_margin_bps,
      min_rank_autocorr_1d,
      min_rank_ic,
      min_rank_ic_ann_ir,
    },
  };
}
