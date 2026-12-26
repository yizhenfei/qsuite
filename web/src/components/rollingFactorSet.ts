import type {
  FactorSetFilterSpec,
  FactorSetItemSummary,
  FactorSetSliceRecord,
  FactorSource,
  FieldGroup,
  FieldGroupQuota,
  RollingWatermarkMode,
  StudyFactorSetRecord,
  StudySegment,
} from '../api/types.ts';

export const factorSources: Record<FactorSource, string> = {
  manual: '人工',
  llm: 'LLM 挖掘',
  gru: 'GRU 挖掘',
  gp: 'GP 演化',
  combine: '课题合成',
};

export const fieldGroupLabels: Record<FieldGroup, string> = {
  ohlcv: '日频量价',
  benchmark: '基准行情',
  industry: '行业中性',
  cap_valuation: '市值估值',
  fundamental: '财务基本面',
  flow_margin: '资金流/两融',
  intraday: '日内高频',
  ownership: '股权属性',
  event: '事件公告',
  etf: 'ETF 份额',
  crypto_orderflow: '加密订单流',
  crypto_perp: '永续基差/费率',
  crypto_sentiment: '加密情绪持仓',
};

export const rollingWatermarkModes: Record<RollingWatermarkMode, string> = {
  slice_end: '按切片截止日',
  segment_end: '按样本段截止日',
};

function formatRatioPercent(ratio: number): string {
  if (!Number.isFinite(ratio) || ratio === 0) return '0%';
  const raw = ratio.toString().toLowerCase();
  const [mantissa, expPart] = raw.split('e');
  const exp = (expPart ? Number.parseInt(expPart, 10) : 0) + 2;
  const negative = mantissa.startsWith('-');
  const unsigned = negative ? mantissa.slice(1) : mantissa;
  const dotIdx = unsigned.indexOf('.');
  const digits = (
    dotIdx >= 0 ? unsigned.slice(0, dotIdx) + unsigned.slice(dotIdx + 1) : unsigned
  ).replace(/^0+/, '');
  if (!digits) return '0%';
  const origFracLen = dotIdx >= 0 ? unsigned.length - dotIdx - 1 : 0;
  const shift = exp - origFracLen;
  let formatted: string;
  if (shift >= 0) {
    formatted = digits + '0'.repeat(shift);
  } else {
    const split = digits.length + shift;
    if (split > 0) {
      const frac = digits.slice(split).replace(/0+$/, '');
      formatted = frac ? `${digits.slice(0, split)}.${frac}` : digits.slice(0, split);
    } else {
      const frac = `${'0'.repeat(-split)}${digits}`.replace(/0+$/, '');
      formatted = frac ? `0.${frac}` : '0';
    }
  }
  return `${negative ? '-' : ''}${formatted}%`;
}

function formatQuotaRange(q: FieldGroupQuota): string {
  const parts: string[] = [];
  if (q.min != null) parts.push(`≥${q.min}`);
  if (q.max != null) parts.push(`≤${q.max}`);
  if (q.min_ratio != null) parts.push(`≥${formatRatioPercent(q.min_ratio)}`);
  if (q.max_ratio != null) parts.push(`≤${formatRatioPercent(q.max_ratio)}`);
  return parts.join(',');
}

export function formatWatermarkAndSourceTags(
  s: Pick<
    FactorSetFilterSpec,
    | 'rolling'
    | 'max_discovery_end_date'
    | 'sources'
    | 'exclude_sources'
    | 'include_field_groups'
    | 'exclude_field_groups'
    | 'field_group_quotas'
  >,
): string[] {
  const tags: string[] = [];
  if (s.rolling?.watermark_mode) {
    tags.push(`水印：${rollingWatermarkModes[s.rolling.watermark_mode]}`);
  }
  if (s.max_discovery_end_date) {
    tags.push(`水印 ≤ ${s.max_discovery_end_date}`);
  }
  if (s.sources?.length) {
    tags.push(`仅来源：${s.sources.map(src => factorSources[src]).join(' / ')}`);
  }
  if (s.exclude_sources?.length) {
    tags.push(`排除来源：${s.exclude_sources.map(src => factorSources[src]).join(' / ')}`);
  }
  if (s.include_field_groups?.length) {
    tags.push(`仅族系：${s.include_field_groups.map(g => fieldGroupLabels[g]).join(' / ')}`);
  }
  if (s.exclude_field_groups?.length) {
    tags.push(`排除族系：${s.exclude_field_groups.map(g => fieldGroupLabels[g]).join(' / ')}`);
  }
  if (s.field_group_quotas) {
    const entries = Object.entries(s.field_group_quotas) as [FieldGroup, FieldGroupQuota | undefined][];
    const formatted = entries
      .filter((entry): entry is [FieldGroup, FieldGroupQuota] => entry[1] != null)
      .map(([g, q]) => `${fieldGroupLabels[g]}(${formatQuotaRange(q)})`);
    if (formatted.length) {
      tags.push(`族系配额：${formatted.join(' · ')}`);
    }
  }
  return tags;
}

export type EnrichedFactorSetSlice = FactorSetSliceRecord & {
  prevSliceSeq: number | null;
  addedIds: number[];
  droppedIds: number[];
  retainedCount: number;
};

export type RollingSummary = {
  sliceCount: number;
  unionCount: number;
  firstEffective: string | null;
  lastEffective: string | null;
  meanSize: number | null;
  meanReplaced: number | null;
  meanJaccard: number | null;
};

export type UnionSortMode = 'active_desc' | 'ir_desc' | 'fitness_desc';

export function isRollingFactorSet(set: Pick<StudyFactorSetRecord, 'spec'>): boolean {
  return set.spec.rolling != null;
}

export function segmentDisplayName(segments: Pick<StudySegment, 'seq' | 'name'>[], segmentSeq: number): string {
  const matched = segments.find(seg => seg.seq === segmentSeq);
  return matched?.name || `第 ${segmentSeq} 段`;
}

export function computeSliceDiffs(slices: FactorSetSliceRecord[]): EnrichedFactorSetSlice[] {
  const sorted = [...slices].sort((a, b) => a.slice_seq - b.slice_seq);
  return sorted.map((slice, idx) => {
    if (idx === 0) {
      return {
        ...slice,
        prevSliceSeq: null,
        addedIds: [],
        droppedIds: [],
        retainedCount: slice.factor_ids.length,
      };
    }
    const prev = sorted[idx - 1];
    const prevSet = new Set(prev.factor_ids);
    const curSet = new Set(slice.factor_ids);
    const addedIds = slice.factor_ids.filter(id => !prevSet.has(id));
    const droppedIds = prev.factor_ids.filter(id => !curSet.has(id));
    return {
      ...slice,
      prevSliceSeq: prev.slice_seq,
      addedIds,
      droppedIds,
      retainedCount: slice.factor_ids.length - addedIds.length,
    };
  });
}

export function summarizeRollingSlices(
  slices: FactorSetSliceRecord[],
  unionCount: number,
): RollingSummary {
  if (!slices.length) {
    return {
      sliceCount: 0,
      unionCount,
      firstEffective: null,
      lastEffective: null,
      meanSize: null,
      meanReplaced: null,
      meanJaccard: null,
    };
  }
  const sorted = [...slices].sort((a, b) => a.slice_seq - b.slice_seq);
  const totalSize = sorted.reduce((acc, s) => acc + s.factor_ids.length, 0);
  const subsequent = sorted.slice(1);
  const jaccards = subsequent
    .map(s => s.jaccard_prev)
    .filter((v): v is number => v != null && Number.isFinite(v));
  const meanReplaced = subsequent.length
    ? subsequent.reduce((acc, s) => acc + s.replaced_count, 0) / subsequent.length
    : null;
  const meanJaccard = jaccards.length
    ? jaccards.reduce((acc, v) => acc + v, 0) / jaccards.length
    : null;

  return {
    sliceCount: sorted.length,
    unionCount,
    firstEffective: sorted[0].effective_date,
    lastEffective: sorted[sorted.length - 1].effective_date,
    meanSize: totalSize / sorted.length,
    meanReplaced,
    meanJaccard,
  };
}

export function filterRollingSlices(
  slices: EnrichedFactorSetSlice[],
  options: {
    search?: string;
    segmentSeq?: number | null;
    factorId?: number | null;
    desc?: boolean;
    factorMap?: Map<number, Pick<FactorSetItemSummary, 'name'>>;
    segmentNames?: Map<number, string>;
  },
): EnrichedFactorSetSlice[] {
  const { search = '', segmentSeq = null, factorId = null, desc = true, factorMap, segmentNames } = options;
  const term = search.trim().toLowerCase();
  const idNeedle = term.replace(/^#/, '');
  const ordered = desc ? [...slices].reverse() : [...slices];
  return ordered.filter(slice => {
    if (segmentSeq != null && slice.segment_seq !== segmentSeq) return false;
    if (factorId != null && !slice.factor_ids.includes(factorId)) return false;
    if (!term) return true;
    const segName = segmentNames?.get(slice.segment_seq) ?? `第 ${slice.segment_seq} 段`;
    const meta = `#${slice.slice_seq + 1} ${slice.effective_date} ${slice.window_start} ${slice.window_end} ${segName}`.toLowerCase();
    if (meta.includes(term)) return true;
    return slice.factor_ids.some(id => {
      if (idNeedle && String(id).includes(idNeedle)) return true;
      const name = factorMap?.get(id)?.name;
      return name != null && name.toLowerCase().includes(term);
    });
  });
}

function descNullable(a: number | null | undefined, b: number | null | undefined): number {
  const av = a != null && Number.isFinite(a) ? a : Number.NEGATIVE_INFINITY;
  const bv = b != null && Number.isFinite(b) ? b : Number.NEGATIVE_INFINITY;
  return bv - av;
}

export function sortUnionItems(
  items: FactorSetItemSummary[],
  sortMode: UnionSortMode,
): FactorSetItemSummary[] {
  return [...items].sort((a, b) => {
    if (sortMode === 'active_desc') {
      return (b.active_slices ?? 0) - (a.active_slices ?? 0)
        || descNullable(a.ir, b.ir)
        || a.factor_id - b.factor_id;
    }
    if (sortMode === 'ir_desc') {
      return descNullable(a.ir, b.ir)
        || (b.active_slices ?? 0) - (a.active_slices ?? 0)
        || a.factor_id - b.factor_id;
    }
    return descNullable(a.fitness, b.fitness)
      || (b.active_slices ?? 0) - (a.active_slices ?? 0)
      || a.factor_id - b.factor_id;
  });
}
