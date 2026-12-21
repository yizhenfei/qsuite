export const neutralizeLabels: Record<string, string> = {
  sector: '一级行业',
  sector_size: '一级行业+市值',
  industry: '细分行业',
  industry_size: '细分行业+市值',
  market: '全市场',
  market_size: '全市场+市值',
  none: '不中性化',
};

export const neutralizeOptions = [
  'sector', 'sector_size', 'industry', 'industry_size', 'market', 'market_size', 'none',
] as const;

export const neutralizeLabel = (id: string) => neutralizeLabels[id] ?? id;
export const isStockOnlyNeutralize = (id: string) => id !== 'market' && id !== 'none';
