import type { TimeSeriesEvalReport } from '../types';

// tsc 检查当前报告的分段。旧版字段仅对历史 JSON 的读取方可见。
type Subperiod = TimeSeriesEvalReport['subperiods'][number];
const period = {
  index: 0, start_time_ms: 1733011200000, end_time_ms: 1733677200000, bars: 185,
  net_return: 0, net_sharpe: null, max_drawdown: 0,
} satisfies Subperiod;
({ ...period, net_sharpe: 0 } satisfies Subperiod);

// @ts-expect-error 分段没有 label
({ ...period, label: 'December' } satisfies Subperiod);
// @ts-expect-error 全期净收益属于 metrics
({ ...period, total_net_return: 0 } satisfies Subperiod);
// @ts-expect-error 当前报告只有全期日均换手
({ ...period, daily_turnover: 0 } satisfies Subperiod);
