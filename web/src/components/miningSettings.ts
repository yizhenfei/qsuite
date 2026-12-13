import { parse, stringify } from 'smol-toml';
import type { TomlTable } from 'smol-toml';
import { api } from '../api/client';
import type { MiningSettings, MiningSettingsInput } from '../api/types';
import { numericParameters } from './llmParameters';

type Field = {
  key: string;
  label: string;
  kind: 'integer' | 'float' | 'boolean' | 'date' | 'grid' | 'select';
  min?: number;
  max?: number;
  optional?: boolean;
  options?: Record<string, string>;
};

const integer = (key: string, label: string, min = 0, max?: number, optional = false): Field =>
  ({ key, label, kind: 'integer', min, max, optional });
const decimal = (key: string, label: string, min?: number, max?: number): Field =>
  ({ key, label, kind: 'float', min, max });
const toggle = (key: string, label: string): Field => ({ key, label, kind: 'boolean' });

export const sections: { name: string; title: string; fields: Field[] }[] = [
  { name: 'llm', title: '生成参数', fields: [
    ...numericParameters.map(({ field, toml, label, min, max }) => field === 'temperature'
      ? decimal(toml, label, min, max)
      : integer(toml, label, min, max)),
    integer('max_repairs', '最大修复次数'),
    integer('library_sample_limit', '因子库采样上限'),
    integer('rejected_avoid_limit', '拒绝样本避让上限'),
    integer('crowded_library_limit', '拥挤因子样本上限'),
    integer('feedback_window_rounds', '反馈窗口（轮）'),
    toggle('exclude_market_specific_fields', '排除特定市场专属字段'),
  ] },
  { name: 'eval', title: '评测范围与组合', fields: [
    { key: 'start_date', label: '开始日期', kind: 'date' },
    { key: 'end_date', label: '结束日期（留空至最新）', kind: 'date', optional: true },
    { key: 'universe', label: '股票池', kind: 'select', options: {
      'all-stock': '全市场 A 股', '000905.SH': '中证 500', '000300.SH': '沪深 300', '000016.SH': '上证 50', 'all-etf': '场内 ETF',
    } },
    { key: 'neutralize', label: '中性化方式', kind: 'select', options: {
      sector: '一级行业', industry: '细分行业', market: '全市场', none: '不中性化',
    } },
    { key: 'exec_price', label: '成交价格', kind: 'select', options: { open: '次日开盘价', vwap: '日内均价（VWAP）' } },
    integer('min_list_days', '最小上市天数'),
    decimal('truncation', '单票权重上限', 0, 0.5),
    integer('decay', '信号衰减天数', 0, 60),
    decimal('booksize', '组合资金规模', 0),
    integer('ic_horizon', 'IC 预测期（天）', 1, 60),
  ] },
  { name: 'complexity_gate', title: '表达式复杂度', fields: [
    integer('max_ast_nodes', '最大语法树节点数', 1),
    integer('max_ast_depth', '最大语法树深度', 1),
    integer('max_params', '最大参数个数'),
  ] },
  { name: 'quality_gate', title: '质量门控', fields: [
    decimal('min_coverage_ratio', '最低覆盖率', 0, 1),
    integer('min_ic_periods', '最少 IC 期数'),
    decimal('max_limit_up_blocked_ratio', '涨停受阻比例上限', 0, 1),
    decimal('min_rank_ic_mean', '最低 RankIC 均值', 0, 1),
    decimal('min_rank_ic_ann_ir', '最低 RankIC 年化 IR'),
    decimal('min_rank_ic_t_stat', '最低 RankIC t 统计量'),
    decimal('min_monotonicity_corr', '最低单调性相关系数', -1, 1),
    decimal('min_ir', '最低 IR'),
    decimal('min_fitness', '最低 Fitness'),
    decimal('min_margin_bps', '最低单位交易收益（基点）'),
    decimal('max_two_sided_turnover', '最大双边换手', 0),
    decimal('min_positive_year_ratio', '最低正收益年占比', 0, 1),
    decimal('max_single_year_pnl_share', '单年盈亏占比上限', 0, 1),
    toggle('auto_flip_sign', '自动翻转负号'),
  ] },
  { name: 'window_probe', title: '窗口尺度探测', fields: [
    { key: 'grid', label: '探测窗口（天，逗号分隔）', kind: 'grid' },
    toggle('enabled', '启用窗口探测'),
    toggle('require_neighbor_support', '要求相邻窗口支持'),
  ] },
  { name: 'dedup_gate', title: '去重与替换', fields: [
    decimal('max_abs_rank_corr', '绝对秩相关系数上限', 0, 1),
    decimal('coarse_margin', '粗筛余量', 0, 1),
    integer('sample_days', '采样天数', 1),
    decimal('low_coverage_fallback', '低覆盖率回退阈值', 0, 1),
    decimal('replace_min_fitness_gain', '替换所需最低 Fitness 增幅', 0),
    decimal('replace_max_turnover_ratio', '替换时换手率倍数上限', 0),
    toggle('allow_replace', '允许替换旧因子'),
  ] },
  { name: 'budget', title: '单波预算', fields: [
    integer('max_rounds', '最大轮次', 1),
    integer('max_accepted', '最多入库因子数'),
    integer('max_total_tokens', 'Token 上限（留空不限）', 1, undefined, true),
    integer('patience_rounds', '连续无新增容忍轮数'),
  ] },
];

export type MiningConfig = Record<string, TomlTable>;

export function parseSettings(raw: string): MiningConfig {
  const config = parse(raw, { integersAsBigInt: true, unsafeKeyBehaviour: 'throw' }) as MiningConfig;
  for (const { name, fields } of sections) {
    const table = config[name];
    if (!table || typeof table !== 'object' || Array.isArray(table)) throw new Error(`缺少配置 [${name}]`);
    for (const { key, label, optional, kind } of fields) {
      const value = table[key];
      if (optional && value === undefined) continue;
      const valid = kind === 'boolean' ? typeof value === 'boolean'
        : kind === 'grid' ? Array.isArray(value) && value.every(v => typeof v === 'bigint')
        : kind === 'integer' ? typeof value === 'bigint'
        : kind === 'float' ? Number.isFinite(Number(value)) && ['number', 'bigint'].includes(typeof value)
        : typeof value === 'string' && !!value.trim();
      if (!valid) throw new Error(`${label}缺失或格式错误`);
    }
  }
  for (const key of ['protocol', 'endpoint', 'model', 'api_key', 'api_key_env', 'supports_json_object', 'reasoning_effort', 'extra_prompt']) {
    if (key in config.llm) throw new Error(`全站配置不能包含 llm.${key}`);
  }
  return config;
}

export function readSettings(input: MiningSettingsInput) {
  if (!Number.isSafeInteger(input.window_secs) || input.window_secs <= 0 || input.window_secs % 60 !== 0) throw new Error('成本观察窗口无效');
  return { config: parseSettings(input.config_toml), minutes: String(input.window_secs / 60) };
}

export function unpackSettings(settings: MiningSettings) {
  return { ...readSettings(settings.current), defaults: settings.defaults };
}

export async function loadMiningSettings(signal: AbortSignal) {
  return unpackSettings(await api.miningSettings(signal));
}

export type Edits = Record<string, string | boolean>;

export function applyEdits(config: MiningConfig, edits: Edits) {
  const result = { ...config };
  for (const { name, fields } of sections) {
    const table = { ...config[name] };
    result[name] = table;
    for (const { key, kind } of fields) {
      const value = edits[`${name}.${key}`];
      if (value === undefined) continue;
      if (typeof value === 'boolean') table[key] = value;
      else if (!value && kind !== 'grid') delete table[key];
      else if (kind === 'grid') {
        const days = value.trim() ? value.trim().split(/[,，\s]+/) : [];
        if (days.some(day => !/^\d+$/.test(day) || Number(day) < 1 || Number(day) > 252)) {
          throw new Error('探测窗口须为 1–252 之间的整数');
        }
        table[key] = days.map(day => BigInt(day));
      } else if (kind === 'integer') {
        const number = Number(value);
        table[key] = /^\d+$/.test(value) ? BigInt(value) : Number.isSafeInteger(number) ? BigInt(number) : number;
      } else if (kind === 'float') table[key] = Number(value);
      else table[key] = value;
    }
  }
  return result;
}

export function serializeConfig(config: MiningConfig) {
  return stringify(config, { numbersAsFloat: true });
}
