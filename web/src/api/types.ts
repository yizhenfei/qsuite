export type AuthState = {
  enabled: boolean;
  role: 'admin' | 'research' | 'readonly' | null;
  via_token: boolean;
  authenticated: boolean;
  username: string | null;
};

export type Decimal = string;
export type JobStatus = 'queued' | 'running' | 'completed' | 'failed' | 'cancelled';
export type JobStatusFilter = JobStatus | 'ended';
export type JobSortField = 'id' | 'unit_cost' | 'fitness_cost';
export type JobSortOrder = 'asc' | 'desc';
export type EventStatus = 'pending' | 'verified' | 'approved' | 'rejected' | 'superseded' | 'resolved';

export type FactorKind = 'expr' | 'lgbm' | 'linear' | 'gru';
export type FactorStatus = 'draft' | 'evaluated' | 'accepted' | 'rejected';
export type FactorSource = 'manual' | 'llm' | 'gru' | 'gp' | 'combine';
export type FieldGroup =
  | 'ohlcv'
  | 'benchmark'
  | 'industry'
  | 'cap_valuation'
  | 'fundamental'
  | 'flow_margin'
  | 'intraday'
  | 'ownership'
  | 'event'
  | 'etf'
  | 'crypto_orderflow'
  | 'crypto_perp'
  | 'crypto_sentiment';
export type Cne5Sort = 'r2_total' | 'r2_style' | 'pure_rank_ic_ann_ir_5d' | 'ic_retention_5d';
export interface Cne5Thresholds {
  max_r2_total?: number;
  max_r2_style?: number;
  min_pure_rank_ic_ann_ir_5d?: number;
  min_abs_pure_rank_ic_ann_ir_5d?: number;
}
export interface Cne5Metrics {
  r2_total_mean: number | null;
  r2_style_mean: number | null;
  pure_rank_ic_ann_ir_5d: number | null;
  ic_retention_5d: number | null;
}
export interface Cne5Coverage {
  ret_kind: 'o2o' | 'c2c';
  candidate_count: number;
  evaluated_count: number;
  missing_count: number;
  invalid_count: number;
}
export type Cne5Summary = Record<Exclude<keyof Cne5Metrics, 'ic_retention_5d'>,
  { mean: number; p25: number; p50: number; p75: number } | null>;
export type FactorSort =
  | Cne5Sort
  | 'id'
  | 'ir'
  | 'fitness'
  | 'rank_ic_ir'
  | 'ann_excess_return'
  | 'max_drawdown'
  | 'two_sided_turnover'
  | 'net_top5_excess_5d'
  | 'net_top5_excess_10d'
  | 'created_at'
  | 'updated_at';
export type FactorSortOrder = 'asc' | 'desc';
export type StudySignalRole = 'models' | 'factors';
export type StudySortField = 'updated_at' | 'id' | 'factors';

export interface FactorQuery {
  filter?: string;
  cne5_ret_kind?: 'o2o' | 'c2c';
  study_id?: number;
  segment_seq?: number;
  market?: MarketDomain;
  mining_arena_id?: number;
  verdict?: string;
  status?: FactorStatus;
  kind?: FactorKind;
  kinds?: string;
  signal_role?: StudySignalRole;
  source?: FactorSource;
  exclude_source?: string;
  field_group?: string;
  max_discovery_end_date?: string;
  universe?: string;
  q?: string;
  sort?: FactorSort;
  order?: FactorSortOrder;
  limit?: number;
  offset?: number;
}

export interface FactorRecord {
  id: number;
  kind: FactorKind;
  name: string | null;
  description: string | null;
  expr_toml: string | null;
  expr_hash: string;
  canonical_hash?: string | null;
  oriented_canonical_hash?: string | null;
  field_groups?: FieldGroup[];
  status: FactorStatus;
  status_note: string | null;
  source: FactorSource;
  source_model: string | null;
  discovery_end_date?: string | null;
  created_at: string;
  updated_at: string;
  parent_ids: number[];
}

interface PortfolioMetrics {
  excess_pnl: number;
  total_excess_return: number;
  ann_excess_return: number;
  ann_raw_return: number;
  ann_excess_vol: number | null;
  ir: number | null;
  max_drawdown: number;
  max_dd_days: number;
  calmar: number | null;
  win_days_ratio: number;
  fitness: number | null;
  avg_long_count: number;
  avg_pool_count: number;
  one_sided_turnover: number | null;
  two_sided_turnover: number | null;
  margin_bps: number | null;
}

export type MarketDomain = 'cn_a' | 'crypto';

export interface TimeSeriesSubperiodMetric {
  index: number;
  start_time_ms: number;
  end_time_ms: number;
  bars: number;
  net_return: number;
  net_sharpe: number | null;
  max_drawdown: number;
}

export interface TimeSeriesEvalMetrics {
  bars: number;
  days: number;
  total_net_return: number;
  total_gross_return: number;
  total_funding_drag: number;
  total_fee_drag: number;
  ann_net_return: number;
  net_sharpe: number | null;
  gross_sharpe: number | null;
  net_sortino: number | null;
  net_calmar: number | null;
  max_drawdown: number;
  max_dd_duration_days: number;
  profit_factor: number | null;
  net_bps_per_turnover: number | null;
  daily_turnover: number;
  long_net_sharpe: number | null;
  long_net_return: number;
  short_net_sharpe: number | null;
  short_net_return: number;
  benchmark_net_return: number;
  excess_vs_hodl: number;
  positive_subperiod_ratio: number;
  worst_subperiod_sharpe: number | null;
  active_exposure_ratio: number;
  valid_coverage_ratio: number;
  first_valid_time_ms: number | null;
  signal_half_life_bars: number | null;
  bankrupted: boolean;
  bankruptcy_time_ms: number | null;
}

export interface TimeSeriesDailyRow {
  day_utc_ms: number;
  avg_position: number;
  net_return: number;
  gross_return: number;
  fee_drag: number;
  funding_drag: number;
  turnover: number;
  equity: number;
  benchmark_equity: number;
}

export interface TimeSeriesEvalReport {
  expr_hash: string;
  eval_config_hash: string;
  interval: string;
  instruments: string[];
  position_mode: 'long_short' | 'long_only';
  exec_price?: 'open' | 'vwap';
  fee_bps: number;
  start_time_ms: number;
  end_time_ms: number;
  data_cutoff_time_ms: number;
  metrics: TimeSeriesEvalMetrics;
  subperiods: TimeSeriesSubperiodMetric[];
  daily_curve: TimeSeriesDailyRow[];
}

export interface CryptoMarketStatus {
  available: boolean;
  latest_bar_time_ms: number | null;
  instruments_count: number;
  intervals: string[];
}

export interface FactorEvalSummary extends PortfolioMetrics {
  market?: MarketDomain;
  bar_interval?: string;
  fee_bps?: number;
  ts_metrics_json?: string | null;
  id: number;
  eval_config_hash: string;
  data_latest_date: string;
  start_date: string;
  end_date: string;
  trading_days: number;
  universe: string;
  benchmark: string;
  min_list_days: number;
  neutralize: string;
  exec_price: string;
  truncation: number;
  decay: number;
  booksize: number;
  ic_horizon: number;
  param_overrides_json: string;
  ic_periods: number;
  ic_mean: number | null;
  ic_ann_ir: number | null;
  rank_ic_mean: number | null;
  rank_ic_ir: number | null;
  rank_ic_ann_ir: number | null;
  monotonicity: number | null;
  top_bottom_spread_ann: number | null;
  rank_ic_1d?: number | null;
  rank_ic_ir_1d?: number | null;
  rank_ic_ir_ann_1d?: number | null;
  rank_ic_5d?: number | null;
  rank_ic_ir_5d?: number | null;
  rank_ic_ir_ann_5d?: number | null;
  rank_ic_10d?: number | null;
  rank_ic_ir_10d?: number | null;
  rank_ic_ir_ann_10d?: number | null;
  rank_ic_20d?: number | null;
  rank_ic_ir_20d?: number | null;
  rank_ic_ir_ann_20d?: number | null;
  top5_ann_excess_10d?: number | null;
  top5_ir_10d?: number | null;
  top5_one_sided_turnover_10d?: number | null;
  top10_ann_excess_10d?: number | null;
  top10_ir_10d?: number | null;
  top10_one_sided_turnover_10d?: number | null;
  top5_ann_excess_20d?: number | null;
  top5_ir_20d?: number | null;
  top5_one_sided_turnover_20d?: number | null;
  top10_ann_excess_20d?: number | null;
  top10_ir_20d?: number | null;
  top10_one_sided_turnover_20d?: number | null;
  evaluated_at: string;
}

export interface FactorYearlyMetrics extends PortfolioMetrics {
  year: number;
  trading_days: number;
}

export interface QuantileSummary {
  buckets: { label: string; ann_excess_return: number; ir: number | null }[];
  top_bottom_spread_ann: number;
  monotonicity: number | null;
}

export interface ScopeCoverage {
  daily: { date: string; universe_count: number; prediction_count: number; signal_count: number }[];
  prediction_ratio: number | null;
  universe_ratio: number | null;
}

export interface FactorEvalWithDetail extends FactorEvalSummary {
  detail: { yearly_breakdown: FactorYearlyMetrics[]; quantiles: QuantileSummary | null; scope_coverage?: ScopeCoverage | null };
}

export interface FactorListItem {
  cne5?: Cne5Metrics;
  segment_history?: FactorSegmentEval[];
  factor: FactorRecord;
  eval: FactorEvalSummary | null;
  job_id?: number | null;
  proposal_id?: number | null;
}

export interface FactorPage {
  cne5_coverage?: Cne5Coverage;
  items: FactorListItem[];
  total: number;
  universes: string[];
  status_counts: Record<FactorStatus | 'total', number>;
}

export interface RelatedFactorSummary {
  id: number;
  kind: FactorKind;
  name: string | null;
  status: FactorStatus;
  universe: string | null;
  ir: number | null;
  fitness: number | null;
}

export type WindowMode = 'rolling' | 'expanding';
export type LabelMode = 'excess_return' | 'cs_rank';
export type FeaturePreprocess = 'none' | 'cs_zscore' | 'cs_rank';
export type LgbmObjective = 'regression' | 'huber';

export interface LgbmTrainParams {
  objective: LgbmObjective;
  num_boost_round: number;
  early_stopping_rounds: number;
  learning_rate: number;
  num_leaves: number;
  max_depth: number;
  min_data_in_leaf: number;
  feature_fraction: number;
  bagging_fraction: number;
  bagging_freq: number;
  lambda_l1: number;
  lambda_l2: number;
  monotone_constraints?: number[] | null;
  seed: number;
  num_threads: number;
}

export type OwnershipType =
  | 'central_soe'
  | 'local_soe'
  | 'private'
  | 'foreign'
  | 'no_controller'
  | 'other';

export interface SampleFilter {
  min_circ_cap_yi?: number | null;
  min_circ_cap_pct?: number | null;
  min_avg_amount_20d_wan?: number | null;
  min_avg_amount_pct?: number | null;
  min_price?: number | null;
  min_list_days?: number | null;
  exclude_st?: boolean;
  exclude_star?: boolean;
  exclude_bj?: boolean;
  exclude_suspended?: boolean;
  exclude_entry_limit_up?: boolean;
  ownership_types?: OwnershipType[] | null;
}

export interface SampleOptions {
  scope_universe?: string | null;
  sample_filter?: SampleFilter | null;
  rank_within_filtered?: boolean | null;
  predict_scope?: 'filtered' | 'all' | null;
}

export type CombineModelKind = 'lgbm' | 'linear';
export type LinearMethod = 'regularized' | 'equal_rank' | 'winsor_zscore' | 'ic_ir_linear' | 'fixed_weights';
export type MissingLegPolicy = 'zero_fill' | 'renormalize';
export type LinearLoss = 'squared' | 'huber';
export type LinearValidMetric = 'rank_ic' | 'loss';

export interface LinearTrainParams {
  method?: LinearMethod;
  loss: LinearLoss;
  alpha: number;
  alpha_grid?: number[] | null;
  valid_metric: LinearValidMetric;
  l1_ratio: number;
  huber_delta?: number | null;
  standardize_features: boolean;
  fit_intercept: boolean;
  non_negative?: boolean | null;
  time_decay_halflife?: number | null;
  clip_sigma?: number | null;
  shrinkage?: number | null;
  weights?: Record<string, number> | null;
  missing_policy?: MissingLegPolicy;
  min_valid_feature_ratio: number;
  max_iter: number;
  tol: number;
}

export type PostNeutralizeStyle = 'vol' | 'size' | 'vol_size';
export type PostNeutralizeControls = 'sector_size' | 'sector' | 'none';
export interface PostNeutralizeConfig {
  style: PostNeutralizeStyle;
  lookback_days?: number;
  strength: number;
  controls?: PostNeutralizeControls;
}

export type Cne5Style = 'size' | 'beta' | 'momentum' | 'resvol' | 'nlsize' | 'bp'
  | 'liquidity' | 'ey' | 'growth' | 'leverage';
export type FeatureNeutralizeConfig =
  | { mode: 'sector_size'; controls?: null; cne5_styles?: null }
  | { mode: 'cne5'; controls?: 'sector' | 'none' | null; cne5_styles?: Cne5Style[] | null };

export interface TrainingOptions extends SampleOptions {
  feature_neutralize?: FeatureNeutralizeConfig | null;
}

export interface CombineConfig extends TrainingOptions {
  window_mode: WindowMode;
  train_window: number;
  valid_window: number;
  retrain_every: number;
  embargo_days: number | null;
  label_horizon: number;
  label_mode: LabelMode;
  signal_ema_halflife?: number | null;
  post_neutralize?: PostNeutralizeConfig | null;
  extra_factor_ids?: number[] | null;
  ts_zscore_factor_ids?: number[] | null;
  monotone_by_factor?: Record<string, number> | null;
  ts_norm_window?: number | null;
  preprocess: FeaturePreprocess;
  lgbm: LgbmTrainParams;
  linear?: LinearTrainParams | null;
}

export interface CombineFactorRef { id: number; name: string }
export interface CombineParamChange { field: string; label: string; before: string; after: string }
export interface CombineDiff {
  base_factor_id: number;
  base_factor_name: string | null;
  base_feature_count: number;
  current_feature_count: number;
  added_factors: CombineFactorRef[];
  removed_factors: CombineFactorRef[];
  param_changes: CombineParamChange[];
}

export type StudyCombineRunStatus = 'queued' | 'running' | 'completed' | 'cancelled' | 'failed';
export type CombineRunListFilter = StudyCombineRunStatus | 'ended';

export type FactorSetSourceKind = 'seed_import' | 'derived' | 'model_prune' | 'manual';
export type FactorSetStatus = 'queued' | 'running' | 'ready' | 'cancelled' | 'failed';
export type FactorSetCombineOp = 'union' | 'intersect' | 'subtract';
export type FactorSetPriority =
  | 'pure_rank_ic_ann_ir_5d'
  | 'fitness'
  | 'ir'
  | 'abs_rank_ic_ir'
  | 'low_turnover'
  | 'net_top5_excess_5d'
  | 'net_top5_excess_10d';

export type RollingWatermarkMode = 'slice_end' | 'segment_end';

export interface FactorSetRollingSpec {
  step_bars: number;
  window_bars: number;
  eval_horizon: number;
  head_quantile?: number;
  max_replacements?: number | null;
  auto_import_global?: boolean;
  watermark_mode?: RollingWatermarkMode | null;
}

export interface FieldGroupQuota {
  min?: number | null;
  max?: number | null;
  min_ratio?: number | null;
  max_ratio?: number | null;
}

export interface FieldGroupQuotaShortfall {
  field_group: FieldGroup;
  required_min: number;
  actual_count: number;
}

export interface FactorSetSliceRecord {
  cne5?: { coverage: Cne5Coverage; members: Record<string, Cne5Metrics>; summary: Cne5Summary };
  set_id: number;
  segment_seq: number;
  slice_seq: number;
  window_start: string;
  window_end: string;
  effective_date: string;
  eval_config_hash: string;
  factor_ids: number[];
  field_group_counts?: Partial<Record<FieldGroup, number>>;
  quota_shortfalls?: FieldGroupQuotaShortfall[];
  replaced_count: number;
  jaccard_prev: number | null;
  created_at: string;
}

export interface FactorSetFilterSpec extends Cne5Thresholds {
  cne5_ret_kind?: 'o2o' | 'c2c';
  scope_universe?: string | null;
  accepted_only?: boolean;
  parent_set_id?: number | null;
  parent_snapshot_version?: number;
  secondary_set_id?: number | null;
  combine_op?: FactorSetCombineOp | null;
  eval_start?: string | null;
  eval_end?: string | null;
  neutralize?: string | null;
  rolling?: FactorSetRollingSpec | null;
  max_discovery_end_date?: string | null;
  sources?: FactorSource[];
  exclude_sources?: FactorSource[];
  include_field_groups?: FieldGroup[];
  exclude_field_groups?: FieldGroup[];
  field_group_quotas?: Partial<Record<FieldGroup, FieldGroupQuota>>;
  round_trip_cost_bps?: number | null;
  min_ir?: number | null;
  min_fitness?: number | null;
  min_abs_rank_ic?: number | null;
  max_two_sided_turnover?: number | null;
  min_two_sided_turnover?: number | null;
  min_autocorr?: number | null;
  max_autocorr?: number | null;
  min_positive_year_ratio?: number | null;
  min_net_top5_excess_5d?: number | null;
  min_net_top5_excess_10d?: number | null;
  min_coverage?: number | null;
  min_margin_bps?: number | null;
  min_top5_ir?: number | null;
  min_top5_ir_5d?: number | null;
  min_top5_ir_10d?: number | null;
  min_top5_ir_20d?: number | null;
  min_top5_ann_excess_5d?: number | null;
  min_top5_ann_excess_10d?: number | null;
  max_top5_one_sided_turnover_5d?: number | null;
  max_top5_one_sided_turnover_10d?: number | null;
  max_abs_rank_corr?: number | null;
  max_factors?: number | null;
  exact_orthogonal?: boolean;
  sort_by?: FactorSetPriority;
  include_ids?: number[];
  exclude_ids?: number[];
  exclude_set_ids?: number[];
}

export interface FactorSetItemSummary {
  cne5?: Cne5Metrics;
  factor_id: number;
  name: string | null;
  description: string | null;
  field_groups?: FieldGroup[];
  ir: number | null;
  fitness: number | null;
  rank_ic_mean: number | null;
  rank_ic_ir: number | null;
  ann_excess_return: number | null;
  two_sided_turnover: number | null;
  rank_autocorr_1d: number | null;
  positive_year_ratio: number | null;
  folded_count: number;
  has_fingerprint: boolean;
  active_slices?: number;
  total_slices?: number;
}

export interface FactorSetPreview {
  cne5_coverage?: Cne5Coverage;
  source_count: number;
  metric_passed_count: number;
  corr_folded_count: number;
  missing_fingerprint_count: number;
  selected_count: number;
  items_truncated?: boolean;
  cycle_mix?: string | null;
  mean_ir: number | null;
  mean_fitness: number | null;
  mean_turnover: number | null;
  mean_autocorr: number | null;
  field_group_counts?: Partial<Record<FieldGroup, number>>;
  items: FactorSetItemSummary[];
}

export interface StudyFactorSetRecord {
  id: number;
  study_id: number;
  name: string;
  description: string | null;
  source_kind: FactorSetSourceKind;
  snapshot_version?: number;
  source_arena_ids?: number[];
  status: FactorSetStatus;
  build_task_id: number | null;
  build_stage: string | null;
  progress_done: number;
  progress_total: number | null;
  error_message: string | null;
  source_model_id: number | null;
  spec: FactorSetFilterSpec;
  parent_set_id: number | null;
  secondary_set_id: number | null;
  parent_set_name: string | null;
  secondary_set_name: string | null;
  source_model_name: string | null;
  source_seed_run_id: number | null;
  folded_count?: number;
  factor_count: number;
  slice_count?: number;
  mean_ir: number | null;
  mean_fitness: number | null;
  mean_turnover: number | null;
  mean_autocorr: number | null;
  tags?: string[];
  archived_at?: string | null;
  created_at: string;
  updated_at: string;
}

export interface StudyFactorSetPage {
  items: StudyFactorSetRecord[];
  total: number;
  limit: number;
  offset: number;
}

export interface StudyFactorSetDetail extends StudyFactorSetRecord {
  cne5_summary?: Cne5Summary;
  cne5_coverage?: Cne5Coverage;
  factor_ids: number[];
  unattached_ids?: number[];
  field_group_counts?: Partial<Record<FieldGroup, number>>;
  quota_shortfalls?: FieldGroupQuotaShortfall[];
  items: FactorSetItemSummary[];
  slices?: FactorSetSliceRecord[];
}

export interface FactorSetSliceDetail {
  scope_universe?: string | null;
  slice: FactorSetSliceRecord;
  items: FactorSetItemSummary[];
  prev_slice_seq?: number | null;
  added_ids?: number[];
  dropped_ids?: number[];
  dropped_items?: FactorSetItemSummary[];
}

export interface CreateStudyFactorSetInput {
  name: string;
  description?: string | null;
  source_kind?: FactorSetSourceKind;
  source_model_id?: number | null;
  spec?: FactorSetFilterSpec;
  factor_ids?: number[] | null;
}

export interface UpdateStudyFactorSetInput {
  name?: string | null;
  description?: string | null;
}

export interface CreateStudyCombineRunInput {
  factor_set_id?: number | null;
  target_name: string | null;
  description: string | null;
  tags?: string[];
  base_factor_id: number | null;
  input_factor_ids: number[] | null;
  combine_config: CombineConfig;
}

export interface StudyCombineDryRun {
  factor_count: number;
  selection_universe: string;
  train_universe: string;
  predict_universe: string;
  resolved_config: CombineConfig;
}

export interface StudyCombineRunRecord extends CreateStudyCombineRunInput {
  selection_universe?: string;
  factor_set_name?: string | null;
  id: number;
  study_id: number;
  segment_seq: number;
  status: StudyCombineRunStatus;
  input_factor_ids: number[];
  combine_diff: CombineDiff | null;
  done_folds: number;
  total_folds: number;
  result_factor_id: number | null;
  result_factor_name: string | null;
  error_message: string | null;
  consecutive_failures: number;
  archived_at?: string | null;
  created_at: string;
  started_at: string | null;
  updated_at: string;
  finished_at: string | null;
}

export interface StudyCombineRunDetail extends StudyCombineRunRecord { log_text: string }
export interface SingleFactorBenchmark {
  factor_id: number;
  name: string | null;
  segment_seq: number;
  ir: number | null;
  fitness: number | null;
  rank_ic_ir: number | null;
  ann_excess_return: number;
}

export interface LgbmFactorSpec {
  selection_universe?: string;
  factor_set_id?: number | null;
  factor_set_name?: string | null;
  base_factor_id?: number | null;
  combine_diff?: CombineDiff | null;
  train_universe: string;
  train_benchmark: string;
  train_min_list_days: number;
  train_start_date: string;
  train_end_date: string;
  oos_predicted_cells: number;
  combine_config: CombineConfig;
  input_factors: { id: number | null; name: string; expr_hash: string; warmup_days: number; expr_toml: string }[];
  extra_factors?: { id: number | null; name: string; expr_hash: string; warmup_days: number; expr_toml: string }[];
  folds: {
    fold_index: number;
    slice_seq?: number | null;
    train_start: string;
    train_end: string;
    valid_start: string | null;
    valid_end: string | null;
    pred_start: string;
    pred_end: string;
    train_samples: number;
    valid_samples: number;
    pred_samples: number;
    pool?: { days: number; before: number; after: number; skipped_days: number };
    iterations_run: number;
    best_iteration: number;
    best_valid_loss: number | null;
    selected_alpha?: number | null;
    active_features?: number | null;
  }[];
  feature_importance: {
    active_folds?: number;
    total_folds?: number;
    factor_id: number | null;
    name: string;
    expr_hash: string;
    gain: number;
    gain_share: number;
    split: number;
    split_share: number;
    mean_coef?: number | null;
    coef_std?: number | null;
    is_extra?: boolean;
  }[];
}

export interface FactorFullDetail {
  input_issue?: { kind: 'mismatch' | 'unverified'; message: string };
  curation?: FactorCurationRecord | null;
  segment_history?: FactorSegmentEval[];
  factor: FactorRecord;
  eval?: FactorEvalSummary | null;
  parents: RelatedFactorSummary[];
  children: RelatedFactorSummary[];
  evals: FactorEvalWithDetail[];
  gru_spec?: GruFactorSpec | null;
  lgbm_spec: LgbmFactorSpec | null;
  arena_memberships?: FactorArenaMembership[];
}

export type UpdateFactor = Partial<Pick<FactorRecord, 'status' | 'name' | 'description' | 'status_note'>>;

type PathSource = 'cli' | 'env' | 'config' | 'derived';

export interface StorageStatus {
  home_dir: string;
  home_source: PathSource;
  market_dir: string;
  db_path: string;
  blobs_dir: string;
  log_dir: string;
  log_source: PathSource;
  cache_dir: string;
  cache_source: PathSource;
  backup_dir: string;
  backup_source: PathSource;
  home_free_bytes: number | null;
  home_total_bytes: number | null;
  home_free_percent: number | null;
  backup_free_bytes: number | null;
  db_size_bytes: number | null;
  wal_size_bytes: number | null;
  last_backup_at?: string | null;
  last_quick_check_at?: string | null;
  active_alerts?: JsonValue[];
}

export interface WorkerNode {
  gru_backend?: GruBackendCapability;
  worker_id: number;
  name: string;
  kind: 'local' | 'remote';
  peer_addr: string;
  connected_at: string;
  state: 'active' | 'draining';
  cpu_cores: number;
  compute_threads: number;
  total_memory_mb: number;
  active_batches: number;
  active_jobs: number[];
  active_task_ids: number[];
  field_cache_used_mb: number;
  field_cache_limit_mb: number;
  dedup_cache_used_mb: number;
  dedup_cache_limit_mb: number;
  cas_disk_used_mb: number;
  cas_disk_limit_mb: number;
  warm_scopes_count: number;
}

export interface WorkerClusterNode extends Omit<WorkerNode, 'state' | 'kind'> {
  session_id: string;
  state_version: number;
  state: 'active' | 'ready' | 'draining' | 'starting' | 'offline' | string;
  kind: 'local' | 'remote' | 'fixed_remote' | 'elastic_cloud' | string;
  effective_threads: number;
  utilization: number | null;
  inflight_chunks: number;
  reserve_secs: number | null;
  memory_used_mb: number;
  memory_limit_mb: number;
  cache_hit_ratio: number | null;
  wait_reason: string | null;
}

export interface WorkerClusterSummary {
  node_count: number;
  nodes: WorkerClusterNode[];
  connected_threads?: number;
  effective_threads: number;
  available_threads: number;
  utilization: number | null;
  remaining_core_secs: number;
  eta_secs: number | null;
}

export type ReleaseStage =
  | 'preflight'
  | 'building'
  | 'backing_up'
  | 'cutting_over'
  | 'observing'
  | 'cli_updating'
  | 'succeeded'
  | 'rolled_back'
  | 'halted';

export type ReleaseAction = 'deploy' | 'rollback';
export type ReleaseObservationVerdict = 'healthy' | 'needs_review' | 'hard_rollback';

export interface LiveVersionInfo {
  version: string;
  build_id: string;
  short_sha: string;
  protocol_version: number;
}

export interface ReleaseObservation {
  round: number;
  total_rounds: number;
  last_verdict: ReleaseObservationVerdict | null;
}

export interface CurrentReleaseInfo {
  release_id: string;
  action: ReleaseAction;
  stage: ReleaseStage;
  target_short: string | null;
  target_build_id: string | null;
  from_short: string | null;
  has_migration: boolean;
  started_at: string;
  updated_at: string;
  finished_at: string | null;
  stale: boolean;
  observation: ReleaseObservation | null;
  summary: string | null;
}

export interface ReleaseHistoryItem {
  deployed_at: string;
  action: ReleaseAction;
  short_sha: string;
  build_id: string | null;
  prev_short: string | null;
  has_migration: boolean;
  ci_verified: boolean;
  protocol_version: number | null;
  result: string;
}

export interface ReleasesResponse {
  live: LiveVersionInfo;
  current_release: CurrentReleaseInfo | null;
  history: ReleaseHistoryItem[];
}

export interface ServiceStatus {
  version: string;
  build_id?: string;
  protocol_version?: number;
  uptime_secs: number;
  job_counts: Record<JobStatus, number>;
  local_enabled: boolean;
  max_active_tasks: number;
  active_tasks: number;
  running_tasks: number;
  pausing_tasks: number;
  cancelling_tasks: number;
  queued_tasks: number;
  online_remote_workers: number;
  total_compute_threads: number;
  running_jobs: number;
  pending_maintenance_events: number;
  pending_pricing_changes?: number;
  qworker_available: boolean;
  usd_to_cny: Decimal;
  crypto_market?: CryptoMarketStatus;
  storage: StorageStatus;
}

export interface CostPolicy {
  max_cost_per_factor: Decimal | null;
  window_secs: number;
  max_total_cost: Decimal | null;
  max_total_output_tokens?: number | null;
}

export type UpdateCostPolicyInput = Pick<CostPolicy, 'window_secs'> & Partial<Omit<CostPolicy, 'window_secs'>>;

export interface SubmitJobInput {
  mining_arena_id: number;
  title: string;
  model_id: number;
  config_toml: string;
  extra_prompt?: string | null;
  cost_policy: UpdateCostPolicyInput;
}

export interface Job extends CostPolicy {
  active_workers?: string[];
  mining_arena_id: number;
  id: number;
  model_id: number;
  pricing_model: string;
  reasoning_effort: string | null;
  kind: string;
  status: JobStatus;
  title: string;
  currency: string;
  stop_reason: string | null;
  error_message: string | null;
  total_rounds: number;
  total_generated: number;
  total_accepted: number;
  fitness_cost: string | null;
  total_rejected_syntax: number;
  total_hash_dup: number;
  total_quality_failed: number;
  total_too_correlated: number;
  total_cost: Decimal;
  max_total_output_tokens: number | null;
  total_output_tokens: number;
  active_secs: number;
  waves_completed: number;
  consecutive_failures: number;
  current_run_id: number | null;
  wait_reason?: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  updated_at: string;
  window: {
    window_cost: Decimal;
    window_accepted: number;
    cost_per_factor: Decimal | null;
  };
}

export type MiningLlmReconcileAction = 'discard_and_resume' | 'abort';

export interface JobDetail extends Job {
  config_toml: string | null;
  state_version: number;
  unconfirmed_llm_requests: number;
  reconcile_actions: MiningLlmReconcileAction[];
}

type JsonValue = string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue };

export interface RoundMetrics {
  id: number;
  job_id: number;
  round_no: number;
  wave_no: number;
  run_id: number;
  recorded_at: string;
  generated: number;
  accepted: number;
  quality_failed: number;
  too_correlated: number;
  hash_dup: number;
  rejected_syntax: number;
  input_cache_hit_tokens: number;
  input_cache_miss_tokens: number;
  output_tokens: number;
  pricing_tier: string;
  round_cost: Decimal;
  currency: string;
  active_ms: number;
  timing: JsonValue;
}

export interface LogChunk {
  content: string;
  offset: number;
  next_offset: number;
  file_size: number;
  eof: boolean;
}

export type MiningMessageRole = 'system' | 'user' | 'assistant';

export interface MiningMessage {
  id: number;
  run_id: number;
  round_no: number;
  seq: number;
  role: MiningMessageRole;
  content: string;
  reasoning_content: string | null;
  parse_error: string | null;
  prompt_tokens: number | null;
  cached_tokens: number | null;
  completion_tokens: number | null;
  llm_ms: number | null;
  created_at: string;
}

export interface RunConversation {
  wave_no: number;
  run_id: number;
  model: string | null;
  status: string | null;
  started_at: string | null;
  messages: MiningMessage[];
}

export interface JobConversations {
  job_id: number;
  runs: RunConversation[];
}

export interface LlmProviderInput {
  max_concurrent_requests?: number;
  requires_approval?: boolean;
  sort_order: number;
  id: string;
  name: string;
  protocol: string;
  endpoint: string;
}

export interface LlmProvider extends LlmProviderInput {
  created_at: string;
  updated_at: string;
  api_key_configured: boolean;
  api_key_masked: string | null;
}

export interface PricingParserSetting {
  model_id: number | null;
}

export interface MiningUniverse {
  id: string;
  name: string;
  coverage_start: string | null;
  monthly_approximation: boolean;
}

export interface MiningBenchmark {
  id: string;
  name: string;
  daily_start: string;
  daily_end: string;
}

export interface MiningSettingsInput {
  config_toml: string;
  window_secs: number;
}

export interface MiningSettings {
  current: MiningSettingsInput;
  defaults: MiningSettingsInput;
}

export interface AutoscalerRuntimeSettings {
  scale_up_debounce_secs: number;
  target_backlog_secs: number;
  boot_estimate_secs: number;
  boot_timeout_secs: number;
  check_interval_secs: number;
  enabled: boolean;
  max_instances: number;
  idle_shutdown_secs: number;
  allow_pay_as_you_go_fallback: boolean;
}

export type UpdateAutoscalerSettingsInput = Partial<AutoscalerRuntimeSettings> & { expected_state_version: number };

export interface AutoscalerProviderInfo {
  region_id: string;
  instance_types: string[];
  vswitch_count: number;
  custom_image_id: string | null;
  cluster_id: string;
}

export type CloudBillingKind = 'spot' | 'pay_as_you_go';
export type ManagedInstanceLifecycle = 'booting' | 'running' | 'draining';

export interface ManagedInstanceView {
  worker_id: number | null;
  session_id: string | null;
  instance_id: string;
  name: string;
  instance_type: string;
  zone_id: string;
  private_ip: string | null;
  billing: CloudBillingKind;
  lifecycle: ManagedInstanceLifecycle;
  vcpus: number;
  memory_mb: number;
  worker_connected: boolean;
  active_batches: number;
  idle_secs: number | null;
  created_at: string | null;
}

export interface DemandSlice {
  task_id: number | null;
  kind: string;
  lightgbm: boolean;
  required_gru_backend?: string | null;
  required_target_abi?: { os: string; arch: string } | null;
  min_memory_mb: number;
  core_secs: number;
  parallelism: number;
  source?: 'actual' | 'forecast';
  stage?: string;
  queue_wait_secs?: number;
  in_flight?: boolean;
}

export interface SpecLaunchPlan {
  instance_type: string;
  count: number;
  vcpus: number;
  safe_memory_mb: number;
  fallback_types: string[];
}

export interface DisabledInstanceSpec {
  instance_type: string;
  reason: string;
}

export interface UnsolvableDemandGroup {
  kind: string;
  lightgbm: boolean;
  required_gru_backend?: string | null;
  required_target_abi?: { os: string; arch: string } | null;
  min_memory_mb: number;
  core_secs: number;
  reason: string;
}

export interface ShadowMultiSlicePlan {
  recommended_launches: SpecLaunchPlan[];
  total_recommended_instances: number;
  unsolvable_groups: UnsolvableDemandGroup[];
  disabled_specs: DisabledInstanceSpec[];
  diff_from_active_launches: number;
  shadow_reason: string;
}

export interface AutoscalerSnapshot {
  state_version: number;
  release_pending: boolean;
  release_summary: { instance_ids: string[]; active_batches: number; op_id: string } | null;
  decision: {
    demand: {
      unassigned: number;
      worker_queued: number;
      in_flight_remaining: number;
      forecast_core_secs: number;
      data_fetch_ms: number;
      work?: DemandSlice[];
    };
    online_threads: number; booting_threads: number; gap_core_secs: number; gap_duration_secs: number;
    target_backlog_secs: number; boot_estimate_secs: number; eta_secs: number | null;
    projected_eta_secs: number | null; requested_instances: number; reason: string;
    shadow_plan?: ShadowMultiSlicePlan;
  };
  configured: boolean;
  settings: AutoscalerRuntimeSettings;
  defaults: AutoscalerRuntimeSettings;
  provider: AutoscalerProviderInfo | null;
  desired_instances: number;
  demand_cores: number;
  instances: ManagedInstanceView[];
  last_action: string | null;
  last_error: string | null;
}

export interface SiteResources {
  state_version: number;
  max_active_tasks: number;
  local_enabled: boolean;
  compute_threads: number | null;
  memory_limit_mb: number | null;
  field_cache_mb: number | null;
  dedup_panel_cache_mb: number | null;
  idle_timeout_secs: number;
}
export interface SiteSettings extends SiteResources {
  usd_to_cny: Decimal;
  defaults: SiteResources & {
    usd_to_cny: Decimal;
  };
}

export interface UpdateSiteSettings extends Partial<SiteResources> {
  usd_to_cny?: Decimal;
}

export interface SourceInput {
  provider_id: string;
  name: string;
  url: string;
  auto_sync_enabled: boolean;
  sync_interval_secs: number;
}

export interface PricingSource extends SourceInput {
  id: number;
  last_checked_at: string | null;
  last_verified_at: string | null;
  last_error: string | null;
  created_at: string;
  updated_at: string;
}

export interface PriceRates {
  input_cache_hit_per_1m: Decimal;
  input_cache_miss_per_1m: Decimal;
  output_per_1m: Decimal;
}

export type Weekday = 'mon' | 'tue' | 'wed' | 'thu' | 'fri' | 'sat' | 'sun';

export interface TimeWindow {
  start: string;
  end: string;
}

export interface TierRule {
  name: string;
  weekdays: Weekday[];
  exclude_cn_holidays: boolean;
  windows: TimeWindow[];
  rates: PriceRates;
}

export interface ModelSchedule {
  model: string;
  currency: string;
  timezone_offset_minutes: number;
  default_tier_name: string;
  default_tier: PriceRates;
  override_rules: TierRule[];
}

export interface LlmModelInput {
  sort_order: number;
  default_reasoning_effort: string | null;
  default_temperature: number | null;
  default_max_tokens: number | null;
  default_batch_size: number | null;
  timeout_secs: number | null;
  max_retries: number | null;
  provider_id: string;
  api_model: string;
  display_name: string;
  supports_temperature: boolean;
  supports_json_object: boolean;
  reasoning_efforts: string[];
  pricing_source_id: number | null;
  schedule: ModelSchedule;
}

export interface LlmModel extends LlmModelInput {
  id: number;
  updated_at: string;
}

export interface PricingDiff {
  model: string;
  change_kind: 'added' | 'removed' | 'changed';
  field: string;
  old_value: string;
  new_value: string;
}

export interface PricingEventPayload {
  before: ModelSchedule[];
  after: ModelSchedule[];
  diffs: PricingDiff[];
}

export interface MaintenanceEvent {
  id: number;
  event_type: string;
  status: EventStatus;
  title: string;
  summary: string;
  source_id: number | null;
  payload: PricingEventPayload | JsonValue;
  resolution_note: string | null;
  created_at: string;
  resolved_at: string | null;
}

export type StudyStatus = 'active' | 'completed' | 'voided';
export type PhaseKind = 'factor_screening' | 'factor_combine' | 'strategy_backtest' | 'holdout_audit';

export interface StudyTemplateSegment {
  seq: number;
  name: string;
}

export interface StudyPhaseBinding {
  phase_kind: PhaseKind;
  segment_seq: number;
}

export interface StudyTemplate {
  id: number;
  key: string;
  name: string;
  description: string;
  is_default: boolean;
  segments: StudyTemplateSegment[];
  phases: StudyPhaseBinding[];
}

export interface StudySegmentInput {
  name: string;
  start_date: string;
  end_date?: string | null;
}

export interface StudySegment extends StudySegmentInput {
  seq: number;
  end_date: string | null;
  unlocked_at: string | null;
}

export interface StudyRecord {
  id: number;
  market?: MarketDomain;
  bar_interval?: string;
  fee_bps?: number;
  name: string;
  description: string;
  universe: string;
  benchmark: string;
  min_list_days: number;
  neutralize: string;
  exec_price: string;
  ignore_discovery_watermark?: boolean;
  holdout_policy?: 'frozen_last_fold' | 'rolling_continuation';
  current_segment_seq: number;
  status: StudyStatus;
  is_default: boolean;
  created_at: string;
  updated_at: string;
  segments: StudySegment[];
  phases: StudyPhaseBinding[];
}

export interface StudyListItem {
  study: StudyRecord;
  evaluated_expr_count: number;
  accepted_expr_count: number;
  total_factor_count: number;
  accepted_combo_count?: number;
  backtest_run_count?: number;
  active_task_count?: number;
}

export interface StudyPage {
  items: StudyListItem[];
  total: number;
  universes: string[];
  status_counts: Record<StudyStatus | 'total', number>;
}

export interface AdvanceWarning {
  code: string;
  message: string;
}

export interface HoldoutEvalStatus {
  accepted_model_count: number;
  evaluated_model_count: number;
  accepted_factor_count: number;
  evaluated_factor_count: number;
  active_eval_task_count: number;
}

export interface HoldoutEvalSubmitResult {
  study_id: number;
  segment_seq: number;
  segment_eval_task_id: number | null;
  factor_eval_task_ids: number[];
  enqueued_count: number;
}

export interface StudyDetail extends StudyListItem {
  pending_sync_count: number;
  firewall_blocked_count?: number;
  accepted_lgbm_count?: number;
  accepted_gru_count?: number;
  advance_warnings: AdvanceWarning[];
  complete_warnings?: AdvanceWarning[];
  holdout_eval_status?: HoldoutEvalStatus;
  is_draft: boolean;
  active_task_counts?: Partial<Record<TaskKind, number>>;
}

export interface CreateStudyInput {
  market?: MarketDomain;
  bar_interval?: string;
  fee_bps?: number;
  name: string;
  description?: string;
  universe: string;
  benchmark?: string;
  min_list_days?: number;
  neutralize?: string;
  exec_price?: string;
  ignore_discovery_watermark?: boolean;
  holdout_policy?: 'frozen_last_fold' | 'rolling_continuation';
  segments: StudySegmentInput[];
  phases: StudyPhaseBinding[];
  set_default?: boolean;
}

export interface UpdateStudyInput extends Partial<Omit<CreateStudyInput, 'set_default'>> {
  status?: StudyStatus;
}

export interface FactorSegmentEval {
  segment_seq: number;
  segment_name: string;
  eval: FactorEvalSummary;
}

export type CurationVerdict =
  | 'keep'
  | 'dup_algebraic'
  | 'dup_near_identical'
  | 'low_coverage'
  | 'degenerate_ties'
  | 'mixed_invalid';

export interface CurationAnchorRunEntry {
  start_date: string;
  end_date: string;
  fp_config_hash?: string | null;
}

export interface CurationRunAnchorConfig {
  stock?: CurationAnchorRunEntry | null;
  etf?: CurationAnchorRunEntry | null;
  crypto?: CurationAnchorRunEntry | null;
}

export type CurationOverride = 'force_keep' | 'force_skip';
export type CurationAssetScope = 'universal' | 'stock_only' | 'etf_only' | 'mixed_invalid';
export type CurationRunMode = 'incremental' | 'full_rebuild';
export type CurationRunStatus = 'running' | 'completed' | 'failed';

export interface FactorCurationRecord {
  factor_id: number;
  curation_version: number;
  verdict: CurationVerdict;
  manual_override: CurationOverride | null;
  canonical_hash: string;
  oriented_canonical_hash: string;
  canonical_factor_id: number | null;
  canonical_corr: number | null;
  asset_scope: CurationAssetScope;
  field_groups: string;
  has_outer_ind_neut: boolean;
  has_standard_windows: boolean;
  ast_nodes: number;
  ast_depth: number;
  warmup_days: number;
  fp_config_hash: string | null;
  coverage_ratio: number | null;
  max_tie_ratio: number | null;
  rank_autocorr_1d: number | null;
  curated_at: string;
  folded_dup_count: number;
}

export interface FoldedVariantSummary {
  factor_id: number;
  name: string | null;
  verdict: CurationVerdict;
  canonical_corr: number | null;
  expr_toml: string;
}

export interface FactorCurationDetail {
  curation: FactorCurationRecord;
  canonical_expr_toml: string | null;
  folded_variants: FoldedVariantSummary[];
}

export type TaskKind =
  | 'mining'
  | 'gru'
  | 'gp'
  | 'curation'
  | 'seed'
  | 'factor_set'
  | 'combine'
  | 'backtest'
  | 'factor_eval'
  | 'segment_eval'
  | 'arena_import';
export type TaskStatus =
  | 'queued'
  | 'running'
  | 'pausing'
  | 'paused'
  | 'cancelling'
  | 'completed'
  | 'failed'
  | 'cancelled';
export type TaskStatusFilter = 'active' | TaskStatus;

export interface CurationTask {
  task_id: number;
  curation_run_id: number | null;
  market: string;
  mode: CurationRunMode;
  status: TaskStatus;
  scanned_count: number;
  kept_count: number;
  dup_count: number;
  low_quality_count: number;
  detail: Record<string, number>;
  anchor_config: CurationRunAnchorConfig;
  elapsed_ms: number;
  error_message: string | null;
  started_at: string | null;
  finished_at: string | null;
}

export interface CurationRunRecord {
  id: number;
  market: string;
  mode: CurationRunMode;
  status: CurationRunStatus;
  curation_version: number;
  anchor_config: CurationRunAnchorConfig;
  scanned_from_id: number;
  scanned_to_id: number;
  scanned_count: number;
  kept_count: number;
  dup_count: number;
  low_quality_count: number;
  elapsed_ms: number;
  detail: Record<string, number>;
  error_message: string | null;
  started_at: string;
  finished_at: string | null;
}

export interface CurationStats {
  total_expr_factors: number;
  curated_factors: number;
  pending_factors: number;
  kept_count: number;
  dup_count: number;
  low_quality_count: number;
  override_keep_count: number;
  override_skip_count: number;
  by_verdict: Record<string, number>;
  by_asset_scope: Record<string, number>;
  active_run: CurationRunRecord | null;
  last_completed_run: CurationRunRecord | null;
}

export interface StudySeedInput {
  auto_curate?: boolean;
}

export interface StudySeedReport {
  study_id: number;
  study_name: string;
  segment_seq: number;
  candidates_eligible: number;
  evaluated_count?: number;
  firewall_blocked_count?: number;
  eval_cache_hits: number;
  synced_count: number;
  synced_factor_ids: number[];
  already_in_study_count: number;
  elapsed_ms: number;
}

export interface LegacyStudySeedReport {
  schema_version: number;
  legacy_phase: string | null;
  legacy_options_json: string;
  signal_passed_count: number | null;
  quality_passed_count: number | null;
  deduped_count: number | null;
  corr_rejected_count: number | null;
  accepted_count: number | null;
  flipped_count: number | null;
  legacy_report_json: string | null;
}

export interface CurationTaskSummary {
  market?: string;
  mode?: CurationRunMode;
  kept_count?: number;
  dup_count?: number;
  low_quality_count?: number;
  detail?: Record<string, number>;
  anchor_config?: CurationRunAnchorConfig;
}

export type WaitReason =
  | 'worker'
  | 'memory'
  | 'slot'
  | 'temporary_disk'
  | 'provider'
  | 'provider_response'
  | 'backoff'
  | 'unknown';
export type TaskAction = 'pause' | 'resume' | 'cancel' | 'retry';

export interface TaskProgressDto {
  done: number;
  total: number | null;
  unit: string | null;
}

export interface TaskStatusCountsDto {
  queued: number;
  running: number;
  pausing: number;
  paused: number;
  cancelling: number;
  cancelled: number;
  completed: number;
  failed: number;
}

export interface TaskViewDto {
  task_id: number;
  kind: TaskKind;
  title: string;
  study_id: number | null;
  mining_arena_id: number | null;
  scope_kind: 'mining_arena' | 'study' | 'global';
  scope_id: number | null;
  scope_name: string | null;
  source_task_id: number | null;
  priority: number;
  status: TaskStatus;
  stage: string | null;
  wait_reason: WaitReason | null;
  wait_started_at: string | null;
  progress_done: number;
  progress_total: number | null;
  progress_unit: string | null;
  progress: TaskProgressDto;
  estimated_remaining_secs?: number;
  run_epoch: number;
  state_version: number;
  stop_reason: string | null;
  error_message: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  updated_at: string;
  total_core_secs: number;
  stage_durations: Record<string, unknown>;
  biz_counters: Record<string, unknown>;
  llm_input_tokens?: number;
  llm_output_tokens?: number;
  llm_cost_usd?: string;
  llm_cost?: string;
  llm_currency?: string;
  curation_params?: { mode?: CurationRunMode; batch_size?: number } & Record<string, unknown>;
  curation_summary?: CurationTaskSummary & Record<string, unknown>;
  curation_active_ms?: number;
  allowed_actions: TaskAction[];
  detail_route: string;
  ui_route?: string;
}

export type ManagedTask = TaskViewDto;

export interface TaskPageDto {
  items: TaskViewDto[];
  total: number;
  status_counts: TaskStatusCountsDto;
  page: number;
  limit: number;
}

export type ManagedTaskPage = TaskPageDto;

export interface TaskEventDto {
  event_id: number;
  task_id: number;
  run_epoch: number;
  event_kind: string;
  actor: string | null;
  from_status: string | null;
  to_status: string | null;
  stage: string | null;
  wait_reason: WaitReason | null;
  detail_json: string | null;
  created_at: string;
}

export interface TaskEventPageDto {
  items: TaskEventDto[];
  next_before_event_id: number | null;
}

export interface AutoscalerEventDto {
  event_id: number;
  action: string;
  reason: string;
  demand_core_secs: number;
  existing_capacity_core_secs: number;
  gap_core_secs: number;
  gap_duration_secs: number;
  target_delta: number;
  related_task_ids_json: string | null;
  instance_ids_json: string | null;
  created_at: string;
}

export interface AutoscalerEventPageDto {
  items: AutoscalerEventDto[];
  next_before_event_id: number | null;
}

export interface SystemAlertDto {
  alert_id: number;
  target_kind: 'task' | 'worker' | 'autoscaler';
  target_id: string;
  alert_reason: string;
  severity: string;
  status: 'active' | 'resolved';
  occurrence_count: number;
  first_seen_at: string;
  last_seen_at: string;
  resolved_at: string | null;
}

export interface SystemAlertPageDto {
  items: SystemAlertDto[];
}

export interface WorkerMetricDto {
  granularity: string;
  worker_id: string;
  bucket_utc: string;
  worker_kind: string;
  sample_secs: number;
  capacity_thread_secs: number;
  busy_thread_secs: number;
  remaining_core_secs_weighted: number;
  inflight_chunks_peak: number;
  memory_used_mb_peak: number;
  memory_limit_mb: number;
  cache_hits: number;
  cache_requests: number;
  memory_wait_ms: number;
  completed_core_secs: number;
  coverage_ratio: number | null;
  utilization_weighted: number | null;
  remaining_core_secs_avg: number | null;
  cache_hit_ratio: number | null;
}

export interface WorkerMetricSeriesDto {
  items: WorkerMetricDto[];
}

export type StudySeedRunStatus = 'queued' | 'running' | 'completed' | 'cancelled' | 'failed';
export type StudySeedRunPhase =
  | 'queued'
  | 'curating'
  | 'selecting'
  | 'evaluating'
  | 'completed'
  | 'cancelled'
  | 'failed';

export interface StudySeedRunRecord {
  id: number;
  study_id: number;
  segment_seq: number;
  status: StudySeedRunStatus;
  phase: StudySeedRunPhase;
  options: StudySeedInput;
  candidates_total: number;
  firewall_blocked_count?: number;
  evaluated_count: number;
  eval_cache_hits: number;
  synced_count: number;
  already_in_study_count: number;
  consecutive_failures: number;
  resume_count: number;
  curation_task_id: number | null;
  curation_target_max_factor_id: number | null;
  report: StudySeedReport | null;
  legacy_report: LegacyStudySeedReport | null;
  error_message: string | null;
  created_at: string;
  started_at: string | null;
  updated_at: string;
  finished_at: string | null;
}

export interface StrategyFactorSlot {
  slot: string;
  description: string;
  required: boolean;
}

export interface StrategyParamSpec {
  key: string;
  default_value: string;
  description: string;
  value_type?: string | null;
  range?: string | null;
  choices?: string[] | null;
}

export interface CompilerDiagnostic {
  level: string;
  message: string;
  line: number | null;
  column: number | null;
  rendered: string;
}

export interface StrategyBuildSummary {
  id: number;
  strategy_id: number;
  build_seq: number;
  source_sha256: string;
  meta_name: string;
  meta_version: string;
  meta_description: string;
  factor_slots: StrategyFactorSlot[];
  param_specs: StrategyParamSpec[];
  compile_duration_ms: number;
  created_at: string;
}

export interface StrategyBuildRecord extends StrategyBuildSummary {
  source_code: string;
  compiler_output: string;
}

export interface StrategySummary {
  id: number;
  market?: MarketDomain;
  name: string;
  description: string;
  factor_slots: StrategyFactorSlot[];
  param_specs: StrategyParamSpec[];
  last_compile_status: StrategyCompileStatus;
  last_compiled_at: string | null;
  latest_build: StrategyBuildSummary | null;
  run_count: number;
  created_at: string;
  updated_at: string;
}

export interface StrategyRecord extends StrategySummary {
  source_code: string;
  last_compile_output: string;
  last_diagnostics: CompilerDiagnostic[];
}

export interface StrategyDetail {
  strategy: StrategyRecord;
  latest_build: StrategyBuildRecord | null;
  builds: StrategyBuildSummary[];
  run_count: number;
}

export interface StrategyStatusCounts {
  total: number;
  ready: number;
  failed: number;
  never: number;
}

export interface StrategyPage {
  items: StrategySummary[];
  total: number;
  counts: StrategyStatusCounts;
}

export interface UpdateStrategyInput {
  name?: string;
  description?: string;
  factor_slots?: StrategyFactorSlot[];
  param_specs?: StrategyParamSpec[];
  source_code?: string;
}

export interface BacktestFactorBinding {
  slot: string;
  factor_id: number;
  factor_name: string | null;
  factor_kind: string;
}

export interface BacktestRunDetail extends BacktestCompareItem {
  trade_count: number;
  frozen_source_code: string | null;
}

export interface BacktestCompareItem {
  summary: BacktestRunSummary;
  equity_curve: DailyEquityRow[];
  build_seq: number | null;
}

export interface BacktestRunPage {
  items: BacktestRunSummary[];
  total: number;
}

export interface BacktestTradePage {
  items: StoredBacktestTrade[];
  total: number;
}

export interface SubPortfolioSpec {
  kind: 'stock' | 'index_futures' | 'cffex_futures';
  initial_cash: string;
}

export type FutureCommissionMode = 'by_notional' | 'per_lot';

export type FutureProductCode = 'IF' | 'IH' | 'IC' | 'IM' | 'TS' | 'TF' | 'T' | 'TL';

export interface FutureProductRuleOverrideSpec {
  margin_rate?: string | null;
  maintenance_margin_rate?: string | null;
  commission_mode?: FutureCommissionMode | null;
  open_commission?: string | null;
  close_yesterday_commission?: string | null;
  close_today_commission?: string | null;
}

export interface BacktestTaskRequest {
  holdings_attribution?: boolean;
  phase?: { group_id: string; manifest_id: string; offset: number; count: number };
  start_date?: string | null;
  end_date?: string | null;
  initial_cash?: string | null;
  subportfolios?: SubPortfolioSpec[];
  future_margin_rate?: string | null;
  future_maintenance_margin_rate?: string | null;
  future_open_commission_rate?: string | null;
  future_close_yesterday_commission_rate?: string | null;
  future_close_today_commission_rate?: string | null;
  future_slippage_ticks?: number | null;
  future_product_overrides?: Partial<Record<FutureProductCode, FutureProductRuleOverrideSpec>>;
  commission_rate?: string | null;
  min_commission?: string | null;
  etf_min_commission?: string | null;
  stamp_duty?: string | null;
  dividend_tax?: string | null;
  transfer_fee_rate?: string | null;
  slippage_bps?: string | null;
  slippage_ticks?: number | null;
  etf_slippage_bps?: string | null;
  etf_slippage_ticks?: number | null;
  money_market_etf_slippage_bps?: string | null;
  money_market_etf_slippage_ticks?: number | null;
  risk_free_rate?: string | null;
  max_volume_ratio?: string | null;
  bar_interval?: string | null;
  max_leverage?: string | null;
  spot_maker_fee_rate?: string | null;
  spot_taker_fee_rate?: string | null;
  perp_maker_fee_rate?: string | null;
  perp_taker_fee_rate?: string | null;
  maintenance_margin_rate?: string | null;
  liquidation_fee_rate?: string | null;
  intrabar_1m?: boolean | null;
  factor_bindings: BacktestFactorBinding[];
  params: Record<string, string>;
}

export type CacheLookupStatus = 'miss' | 'hit' | 'single_flight_shared';

export interface FactorSignalTiming {
  slots: string[];
  kind: string;
  duration_ms: number;
  cache_status: CacheLookupStatus;
}

export interface BacktestTiming {
  worker_total_ms: number;
  factor_signal_ms: number;
  market_load_ms: number;
  engine_exec_ms: number;
  mounted_factor_count: number;
  factor_cache_hits: number;
  factor_single_flight_waits: number;
  market_cache_status: CacheLookupStatus;
  factor_details?: FactorSignalTiming[];
}

export interface BacktestTaskRecord {
  id: number;
  study_id: number;
  segment_seq: number;
  source_run_id?: number | null;
  name: string | null;
  strategy_id: number;
  strategy_name: string;
  strategy_build_id: number;
  build_seq: number;
  build_source_sha256: string;
  status: BacktestTaskStatus;
  request: BacktestTaskRequest;
  run_id: number | null;
  error_message: string | null;
  stage?: string | null;
  progress_done?: number | null;
  progress_total?: number | null;
  timing?: BacktestTiming | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  updated_at: string;
}

export type StrategyCompileStatus = 'never' | 'building' | 'succeeded' | 'failed';
export type StrategyFilterStatus = 'ready' | 'failed' | 'never';
export type BacktestTaskStatus = 'queued' | 'running' | 'completed' | 'failed' | 'cancelled';
export interface CreateStrategyInput extends UpdateStrategyInput {
  market?: MarketDomain;
  name: string;
  template_key?: string;
}

export interface SubmitBacktestTaskInput {
  strategy_id: number;
  strategy_build_id?: number;
  name?: string;
  request: BacktestTaskRequest;
}

export interface StrategyTemplate {
  market?: MarketDomain;
  key: string;
  name: string;
  description: string;
  is_default: boolean;
  source_code: string;
  factor_slots: StrategyFactorSlot[];
  param_specs: StrategyParamSpec[];
}

export interface RejectStats {
  not_listed_or_delisted: number;
  suspended: number;
  invalid_lot_size: number;
  insufficient_sellable_qty: number;
  insufficient_cash: number;
  limit_up_blocked: number;
  limit_down_blocked: number;
  price_out_of_limit: number;
  zero_volume: number;
  invalid_phase: number;
  subportfolio_mismatch?: number;
  total_rejected: number;
  partial_fill_count: number;
}

export interface PeriodMetrics {
  trading_days: number;
  start_date: string;
  end_date: string;
  initial_cash: Decimal;
  final_equity: Decimal;
  total_return: number | null;
  cagr: number | null;
  benchmark_total_return: number | null;
  benchmark_annualized_return: number | null;
  excess_return: number | null;
  annualized_excess_return: number | null;
  volatility: number | null;
  sharpe: number | null;
  sortino: number | null;
  max_drawdown: number;
  max_drawdown_peak_date: string | null;
  max_drawdown_trough_date: string | null;
  max_drawdown_recovery_date: string | null;
  max_drawdown_days: number;
  calmar: number | null;
  information_ratio: number | null;
  daily_win_rate: number | null;
  total_fills: number;
  closed_trades: number;
  trade_win_rate: number | null;
  profit_loss_ratio: number | null;
  avg_daily_turnover: number | null;
  turnover: number | null;
  utilization: number | null;
  min_utilization: number | null;
  utilization_error: string | null;
  capacity_wan?: number | null;
  cost_ratio: number | null;
  trades_per_year: number | null;
  total_commission: Decimal;
  total_stamp_duty: Decimal;
  total_dividend_tax: Decimal;
  total_transfer_fee: Decimal;
  total_slippage_cost: Decimal;
  reject_stats: RejectStats;
}

export interface BacktestYearlyMetrics extends PeriodMetrics {
  year: number;
}

export interface BacktestMetrics extends PeriodMetrics {
  notices?: string[];
  yearly: BacktestYearlyMetrics[];
}

export interface DailyEquityRow {
  trade_date: string;
  cash: Decimal;
  market_value: Decimal;
  total_equity: Decimal;
  daily_return: number | null;
  benchmark_close: Decimal | null;
  benchmark_nav: number | null;
  drawdown: number;
  position_count: number;
  turnover_amount: Decimal;
}

export interface HoldingsAttribution {
  invested_days: number;
  cap_coverage: number | null;
  mean_circ_cap_yi: Decimal | null;
  median_circ_cap_yi: Decimal | null;
  cap_weights: [number, number, number, number] | null;
  sector_coverage: number | null;
  mean_top3_sector_weight: number | null;
  peak_sector_weight: number | null;
  mean_sector_count: number | null;
  ownership_coverage?: number | null;
  ownership_weights?: Record<OwnershipType, number> | null;
  amount_coverage: number | null;
  mean_amount_20d_wan: Decimal | null;
  p10_amount_20d_wan: Decimal | null;
  capacity_wan: Decimal | null;
  capacity_limit_date: string | null;
  capacity_limit_symbol: string | null;
  capacity_unavailable: string | null;
  index_exposures: Record<string, { pairs: number; correlation: number | null; beta: number | null }>;
}

interface Cne5AttributionDetail {
  name: string;
  exposure: number;
  contribution: number;
}

export interface Cne5Period {
  period: string;
  trading_days: number;
  portfolio_return: number;
  benchmark_return: number;
  excess_return: number;
  country: number;
  style: number;
  industry: number;
  specific: number;
  basis: number;
  non_equity_and_cash: number;
  execution: number;
  benchmark_gap: number;
  uncovered: number;
  uncovered_weight: number;
  styles: Cne5AttributionDetail[];
  industries: Cne5AttributionDetail[];
}

export interface Cne5Report {
  benchmark: string | null;
  manifest_id: string;
  full: Cne5Period;
  yearly: Cne5Period[];
  monthly?: Cne5Period[];
  uncovered_days: { trade_date: string; weight: number }[];
}

export interface BacktestRunSummary {
  market?: MarketDomain;
  bar_interval?: string;
  quote_currency?: string;
  max_leverage?: string;
  total_funding_pnl?: string;
  liquidation_count?: number;
  holdings_attribution?: HoldingsAttribution;
  id: number;
  study_id: number | null;
  segment_seq: number | null;
  source_run_id?: number | null;
  phase_group_id?: string | null;
  phase_offset?: number | null;
  phase_count?: number | null;
  group_name?: string | null;
  tags?: string[];
  note?: string | null;
  archived_at?: string | null;
  name: string | null;
  strategy_id: number | null;
  strategy_build_id: number | null;
  factor_bindings: BacktestFactorBinding[];
  strategy_name: string;
  strategy_version: string;
  strategy_description: string;
  plugin_sha256: string;
  start_date: string;
  end_date: string;
  data_latest_date: string;
  benchmark: string | null;
  initial_cash: Decimal;
  final_equity: Decimal;
  params: Record<string, string>;
  config: Record<string, unknown>;
  metrics: BacktestMetrics;
  timing?: BacktestTiming | null;
  created_at: string;
}

export interface StoredBacktestTrade {
  order_id: number;
  trade_date: string;
  security_id: string;
  side: string;
  qty: string | number;
  price: Decimal;
  amount: Decimal;
  commission: Decimal;
  stamp_duty: Decimal;
  transfer_fee: Decimal;
  slippage_cost: Decimal;
  liquidity_role?: string;
  realized_pnl?: string | null;
}

export interface BacktestStrategyOption {
  id: number;
  name: string;
}

export type BacktestRunSort =
  | 'id'
  | 'created_at'
  | 'cagr'
  | 'annualized_return'
  | 'annualized_excess_return'
  | 'sharpe'
  | 'sharpe_ratio'
  | 'max_drawdown'
  | 'calmar'
  | 'calmar_ratio'
  | 'turnover'
  | 'annualized_turnover'
  | 'total_fills'
  | 'total_funding_pnl';

export type BacktestSortOrder = 'asc' | 'desc';

export interface HoldoutBacktestListQuery {
  q?: string;
  strategy_id?: number;
  sort?: BacktestRunSort;
  order?: BacktestSortOrder;
  limit?: number;
  offset?: number;
}

export interface HoldoutBacktestCandidateItem {
  upstream: BacktestRunSummary;
  build_seq: number | null;
  holdout_run_id: number | null;
  active_task_id: number | null;
}

export interface HoldoutBacktestCandidatePage {
  items: HoldoutBacktestCandidateItem[];
  total: number;
  strategies: BacktestStrategyOption[];
}

export interface HoldoutBacktestPairItem {
  holdout: BacktestRunSummary;
  upstream: BacktestRunSummary;
  build_seq: number | null;
}

export interface HoldoutBacktestPairPage {
  items: HoldoutBacktestPairItem[];
  total: number;
  strategies: BacktestStrategyOption[];
}

export interface HoldoutBacktestPairDetail {
  holdout: BacktestRunDetail;
  upstream: BacktestCompareItem;
}

export type GruBackendCapability = 'cpu' | 'metal' | 'cuda';
export type GruDevice = GruBackendCapability | 'auto';
export type GruFeature = 'price_volume_std' | 'ohlcv_basic' | 'none';
export type GruLoss = 'ic_loss' | 'mse' | 'huber';
type GruWalkForward = Pick<CombineConfig,
  'window_mode' | 'train_window' | 'valid_window' | 'retrain_every' | 'embargo_days'
  | 'label_mode' | 'preprocess' | 'feature_neutralize' | 'scope_universe' | 'predict_scope'>;

interface GruHyperParams {
  hidden_size: number;
  num_layers: number;
  layer_norm: boolean;
  dropout: number;
  loss: GruLoss;
  epochs: number;
  early_stopping_patience: number;
  learning_rate: number;
  weight_decay: number;
  grad_clip: number;
  days_per_batch: number;
  seeds: number[];
  device: GruDevice;
}

export interface GruTrainConfig extends GruWalkForward, SampleOptions {
  label_horizon: number;
  feature_set: GruFeature;
  seq_len: number;
  min_valid_steps_ratio: number;
  gru: GruHyperParams;
}

export interface GruFactorSpec {
  selection_universe?: string;
  train_universe: string;
  train_benchmark: string;
  train_min_list_days: number;
  train_start_date: string;
  train_end_date: string;
  gru_config: GruTrainConfig;
  extra_factors: LgbmFactorSpec['input_factors'];
  model_blob_sha256: string;
  factor_set_id: number | null;
  oos_predicted_cells: number;
  folds: {
    fold_index: number;
    train_start: string;
    train_end: string;
    valid_start: string | null;
    valid_end: string | null;
    pred_start: string;
    pred_end: string;
    train_samples: number;
    valid_samples: number;
    pred_samples: number;
    seeds: { seed: number; epochs_run: number; best_epoch: number; best_valid_loss: number | null }[];
  }[];
}

export interface GruMiningRunRecord {
  selection_universe?: string;
  id: number;
  mining_arena_id: number | null;
  study_id: number | null;
  segment_seq: number | null;
  status: JobStatus | 'stopped';
  trials_total: number;
  trials_completed: number;
  total_accepted: number;
  config_hash: string;
  config_toml: string;
  error_message: string | null;
  started_at: string;
  updated_at: string;
  finished_at: string | null;
}

export interface GruMiningAttemptRecord {
  id: number;
  run_id: number;
  trial_index: number;
  factor_id: number | null;
  outcome: 'hash_dup' | 'train_failed' | 'quality_failed' | 'too_correlated' | 'accepted';
  spec_hash: string;
  candidate_json: string;
  diagnostic_json: string;
  elapsed_ms: number;
  created_at: string;
}

export interface GruLiveProgress {
  trial_index: number;
  stage: string;
  done: number;
  total: number;
  detail: string;
  fraction?: number;
  updated_at: string;
}

export interface GruMiningRunDetail extends GruMiningRunRecord {
  attempts: GruMiningAttemptRecord[];
  live_progress?: GruLiveProgress;
}

interface GruMineInput {
  walk_forward: GruWalkForward;
  search: {
    strategy: 'grid' | 'random';
    max_trials: number;
    max_accepted: number;
    search_seed: number;
    device: GruDevice;
    feature_sets: GruFeature[];
    seq_lens: number[];
    min_valid_steps_ratio?: number;
    hidden_sizes: number[];
    num_layers: number[];
    dropouts: number[];
    losses: GruLoss[];
    label_horizons: number[];
    learning_rates: number[];
    weight_decay?: number;
    grad_clip?: number;
    epochs: number;
    early_stopping_patience: number;
    days_per_batch: number;
    seeds_groups: number[][];
    extra_factors?: never[];
  };
  eval?: Partial<{ truncation: number; decay: number; booksize: number; ic_horizon: number; quantiles: boolean }>;
  quality_gate?: Partial<QualityGateConfig>;
  dedup_gate?: Partial<{
    max_abs_rank_corr: number; coarse_margin: number; sample_days: number; low_coverage_fallback: number;
    allow_replace: boolean; replace_min_fitness_gain: number; replace_max_turnover_ratio: number;
  }>;
}

export type StartGruRunRequest = {
  device?: GruDevice;
  factor_set_id?: number | null;
  name?: string;
  description?: string;
} & (
  | { mode: 'mine'; mine_config: GruMineInput; gru_config?: never }
  | { mode: 'train'; gru_config?: Partial<Omit<GruTrainConfig, 'gru'>> & { gru?: Partial<GruHyperParams> }; mine_config?: never }
);

export type MiningArenaStatus = 'active' | 'archived';
export type MiningArenaFactorStatus = 'accepted' | 'rejected';

export type LlmMiningProposalStatus = 'pending' | 'approved' | 'rejected' | 'cancelled';

export interface LlmProposalJobProgress {
  job_status: JobStatus;
  rounds_completed: number;
  generated_candidates: number;
  accepted_count: number;
  stop_reason: string | null;
  started_at: string | null;
  finished_at: string | null;
}

export interface StyleGateConfig {
  min_corr_vol?: number | null;
  min_corr_size?: number | null;
  max_corr_vol?: number | null;
  max_abs_corr_vol?: number | null;
  max_corr_size?: number | null;
  max_abs_corr_size?: number | null;
}

export interface LlmMiningProposalRecord extends StyleGateConfig {
  id: number;
  mining_arena_id: number;
  mining_arena_name: string;
  status: LlmMiningProposalStatus;
  submitted_by_subject: string;
  title: string | null;
  topic: string;
  preferred_field_groups: string[];
  excluded_field_groups: string[];
  guidance_notes: string | null;
  max_two_sided_turnover: number | null;
  max_ast_nodes: number | null;
  max_ast_depth: number | null;
  auto_flip_sign: boolean | null;
  min_corr_vol: number | null;
  min_corr_size: number | null;
  max_candidates: number;
  max_rounds: number | null;
  max_total_cost: string | null;
  max_total_output_tokens: number | null;
  requested_model_id: number | null;
  requested_model_display_name: string | null;
  requested_provider_name: string | null;
  requested_model_api_name: string | null;
  approved_model_id: number | null;
  approved_model_display_name: string | null;
  reasoning_effort: string | null;
  temperature: number | null;
  batch_size: number | null;
  effective_reasoning_effort: string | null;
  effective_temperature: number | null;
  effective_batch_size: number;
  effective_max_rounds: number;
  effective_max_two_sided_turnover: number | null;
  effective_max_ast_nodes: number | null;
  effective_max_ast_depth: number | null;
  effective_auto_flip_sign: boolean;
  effective_min_corr_vol: number | null;
  effective_min_corr_size: number | null;
  effective_max_corr_vol?: number | null;
  effective_max_abs_corr_vol?: number | null;
  effective_max_corr_size?: number | null;
  effective_max_abs_corr_size?: number | null;
  model_available: boolean;
  model_unavailable_reason: string | null;
  effective_config_hash: string;
  job_id: number | null;
  task_id: string | null;
  reviewer_subject: string | null;
  review_note: string | null;
  reviewed_at: string | null;
  created_at: string;
  updated_at: string;
  job_progress?: LlmProposalJobProgress;
}

export interface ApproveLlmMiningProposalInput {
  review_note?: string;
  expected_config_hash?: string;
}

export interface RejectLlmMiningProposalInput {
  review_note?: string;
}
export type MiningArenaFactorOrigin = 'llm' | 'gru' | 'gp' | 'import';

export interface PeriodGateConfig {
  min_ic_periods?: number | null;
  min_positive_year_ratio?: number | null;
  max_single_year_pnl_share?: number | null;
  min_positive_month_ratio?: number | null;
  max_single_month_pnl_share?: number | null;
}

export type PeriodGateUpdate = {
  [K in keyof PeriodGateConfig]?: PeriodGateConfig[K] | 'inherit';
};

export interface MiningArenaRecord extends StyleGateConfig, PeriodGateConfig {
  id: number;
  market: MarketDomain;
  bar_interval: string;
  fee_bps: number;
  name: string;
  description: string;
  universe: string;
  benchmark: string;
  min_list_days: number;
  neutralize: string;
  exec_price: string;
  start_date: string;
  end_date: string;
  ic_horizon?: number;
  max_two_sided_turnover?: number | null;
  min_margin_bps?: number | null;
  min_rank_autocorr_1d?: number | null;
  min_rank_ic?: number | null;
  min_rank_ic_ann_ir?: number | null;
  status: MiningArenaStatus;
  created_at: string;
  updated_at: string;
}

export interface CreateMiningArenaInput extends StyleGateConfig, PeriodGateConfig {
  market: MarketDomain;
  bar_interval: string;
  fee_bps: number;
  name: string;
  description?: string;
  universe: string;
  benchmark: string;
  min_list_days: number;
  neutralize: string;
  exec_price: string;
  start_date: string;
  end_date: string;
  ic_horizon?: number;
  max_two_sided_turnover?: number | null;
  min_margin_bps?: number | null;
  min_rank_autocorr_1d?: number | null;
  min_rank_ic?: number | null;
  min_rank_ic_ann_ir?: number | null;
}

export interface UpdateMiningArenaInput extends StyleGateConfig, PeriodGateUpdate {
  bar_interval?: string;
  fee_bps?: number;
  name?: string;
  description?: string;
  universe?: string;
  benchmark?: string;
  min_list_days?: number;
  neutralize?: string;
  exec_price?: string;
  start_date?: string;
  end_date?: string;
  ic_horizon?: number;
  max_two_sided_turnover?: number | null;
  min_margin_bps?: number | null;
  min_rank_autocorr_1d?: number | null;
  min_rank_ic?: number | null;
  min_rank_ic_ann_ir?: number | null;
  status?: MiningArenaStatus;
}

export interface MiningArenaStatusCounts {
  total: number;
  active: number;
  archived: number;
}

export interface MiningArenaListItem {
  arena: MiningArenaRecord;
  accepted_factor_count: number;
  rejected_factor_count: number;
  job_count: number;
  gru_run_count: number;
  gp_run_count?: number;
  active_task_count: number;
}

export type ArenaRejectionOrigin = 'llm' | 'gp' | 'import';
export type ArenaRejectReason = 'pathological' | 'deadwood' | 'quality_failed' | 'too_correlated';

export interface ArenaRejectionItem {
  arena_id: number;
  candidate_id: number;
  expr_toml: string;
  expr_hash: string;
  canonical_hash: string;
  oriented_canonical_hash: string;
  origin: ArenaRejectionOrigin;
  reason: ArenaRejectReason;
  job_id?: number | null;
  proposal_id?: number | null;
  source_model: string | null;
  hypothesis: string | null;
  promoted_factor_id: number | null;
  summary_json: string;
  created_at: string;
}

export interface ArenaRejectionPage {
  items: ArenaRejectionItem[];
  total: number;
}

export interface MiningArenaPage {
  items: MiningArenaListItem[];
  total: number;
  universes: string[];
  status_counts: MiningArenaStatusCounts;
}

export interface MiningArenaDetail {
  arena: MiningArenaRecord;
  is_locked: boolean;
  active_task_count: number;
  accepted_factor_count: number;
  rejected_factor_count: number;
  job_count: number;
  gru_run_count: number;
  gp_run_count?: number;
}

export interface MiningArenaFactorItem {
  arena_id: number;
  factor_id: number;
  kind: FactorKind;
  name: string | null;
  description: string | null;
  expr_toml: string | null;
  source: FactorSource;
  source_model: string | null;
  discovery_end_date: string | null;
  status: MiningArenaFactorStatus;
  status_note: string | null;
  origin: MiningArenaFactorOrigin;
  job_id?: number | null;
  proposal_id?: number | null;
  eval: FactorEvalSummary;
  added_at: string;
  updated_at: string;
}

export interface MiningArenaFactorPage {
  items: MiningArenaFactorItem[];
  total: number;
  accepted_count: number;
  rejected_count: number;
}

export interface MiningArenaFactorQuery {
  kind?: FactorKind;
  status?: MiningArenaFactorStatus;
  origin?: MiningArenaFactorOrigin;
  q?: string;
  sort?: FactorSort;
  order?: FactorSortOrder;
  limit?: number;
  offset?: number;
}

export interface MiningArenaModelStatsItem {
  model_id: number | null;
  pricing_model: string;
  model_display_name: string | null;
  provider_name: string | null;
  currency: string;
  job_count: number;
  total_rounds: number;
  total_generated: number;
  total_accepted: number;
  pass_rate: number | null;
  total_cost: string;
  cost_per_factor: string | null;
  total_fitness: number | null;
  fitness_cost: string | null;
}

export interface FactorArenaMembership {
  arena_id: number;
  arena_name: string;
  market: MarketDomain;
  start_date: string;
  end_date: string;
  status: MiningArenaFactorStatus;
  origin: MiningArenaFactorOrigin;
  eval_id: number;
}

export interface CreateGlobalFactorInput {
  market: MarketDomain;
  watermark?: string;
  toml: string;
  name?: string;
  description?: string;
}

export interface FactorCheckResult {
  ok: boolean;
  market: MarketDomain;
  expr_hash: string;
  warmup_days: number;
  steps: { name: string; output: string }[];
}

export type GpSeedMode = 'random' | 'hybrid' | 'seed_only';
export type GpSeedSource = 'arena_accepted' | 'explicit';
export type GpFieldGroup =
  | 'price_volume'
  | 'daily_basic'
  | 'money_flow'
  | 'margin_trading'
  | 'financial_report'
  | 'events'
  | 'intraday'
  | 'ownership';
export type GpEliteOutcome =
  | 'val_failed'
  | 'hash_dup'
  | 'window_probe_failed'
  | 'gate1_failed'
  | 'gate2_dup'
  | 'quota_exceeded'
  | 'accepted'
  | 'eval_failed';
export type GpStage = 'gp_seeding' | 'gp_evolving' | 'gp_screening' | 'gp_finalizing';

export interface GpSeedConfig {
  mode: GpSeedMode;
  source: GpSeedSource;
  seed_factor_ids: number[];
  seed_ratio: number;
  building_block_prob: number;
}

export interface GpSpaceConfig {
  field_groups: GpFieldGroup[];
  window_grid: number[];
  constants: number[];
  max_ast_depth: number;
  max_ast_nodes: number;
  min_ast_nodes: number;
}

export interface GpEvolutionConfig {
  population_size: number;
  generations: number;
  rng_seed: number;
  elitism_count: number;
  tournament_size: number;
  parsimony_prob: number;
  crossover_prob: number;
  subtree_mut_prob: number;
  point_mut_prob: number;
  hoist_mut_prob: number;
  max_per_skeleton: number;
  max_accepted: number;
}

export interface GpSplitConfig {
  evo_train_ratio: number;
  min_val_icir_ratio: number;
  min_val_icir: number;
}

export interface GpFitnessConfig {
  min_coverage_ratio: number;
  max_tie_ratio: number;
  min_ic_periods?: number;
  min_rank_autocorr: number;
  turnover_target: number;
  turnover_penalty: number;
  corr_threshold: number;
  corr_penalty: number;
  size_free_nodes: number;
  size_penalty: number;
}

export interface WindowProbeConfig {
  enabled: boolean;
  grid: number[];
  require_neighbor_support: boolean;
}

export type QualityFailure =
  | 'low_coverage'
  | 'insufficient_periods'
  | 'high_execution_friction'
  | 'weak_rank_ic'
  | 'low_rank_ic_ir'
  | 'low_rank_ic_t_stat'
  | 'poor_monotonicity'
  | 'low_portfolio_ir'
  | 'low_fitness'
  | 'low_turnover_margin'
  | 'high_turnover'
  | 'low_rank_autocorr'
  | 'unstable_periods'
  | 'single_period_concentration'
  | 'unstable_months'
  | 'single_month_concentration'
  | 'style_exposure';

export interface QualityGateConfig extends PeriodGateConfig {
  auto_flip_sign: boolean;
  min_coverage_ratio: number;
  max_limit_up_blocked_ratio: number;
  min_rank_ic_mean?: number;
  min_rank_ic_ann_ir?: number;
  min_rank_ic_t_stat: number;
  min_monotonicity_corr: number;
  min_ir: number;
  min_fitness: number;
  min_margin_bps: number;
  max_two_sided_turnover: number | null;
  min_rank_autocorr_1d?: number | null;
}

export interface DedupGateConfig {
  max_abs_rank_corr: number;
  coarse_margin: number;
  sample_days: number;
  low_coverage_fallback: number;
  allow_replace: boolean;
  replace_min_fitness_gain: number;
  replace_max_turnover_ratio: number;
}

export interface GpMineConfig {
  style_gate?: StyleGateConfig;
  name: string;
  seed: GpSeedConfig;
  space: GpSpaceConfig;
  evolution: GpEvolutionConfig;
  split: GpSplitConfig;
  fitness: GpFitnessConfig;
  window_probe: WindowProbeConfig;
  quality_gate: QualityGateConfig;
  dedup_gate: DedupGateConfig;
}

export interface StartGpRunRequest {
  name?: string | null;
  config: GpMineConfig;
}

export interface GpMiningRunRecord {
  task_id: number;
  mining_arena_id: number;
  mining_arena_name: string;
  market: string;
  name: string;
  config_hash: string;
  config_json: string;
  seed_mode: GpSeedMode;
  rng_seed: number;
  generations_total: number;
  generations_completed: number;
  population_size: number;
  total_evaluated: number;
  total_dedup_skipped: number;
  hall_of_fame_size: number;
  total_accepted: number;
  best_train_icir: number | null;
  best_val_icir: number | null;
  status: TaskStatus;
  stage: string | null;
  wait_reason: string | null;
  progress_done: number;
  progress_total: number | null;
  error_message: string | null;
  core_secs: number;
  started_at: string | null;
  created_at: string;
  updated_at: string;
  finished_at: string | null;
}

export interface GpGenerationStatRecord {
  run_id: number;
  generation: number;
  evaluated_count: number;
  dedup_skipped_count: number;
  viable_count: number;
  best_fitness: number | null;
  best_train_icir: number | null;
  median_train_icir: number | null;
  mean_ast_nodes: number;
  mean_ast_depth: number;
  unique_skeletons: number;
  hall_of_fame_count: number;
  elapsed_ms: number;
  created_at: string;
}

export interface GpMiningEliteRecord {
  id: number;
  run_id: number;
  elite_index: number;
  generation_found: number;
  factor_id: number | null;
  expr_hash: string;
  expr_toml: string;
  parent_factor_ids: number[];
  ast_nodes: number;
  ast_depth: number;
  train_icir: number | null;
  val_icir: number | null;
  rank_autocorr_1d: number | null;
  max_range_corr: number | null;
  outcome: GpEliteOutcome;
  diagnostic_json: string;
  elapsed_ms: number;
  created_at: string;
}

export interface GpLiveProgress {
  generation: number;
  generations_total: number;
  stage: GpStage;
  evaluated: number;
  dedup_skipped: number;
  best_train_icir: number | null;
  updated_at: string;
}

export interface GpMiningRunDetailResponse {
  run: GpMiningRunRecord;
  generations: GpGenerationStatRecord[];
  elites: GpMiningEliteRecord[];
  live_progress?: GpLiveProgress;
}

// 因子抽屉按靶场配置评测，起止日期由靶场提供。
export interface SubmitFactorEvalInput {
  factor: string;
}

// 单评把任务的 completed 映射为 succeeded，执行器不支持暂停。
export type FactorEvalStatus = 'queued' | 'running' | 'cancelling' | 'succeeded' | 'failed' | 'cancelled';

type FactorEvalResearchMetrics = Record<
  | `rank_ic${'' | '_ir' | '_ir_ann'}_${1 | 5 | 10 | 20}d`
  | `top${5 | 10}_${'ann_excess' | 'ir' | 'one_sided_turnover'}${'' | '_5d' | '_10d' | '_20d'}`
  | 'ic_decay_5d' | 'q1_spread_share' | 'corr_size' | 'corr_liq' | 'corr_vol'
  | 'coverage' | 'tie_ratio' | 'rank_autocorr_1d',
  number | null
> & {
  custom_head_ann_excess?: number;
  custom_head_ir?: number;
  custom_head_one_sided_turnover?: number;
};

interface FactorEvalIcSummary {
  periods: number;
  mean: number | null;
  std: number | null;
  ir: number | null;
  annualized_ir: number | null;
  t_stat: number | null;
  win_rate: number | null;
}

// 单评返回原始报告。因子库的 FactorEvalWithDetail 另有 detail 层。
interface FactorEvalReport {
  research?: FactorEvalResearchMetrics;
  expr_hash: string;
  eval_config_hash: string;
  param_overrides_json: string;
  config: {
    start_date: string;
    end_date: string;
    data_latest_date: string;
    trading_days: number;
    warmup_days: number;
    universe: string;
    benchmark: string;
    min_list_days: number;
    neutralize: 'sector' | 'industry' | 'market' | 'none' | 'market_size' | 'sector_size' | 'industry_size';
    exec_price: 'open' | 'vwap';
    fee_bps: number;
    truncation: number;
    decay: number;
    booksize: number;
    ic_horizon: number;
    quantiles: boolean;
  };
  ic: FactorEvalIcSummary;
  rank_ic: FactorEvalIcSummary;
  portfolio: PortfolioMetrics;
  constraints: {
    limit_up_blocked_count: number;
    limit_down_blocked_count: number;
    suspended_blocked_count: number;
    blocked_buy_amt: number;
    intended_buy_amt: number;
    limit_up_blocked_ratio: number;
  };
  yearly_breakdown: FactorYearlyMetrics[];
  quantiles: QuantileSummary | null;
  daily: {
    date: string;
    excess_pnl: number;
    cum_excess_pnl: number;
    raw_pnl: number;
    one_sided_turnover: number;
    two_sided_turnover: number;
    long_count: number;
    pool_count: number;
  }[];
  ic_series: { obs_date: string; sample_count: number; ic: number; rank_ic: number }[];
}

interface FactorEvalTimeSeriesReport extends Omit<TimeSeriesEvalReport, 'subperiods'> {
  position_mode: 'long_short' | 'long_only';
  exec_price?: 'open' | 'vwap';
  subperiods: {
    index: number;
    start_time_ms: number;
    end_time_ms: number;
    bars: number;
    net_return: number;
    net_sharpe: number | null;
    max_drawdown: number;
  }[];
}

type FactorEvalScope =
  | { mining_arena_id: number; study_id?: never; segment_seq?: never }
  | { mining_arena_id?: never; study_id: number; segment_seq: number };

// report 始终序列化。A 股摘要由报告生成，加密评测只有 ts_report，未出结果时两者均省略。
type FactorEvalResult =
  | {
      report: FactorEvalReport;
      eval: FactorEvalSummary & FactorEvalResearchMetrics & {
        market: 'cn_a';
        bar_interval: '1d';
        fee_bps: number;
        ts_metrics_json: null;
      };
      ts_report?: never;
    }
  | { report: null; eval?: never; ts_report?: FactorEvalTimeSeriesReport };

export type FactorEvalJobRecord = FactorEvalScope & FactorEvalResult & {
  eval_id: `fe_${number}`;
  task_id: number;
  factor_id: number;
  factor_name: string;
  status: FactorEvalStatus;
  error: string | null;
  created_at: string;
  finished_at: string | null;
};

export type ArenaFactorEvalJob = Extract<FactorEvalJobRecord, { mining_arena_id: number }>;
export type ArenaFactorEvalSubmission = ArenaFactorEvalJob & {
  status: 'queued';
  error: null;
  finished_at: null;
  report: null;
  ts_report?: never;
};
export type ArenaFactorEvalCancellation = ArenaFactorEvalJob & { status: 'cancelling' | 'cancelled' };
