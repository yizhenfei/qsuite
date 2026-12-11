export type Decimal = string;
export type JobStatus = 'queued' | 'running' | 'completed' | 'failed' | 'cancelled';
export type EventStatus = 'pending' | 'verified' | 'approved' | 'rejected' | 'superseded' | 'resolved';

type PathSource = 'cli' | 'env' | 'config' | 'derived';

export interface StorageStatus {
  home_dir: string;
  home_source: PathSource;
  market_dir: string;
  db_path: string;
  artifacts_dir: string;
  jobs_dir: string;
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

export interface ServiceStatus {
  version: string;
  uptime_secs: number;
  job_counts: Record<JobStatus, number>;
  max_concurrent_jobs: number;
  running_jobs: number;
  pending_maintenance_events: number;
  qfactor_available: boolean;
  storage: StorageStatus;
}

export interface CostPolicy {
  pricing_model: string;
  max_cost_per_factor: Decimal;
  window_secs: number;
  max_total_cost: Decimal | null;
}

export type SubmitJob = {
  title?: string;
  cost_policy: Omit<CostPolicy, 'max_total_cost'> & { max_total_cost?: Decimal };
} & ({ config_toml: string } | { config_path: string });

export interface Job extends CostPolicy {
  id: number;
  kind: string;
  status: JobStatus;
  title: string;
  currency: string;
  stop_reason: string | null;
  config_toml_path: string;
  error_message: string | null;
  total_rounds: number;
  total_generated: number;
  total_accepted: number;
  total_rejected_syntax: number;
  total_hash_dup: number;
  total_gate1_failed: number;
  total_gate2_dup: number;
  total_cost: Decimal;
  active_secs: number;
  waves_completed: number;
  consecutive_failures: number;
  current_run_id: number | null;
  current_pid: number | null;
  log_path: string;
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

export interface JobDetail extends Job {
  config_toml: string | null;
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
  gate1_failed: number;
  gate2_dup: number;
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

export interface ParserConfig {
  configured: boolean;
  endpoint: string | null;
  model: string | null;
  api_key_masked: string | null;
}

export interface SourceInput {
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

export interface ModelPricing extends ModelSchedule {
  source_id: number | null;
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
