import { withCne5Diagnostics, type OnCne5Progress } from './cne5Screening';
import type {
  MarketDomain,
  MiningArenaStatus, MiningArenaFactorStatus, MiningArenaRecord, CreateMiningArenaInput, UpdateMiningArenaInput,
  MiningArenaPage, MiningArenaDetail, MiningArenaFactorPage, MiningArenaFactorQuery, MiningArenaModelStatsItem,
  CreateGlobalFactorInput, FactorCheckResult, SubmitFactorEvalInput, FactorRecord,
  ArenaFactorEvalSubmission, ArenaFactorEvalJob, ArenaFactorEvalCancellation,
  GruMiningRunRecord, GruMiningRunDetail, StartGruRunRequest,
  GpMiningRunRecord, GpMiningRunDetailResponse, StartGpRunRequest,
  StrategyTemplate, StrategyFilterStatus, StrategyDetail, StrategyPage, StrategyBuildRecord,
  CreateStrategyInput, UpdateStrategyInput, BacktestTaskRecord, SubmitBacktestTaskInput,
  BacktestRunPage, BacktestRunDetail, BacktestTradePage, BacktestCompareItem, Cne5Report,
  HoldoutBacktestListQuery, HoldoutBacktestCandidatePage, HoldoutBacktestPairPage, HoldoutBacktestPairDetail,
  HoldoutEvalSubmitResult, StudySignalRole,
  AutoscalerEventPageDto, AutoscalerSnapshot, SystemAlertPageDto, TaskAction, TaskEventPageDto,
  TaskPageDto, TaskViewDto, UpdateAutoscalerSettingsInput, WorkerClusterSummary, WorkerMetricSeriesDto,
  StudyFactorSetRecord, StudyFactorSetPage, FactorSetFilterSpec, FactorSetPreview, StudyFactorSetDetail, FactorSetSliceDetail, CreateStudyFactorSetInput, UpdateStudyFactorSetInput,
  CombineRunListFilter, CreateStudyCombineRunInput, StudyCombineDryRun, StudyCombineRunRecord, StudyCombineRunDetail, SingleFactorBenchmark,
  StudyTemplate, StudyStatus, StudySortField, FactorSortOrder, StudyRecord, StudyPage, StudyDetail, CreateStudyInput, UpdateStudyInput,
  AuthState, ManagedTaskPage, MiningLlmReconcileAction, TaskStatusFilter,
  CurationOverride, CurationRunMode, CurationTask, CurationStats, EventStatus,
  FactorCurationRecord, FactorFullDetail, FactorPage, FactorQuery, Job, JobConversations,
  JobDetail, JobSortField, JobSortOrder, JobStatusFilter, LogChunk, MaintenanceEvent, LlmModel,
  LlmModelInput, LlmProvider, LlmProviderInput, PricingParserSetting, PricingSource, RoundMetrics,
  MiningBenchmark, MiningSettings, MiningSettingsInput, MiningUniverse, ReleasesResponse, ServiceStatus, SiteSettings, SourceInput,
  StudySeedInput, StudySeedRunRecord, SubmitJobInput, UpdateCostPolicyInput, UpdateFactor, UpdateSiteSettings,
  LlmMiningProposalStatus, LlmMiningProposalRecord, ApproveLlmMiningProposalInput, RejectLlmMiningProposalInput,
} from './types';

export class ApiRequestError extends Error {
  constructor(message: string, readonly status: number, readonly code?: string, readonly retryAfterSecs?: number) {
    super(message);
    this.name = 'ApiRequestError';
  }
}

let unauthorized: (() => void) | undefined;

export function setUnauthorizedHandler(handler: () => void) {
  unauthorized = handler;
  return () => {
    if (unauthorized === handler) unauthorized = undefined;
  };
}

type Query = Record<string, string | number | undefined>;

function queryString(params: Query) {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined) search.set(key, String(value));
  }
  return `?${search.toString()}`;
}

export async function request<T>(path: string, options: RequestInit = {}): Promise<T> {
  const onUnauthorized = unauthorized;
  let response: Response;
  try {
    response = await fetch(`/api${path}`, {
      ...options,
      headers: {
        Accept: 'application/json',
        ...(options.body === undefined ? {} : { 'Content-Type': 'application/json' }),
      },
    });
  } catch (error) {
    if (options.signal?.aborted) throw error;
    throw new Error('无法连接 QSuite 服务');
  }
  const payload = await response.json().catch(() => undefined);
  if (!response.ok) {
    if (response.status === 401 && !path.startsWith('/auth/') && onUnauthorized === unauthorized && !options.signal?.aborted) {
      onUnauthorized?.();
    }
    const error = payload?.error;
    throw new ApiRequestError(error?.message ?? `请求失败（HTTP ${response.status}）`,
      response.status, error?.code, error?.retry_after_secs);
  }
  if (payload === undefined) throw new Error('QSuite 服务返回了无效响应');
  return payload as T;
}

export function write<T>(path: string, method: 'POST' | 'PUT' | 'DELETE', body?: object) {
  return request<T>(path, { method, body: body && JSON.stringify(body) });
}

const providerPath = (id: string) => `/llm/providers/${encodeURIComponent(id)}`;

type PageQuery = { q?: string; limit?: number; offset?: number };
type RunQuery = PageQuery & { segment_seq?: number };
const runs = (id: number) => `/studies/${id}/backtests`;
const tasks = (id: number) => `/studies/${id}/backtest-tasks`;

export const api = {
  strategyTemplates: (signal?: AbortSignal) => request<StrategyTemplate[]>('/strategy-templates', { signal }),
  strategies: (params: PageQuery & { market?: MarketDomain; status?: StrategyFilterStatus }, signal?: AbortSignal) =>
    request<StrategyPage>('/strategies' + queryString(params), { signal }),
  createStrategy: (input: CreateStrategyInput) => write<StrategyDetail>('/strategies', 'POST', input),
  strategy: (id: number, signal?: AbortSignal) => request<StrategyDetail>(`/strategies/${id}`, { signal }),
  updateStrategy: (id: number, input: UpdateStrategyInput) => write<StrategyDetail>(`/strategies/${id}`, 'PUT', input),
  deleteStrategy: (id: number) => write<{ deleted: boolean }>(`/strategies/${id}`, 'DELETE'),
  compileStrategy: (id: number, input: UpdateStrategyInput = {}) =>
    write<StrategyDetail>(`/strategies/${id}/compile`, 'POST', input),
  strategyBuild: (id: number, buildId: number, signal?: AbortSignal) =>
    request<StrategyBuildRecord>(`/strategies/${id}/builds/${buildId}`, { signal }),
  studyBacktestTasks: (id: number, params: RunQuery, signal?: AbortSignal) =>
    request<BacktestTaskRecord[]>(tasks(id) + queryString(params), { signal }),
  submitStudyBacktestTask: (id: number, input: SubmitBacktestTaskInput) =>
    write<BacktestTaskRecord>(tasks(id), 'POST', input),
  cancelStudyBacktestTask: (id: number, task: number) =>
    write<BacktestTaskRecord>(`${tasks(id)}/${task}/cancel`, 'POST'),
  studyBacktestTaskLogs: (id: number, task: number, offset: number, signal?: AbortSignal) =>
    request<LogChunk>(`${tasks(id)}/${task}/logs${queryString({ offset })}`, { signal }),
  studyBacktests: (id: number, params: RunQuery, signal?: AbortSignal) =>
    request<BacktestRunPage>(runs(id) + queryString(params), { signal }),
  studyBacktest: (id: number, run: number, signal?: AbortSignal) =>
    request<BacktestRunDetail>(`${runs(id)}/${run}`, { signal }),
  studyBacktestCne5: (id: number, run: number, benchmark: string | undefined, signal: AbortSignal) =>
    request<{ cne5?: Cne5Report | null }>(`${runs(id)}/report/${run}` +
      queryString({ cne5: 'true', monthly: 'true', benchmark }), { signal }),
  deleteStudyBacktest: (id: number, run: number) =>
    write<{ deleted: boolean; id: number }>(`${runs(id)}/${run}`, 'DELETE'),
  studyBacktestTrades: (id: number, run: number, params: PageQuery & { side?: string }, signal?: AbortSignal) =>
    request<BacktestTradePage>(`${runs(id)}/${run}/trades${queryString(params)}`, { signal }),
  compareStudyBacktests: (id: number, ids: number[], signal?: AbortSignal) =>
    request<BacktestCompareItem[]>(runs(id) + '/compare' + queryString({ ids: ids.join(',') }), { signal }),
  studyHoldoutBacktestCandidates: (id: number, params: HoldoutBacktestListQuery, signal?: AbortSignal) =>
    request<HoldoutBacktestCandidatePage>(`/studies/${id}/holdout-backtest-candidates${queryString({ ...params })}`, { signal }),
  studyHoldoutBacktests: (id: number, params: HoldoutBacktestListQuery, signal?: AbortSignal) =>
    request<HoldoutBacktestPairPage>(`/studies/${id}/holdout-backtests${queryString({ ...params })}`, { signal }),
  submitStudyHoldoutBacktests: (id: number, sourceRunIds: number[]) =>
    write<{ tasks: BacktestTaskRecord[] }>(`/studies/${id}/holdout-backtests`, 'POST', { source_run_ids: sourceRunIds }),
  studyHoldoutBacktestDetail: (id: number, runId: number, signal?: AbortSignal) =>
    request<HoldoutBacktestPairDetail>(`/studies/${id}/holdout-backtests/${runId}`, { signal }),
  submitStudyHoldoutEvals: (id: number, signalRole?: StudySignalRole) =>
    write<HoldoutEvalSubmitResult>(`/studies/${id}/holdout-evals`, 'POST', signalRole ? { signal_role: signalRole } : {}),
  authMe: (signal?: AbortSignal) => request<AuthState>('/auth/me', { signal, cache: 'no-store' }),
  login: (username: string, password: string) =>
    write<{ authenticated: true; username: string }>('/auth/login', 'POST', { username, password }),
  logout: () => write<{ authenticated: false }>('/auth/logout', 'POST'),
  status: (signal?: AbortSignal) => request<ServiceStatus>('/status', { signal }),
  releases: (limit = 10, signal?: AbortSignal) =>
    request<ReleasesResponse>(`/releases${queryString({ limit })}`, { signal }),
  autoscaler: (signal?: AbortSignal) => request<AutoscalerSnapshot>('/autoscaler', { signal }),
  updateAutoscalerSettings: (input: UpdateAutoscalerSettingsInput) =>
    write<AutoscalerSnapshot>('/autoscaler/settings', 'PUT', input),
  releaseAllAutoscalerInstances: (input: { preview: boolean; op_id: string; expected_state_version?: number }) => write<AutoscalerSnapshot>('/autoscaler/release-all', 'POST', input),
  autoscalerEvents: (
    params: { limit?: number; before_event_id?: number; filter?: string },
    signal?: AbortSignal,
  ) => request<AutoscalerEventPageDto>(`/autoscaler/events${queryString(params)}`, { signal }),
  alerts: (
    params: { status?: string; target_kind?: string; target_id?: string; limit?: number; offset?: number },
    signal?: AbortSignal,
  ) => request<SystemAlertPageDto>(`/alerts${queryString(params)}`, { signal }),
  workers: (signal?: AbortSignal) => request<WorkerClusterSummary>('/workers', { signal }),
  workerMetrics: (id: string, granularity: '1m' | '1h', signal?: AbortSignal) =>
    request<WorkerMetricSeriesDto>(`/workers/${encodeURIComponent(id)}/metrics${queryString({ granularity })}`, { signal }),
  workerCommand: (
    workerId: number,
    action: 'drain' | 'resume' | 'release',
    body: { session_id: string; expected_state_version: number; op_id: string },
  ) => write<unknown>(`/workers/${workerId}/${action}`, 'POST', body),
  studyTemplates: (signal: AbortSignal) => request<StudyTemplate[]>('/study-templates', { signal }),
  studies: (params: {
    market?: MarketDomain;
    status?: StudyStatus;
    universe?: string;
    q?: string;
    sort?: StudySortField;
    order?: FactorSortOrder;
    limit?: number;
    offset?: number;
  }, signal: AbortSignal) =>
    request<StudyPage>(`/studies${queryString(params)}`, { signal }),
  createStudy: (input: CreateStudyInput) => write<StudyRecord>('/studies', 'POST', input),
  study: (id: number, signal: AbortSignal) => request<StudyDetail>(`/studies/${id}`, { signal }),
  updateStudy: (id: number, input: UpdateStudyInput) => write<StudyDetail>(`/studies/${id}`, 'PUT', input),
  advanceStudy: (id: number) => write<StudyDetail>(`/studies/${id}/advance`, 'POST'),
  studyGruCombines: (id: number, signal?: AbortSignal) =>
    request<GruMiningRunRecord[]>(`/studies/${id}/gru-combines`, { signal }),
  startStudyGruCombine: (id: number, input: StartGruRunRequest) =>
    write<GruMiningRunRecord>(`/studies/${id}/gru-combines`, 'POST', input),
  studyGruCombineDetail: (id: number, run: number, signal?: AbortSignal) =>
    request<GruMiningRunDetail>(`/studies/${id}/gru-combines/${run}`, { signal }),
  cancelStudyGruCombine: (id: number, run: number) =>
    write<GruMiningRunRecord>(`/studies/${id}/gru-combines/${run}/cancel`, 'POST'),
  miningArenas: (
    params: { market?: MarketDomain; status?: MiningArenaStatus; universe?: string; q?: string; limit?: number; offset?: number },
    signal?: AbortSignal,
  ) => request<MiningArenaPage>(`/mining-arenas${queryString(params)}`, { signal }),
  createMiningArena: (input: CreateMiningArenaInput) =>
    write<MiningArenaRecord>('/mining-arenas', 'POST', input),
  miningArena: (target: number | string, signal?: AbortSignal) =>
    request<MiningArenaDetail>(`/mining-arenas/${encodeURIComponent(String(target))}`, { signal }),
  updateMiningArena: (target: number | string, input: UpdateMiningArenaInput) =>
    write<MiningArenaDetail>(`/mining-arenas/${encodeURIComponent(String(target))}`, 'PUT', input),
  miningArenaFactors: (target: number | string, params: MiningArenaFactorQuery, signal?: AbortSignal) =>
    request<MiningArenaFactorPage>(`/mining-arenas/${encodeURIComponent(String(target))}/factors${queryString({ ...params })}`, { signal }),
  listMiningArenaRejections: (
    target: number | string,
    params: { origin?: 'llm' | 'gp' | 'import'; reason?: string; limit?: number; offset?: number } = {},
    signal?: AbortSignal,
  ) => request<import('./types').ArenaRejectionPage>(`/mining-arenas/${encodeURIComponent(String(target))}/rejections${queryString(params)}`, { signal }),
  updateMiningArenaFactorStatus: (
    target: number | string,
    factor: number | string,
    input: { status: MiningArenaFactorStatus; status_note?: string },
  ) => write<{ ok: boolean }>(`/mining-arenas/${encodeURIComponent(String(target))}/factors/${encodeURIComponent(String(factor))}`, 'PUT', input),
  miningArenaModelStats: (target: number | string, signal?: AbortSignal) =>
    request<MiningArenaModelStatsItem[]>(`/mining-arenas/${encodeURIComponent(String(target))}/model-stats`, { signal }),
  submitArenaFactorEval: (target: number | string, input: SubmitFactorEvalInput) =>
    write<ArenaFactorEvalSubmission>(`/mining-arenas/${encodeURIComponent(String(target))}/factor-evals`, 'POST', input),
  rangeFactorEval: (target: number | string, evalId: number | string, signal?: AbortSignal) =>
    request<ArenaFactorEvalJob>(`/mining-arenas/${encodeURIComponent(String(target))}/factor-evals/${encodeURIComponent(String(evalId))}`, { signal }),
  cancelRangeFactorEval: (target: number | string, evalId: number | string) =>
    write<ArenaFactorEvalCancellation>(`/mining-arenas/${encodeURIComponent(String(target))}/factor-evals/${encodeURIComponent(String(evalId))}/cancel`, 'POST'),
  allRangeGruRuns: (params: { mining_arena_id?: number; market?: MarketDomain } = {}, signal?: AbortSignal) =>
    request<GruMiningRunRecord[]>(`/gru-runs${queryString(params)}`, { signal }),
  rangeGruRuns: (target: number | string, signal?: AbortSignal) =>
    request<GruMiningRunRecord[]>(`/mining-arenas/${encodeURIComponent(String(target))}/gru-runs`, { signal }),
  startArenaGruRun: (target: number | string, input: StartGruRunRequest) =>
    write<GruMiningRunRecord>(`/mining-arenas/${encodeURIComponent(String(target))}/gru-runs`, 'POST', input),
  rangeGruRunDetail: (target: number | string, runId: number, signal?: AbortSignal) =>
    request<GruMiningRunDetail>(`/mining-arenas/${encodeURIComponent(String(target))}/gru-runs/${runId}`, { signal }),
  cancelRangeGruRun: (target: number | string, runId: number) =>
    write<GruMiningRunRecord>(`/mining-arenas/${encodeURIComponent(String(target))}/gru-runs/${runId}/cancel`, 'POST'),
  allGpRuns: (
    params: { arena_id?: number; market?: MarketDomain; status?: string; limit?: number; offset?: number } = {},
    signal?: AbortSignal,
  ) => request<GpMiningRunRecord[]>(`/gp-runs${queryString(params)}`, { signal }),
  rangeGpRuns: (
    target: number | string,
    params: { status?: string; limit?: number; offset?: number } = {},
    signal?: AbortSignal,
  ) => request<GpMiningRunRecord[]>(`/mining-arenas/${encodeURIComponent(String(target))}/gp-runs${queryString(params)}`, { signal }),
  startArenaGpRun: (target: number | string, input: StartGpRunRequest) =>
    write<GpMiningRunRecord>(`/mining-arenas/${encodeURIComponent(String(target))}/gp-runs`, 'POST', input),
  rangeGpRunDetail: (target: number | string, runId: number, signal?: AbortSignal) =>
    request<GpMiningRunDetailResponse>(`/mining-arenas/${encodeURIComponent(String(target))}/gp-runs/${runId}`, { signal }),
  pauseRangeGpRun: (target: number | string, runId: number) =>
    write<GpMiningRunRecord>(`/mining-arenas/${encodeURIComponent(String(target))}/gp-runs/${runId}/pause`, 'POST'),
  resumeRangeGpRun: (target: number | string, runId: number) =>
    write<GpMiningRunRecord>(`/mining-arenas/${encodeURIComponent(String(target))}/gp-runs/${runId}/resume`, 'POST'),
  cancelRangeGpRun: (target: number | string, runId: number) =>
    write<GpMiningRunRecord>(`/mining-arenas/${encodeURIComponent(String(target))}/gp-runs/${runId}/cancel`, 'POST'),
  studyFactorSets: (studyId: number, signal?: AbortSignal) =>
    request<StudyFactorSetRecord[]>(`/studies/${studyId}/factor-sets`, { signal }),
  studyFactorSetsPage: (
    studyId: number,
    params: { status?: string; q?: string; limit?: number; offset?: number },
    signal?: AbortSignal,
  ) => request<StudyFactorSetPage>(`/studies/${studyId}/factor-sets/page${queryString(params)}`, { signal }),
  previewStudyFactorSet: (studyId: number, spec: FactorSetFilterSpec, signal?: AbortSignal, progress?: OnCne5Progress) =>
    withCne5Diagnostics<FactorSetPreview>(request, studyId, `/studies/${studyId}/factor-sets/preview`, spec, signal, progress),
  createStudyFactorSet: (studyId: number, input: CreateStudyFactorSetInput, progress?: OnCne5Progress) =>
    withCne5Diagnostics<StudyFactorSetDetail>(request, studyId, `/studies/${studyId}/factor-sets`, input, undefined, progress),
  studyFactorSet: (studyId: number, setId: number, signal?: AbortSignal) =>
    request<StudyFactorSetDetail>(`/studies/${studyId}/factor-sets/${setId}`, { signal }),
  studyFactorSetSlice: (studyId: number, setId: number, sliceSeq: number, signal?: AbortSignal) =>
    request<FactorSetSliceDetail>(`/studies/${studyId}/factor-sets/${setId}/slices/${sliceSeq}`, { signal }),
  updateStudyFactorSet: (studyId: number, setId: number, input: UpdateStudyFactorSetInput) =>
    write<StudyFactorSetDetail>(`/studies/${studyId}/factor-sets/${setId}`, 'PUT', input),
  deleteStudyFactorSet: (studyId: number, setId: number) =>
    write<{ id: number; deleted: boolean }>(`/studies/${studyId}/factor-sets/${setId}`, 'DELETE'),
  cancelStudyFactorSet: (studyId: number, setId: number) =>
    write<StudyFactorSetDetail>(`/studies/${studyId}/factor-sets/${setId}/cancel`, 'POST'),
  retryStudyFactorSet: (studyId: number, setId: number) =>
    write<StudyFactorSetDetail>(`/studies/${studyId}/factor-sets/${setId}/retry`, 'POST'),
  studyCombineRuns: (studyId: number, params: { status?: CombineRunListFilter; limit?: number } = {}, signal?: AbortSignal) =>
    request<StudyCombineRunRecord[]>(`/studies/${studyId}/combine-runs${queryString(params)}`, { signal }),
  dryRunStudyCombine: (studyId: number, input: CreateStudyCombineRunInput) =>
    write<StudyCombineDryRun>(`/studies/${studyId}/combine-runs/dry-run`, 'POST', input),
  startStudyCombineRun: (studyId: number, input: CreateStudyCombineRunInput) =>
    write<StudyCombineRunRecord>(`/studies/${studyId}/combine-runs`, 'POST', input),
  studyCombineRun: (studyId: number, runId: number, signal?: AbortSignal) =>
    request<StudyCombineRunDetail>(`/studies/${studyId}/combine-runs/${runId}`, { signal }),
  cancelStudyCombineRun: (studyId: number, runId: number) =>
    write<StudyCombineRunRecord>(`/studies/${studyId}/combine-runs/${runId}/cancel`, 'POST'),
  singleFactorBenchmark: (studyId: number, segmentSeq?: number, signal?: AbortSignal) =>
    request<SingleFactorBenchmark | null>(`/studies/${studyId}/single-factor-benchmark${queryString({ segment_seq: segmentSeq })}`, { signal }),
  seedStudy: (id: number, input?: StudySeedInput) => write<StudySeedRunRecord>(`/studies/${id}/seed`, 'POST', input ?? {}),
  studySeedRuns: (id: number, signal?: AbortSignal) => request<StudySeedRunRecord[]>(`/studies/${id}/seed-runs`, { signal }),
  cancelStudySeedRun: (studyId: number, runId: number) => write<StudySeedRunRecord>(`/studies/${studyId}/seed-runs/${runId}/cancel`, 'POST'),
  retryStudySeedRun: (studyId: number, runId: number) => write<StudySeedRunRecord>(`/studies/${studyId}/seed-runs/${runId}/retry`, 'POST'),
  curationStats: (signal?: AbortSignal) => request<CurationStats>('/curation/stats', { signal }),
  runCuration: (mode: CurationRunMode = 'incremental') =>
    write<CurationTask>('/curation/run', 'POST', { mode, wait: false }),
  curationTasks: (
    params: { status?: TaskStatusFilter; limit?: number; offset?: number },
    signal?: AbortSignal,
  ) => request<ManagedTaskPage>(`/tasks${queryString({ kind: 'curation', ...params })}`, { signal }),
  tasks: (
    params: {
      status?: string;
      kind?: string;
      study_id?: string | number;
      mining_arena_id?: string | number;
      priority?: string | number;
      q?: string;
      limit?: number;
      offset?: number;
      include_short_factor_evals?: string;
    },
    signal?: AbortSignal,
  ) => request<TaskPageDto>(`/tasks${queryString(params)}`, { signal }),
  taskEvents: (
    id: number,
    params: { limit?: number; before_event_id?: number; filter?: string },
    signal?: AbortSignal,
  ) => request<TaskEventPageDto>(`/tasks/${id}/events${queryString(params)}`, { signal }),
  task: (id: number, signal?: AbortSignal) => request<TaskViewDto>(`/tasks/${id}`, { signal }),
  taskCommand: (
    id: number,
    action: TaskAction,
    body: { expected_state_version: number; op_id?: string },
  ) => write<TaskViewDto>(`/tasks/${id}/${action}`, 'POST', body),
  updateTaskPriority: (
    id: number,
    body: { expected_state_version: number; priority: number },
  ) => write<TaskViewDto>(`/tasks/${id}/priority`, 'PUT', body),
  setCurationOverride: (id: number, value: CurationOverride | null) =>
    write<FactorCurationRecord>(`/factors/${id}/curation-override`, 'PUT', { override: value }),
  jobs: (
    status: JobStatusFilter | undefined,
    limit: number,
    offset: number,
    signal: AbortSignal,
    sort?: JobSortField,
    order?: JobSortOrder,
    miningArenaId?: number,
    market?: MarketDomain,
  ) =>
    request<Job[]>(`/jobs${queryString({ status, sort, order, limit, offset, mining_arena_id: miningArenaId, market })}`, { signal }),
  job: (id: number, signal: AbortSignal) => request<JobDetail>(`/jobs/${id}`, { signal }),
  factors: (params: FactorQuery, signal: AbortSignal, progress?: OnCne5Progress) =>
    withCne5Diagnostics<FactorPage>(request, params.study_id, `/factors${queryString({ ...params })}`, undefined, signal, progress),
  createGlobalFactor: (input: CreateGlobalFactorInput) =>
    write<FactorRecord>('/factors', 'POST', input),
  checkFactor: (input: { toml: string; market?: MarketDomain; mining_arena?: string }) =>
    write<FactorCheckResult>('/factors/check', 'POST', input),
  factor: (id: number, signal: AbortSignal, studyId?: number) =>
    request<FactorFullDetail>(`/factors/${id}${studyId != null ? queryString({ study_id: studyId }) : ''}`, { signal }),
  updateFactor: (id: number, input: UpdateFactor, studyId?: number) =>
    write<FactorFullDetail>(`/factors/${id}${studyId != null ? queryString({ study_id: studyId }) : ''}`, 'PUT', input),
  submitJob: (input: SubmitJobInput) => write<Job>('/jobs', 'POST', input),
  updateJobCostPolicy: (id: number, input: UpdateCostPolicyInput) => write<Job>(`/jobs/${id}/cost-policy`, 'PUT', input),
  cancelJob: (id: number) => write<Job>(`/jobs/${id}/cancel`, 'POST'),
  retryJob: (id: number) => write<Job>(`/jobs/${id}/retry`, 'POST'),
  reconcileJobLlmRequest: (
    id: number,
    body: { expected_state_version: number; action: MiningLlmReconcileAction },
  ) => write<TaskViewDto>(`/jobs/${id}/reconcile-llm-request`, 'POST', body),
  metrics: (id: number, limit: number, offset: number, signal: AbortSignal) =>
    request<RoundMetrics[]>(`/jobs/${id}/metrics${queryString({ limit, offset })}`, { signal }),
  conversations: (id: number, signal: AbortSignal) =>
    request<JobConversations>(`/jobs/${id}/conversations`, { signal }),
  logs: (id: number, offset: number, signal: AbortSignal) =>
    request<LogChunk>(`/jobs/${id}/logs${queryString({ offset })}`, { signal }),
  events: (status: EventStatus | undefined, limit: number, offset: number, signal: AbortSignal) =>
    request<MaintenanceEvent[]>(`/maintenance/events${queryString({ status, limit, offset })}`, { signal }),
  resolveEvent: (id: number, action: 'approve' | 'reject') =>
    write<MaintenanceEvent>(`/maintenance/events/${id}/${action}`, 'POST'),
  providers: (signal: AbortSignal) => request<LlmProvider[]>('/llm/providers', { signal }),
  createProvider: (input: LlmProviderInput) => write<LlmProvider>('/llm/providers', 'POST', input),
  updateProvider: (id: string, input: LlmProviderInput) => write<LlmProvider>(providerPath(id), 'PUT', input),
  deleteProvider: (id: string) => write<{ id: string; deleted: boolean }>(providerPath(id), 'DELETE'),
  models: (signal: AbortSignal) => request<LlmModel[]>('/llm/models', { signal }),
  createModel: (input: LlmModelInput) => write<LlmModel>('/llm/models', 'POST', input),
  updateModel: (id: number, input: LlmModelInput) => write<LlmModel>(`/llm/models/${id}`, 'PUT', input),
  deleteModel: (id: number) => write<{ id: number; deleted: boolean }>(`/llm/models/${id}`, 'DELETE'),
  parser: (signal: AbortSignal) => request<PricingParserSetting>('/settings/pricing-parser', { signal }),
  updateParser: (input: PricingParserSetting) => write<PricingParserSetting>('/settings/pricing-parser', 'PUT', input),
  miningUniverses: (signal: AbortSignal) => request<MiningUniverse[]>('/mining/universes', { signal }),
  miningBenchmarks: (signal: AbortSignal) => request<MiningBenchmark[]>('/mining/benchmarks', { signal }),
  miningSettings: (signal: AbortSignal) => request<MiningSettings>('/settings/mining', { signal }),
  updateMiningSettings: (input: MiningSettingsInput) => write<MiningSettings>('/settings/mining', 'PUT', input),
  siteSettings: (signal: AbortSignal) => request<SiteSettings>('/settings/site', { signal }),
  updateSiteSettings: (input: UpdateSiteSettings) => write<SiteSettings>('/settings/site', 'PUT', input),
  sources: (signal: AbortSignal) => request<PricingSource[]>('/pricing/sources', { signal }),
  createSource: (input: SourceInput) => write<PricingSource>('/pricing/sources', 'POST', input),
  updateSource: (id: number, input: SourceInput) =>
    write<PricingSource>(`/pricing/sources/${id}`, 'PUT', input),
  deleteSource: (id: number) => write<{ id: number; deleted: true }>(`/pricing/sources/${id}`, 'DELETE'),
  syncSource: (id: number) => write<MaintenanceEvent>(`/pricing/sources/${id}/sync`, 'POST'),
  llmProposals: (
    params: { status?: LlmMiningProposalStatus; arena?: string | number; limit?: number; offset?: number },
    signal?: AbortSignal,
  ) => request<LlmMiningProposalRecord[]>(`/llm-proposals${queryString(params)}`, { signal }),
  llmProposal: (id: number, signal?: AbortSignal) =>
    request<LlmMiningProposalRecord>(`/llm-proposals/${id}`, { signal }),
  approveLlmProposal: (id: number, input: ApproveLlmMiningProposalInput = {}) =>
    write<LlmMiningProposalRecord>(`/llm-proposals/${id}/approve`, 'POST', input),
  rejectLlmProposal: (id: number, input: RejectLlmMiningProposalInput = {}) =>
    write<LlmMiningProposalRecord>(`/llm-proposals/${id}/reject`, 'POST', input),
  cancelLlmProposal: (id: number) =>
    write<LlmMiningProposalRecord>(`/llm-proposals/${id}/cancel`, 'POST', {}),
};
