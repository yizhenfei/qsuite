import type {
  AuthState, EventStatus, FactorFullDetail, FactorPage, FactorQuery, Job, JobConversations, JobDetail, JobStatus,
  LogChunk, MaintenanceEvent, ModelPricing,
  ModelSchedule, ParserConfig, PricingSource, RoundMetrics, ServiceStatus, SourceInput, SubmitJob,
  UpdateFactor,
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

async function request<T>(path: string, options: RequestInit = {}): Promise<T> {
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

function write<T>(path: string, method: 'POST' | 'PUT' | 'DELETE', body?: object) {
  return request<T>(path, { method, body: body && JSON.stringify(body) });
}

const modelPath = (model: string) => `/pricing/models/${encodeURIComponent(model)}`;

export const api = {
  authMe: (signal?: AbortSignal) => request<AuthState>('/auth/me', { signal, cache: 'no-store' }),
  login: (username: string, password: string) =>
    write<{ authenticated: true; username: string }>('/auth/login', 'POST', { username, password }),
  logout: () => write<{ authenticated: false }>('/auth/logout', 'POST'),
  status: (signal?: AbortSignal) => request<ServiceStatus>('/status', { signal }),
  jobs: (status: JobStatus | undefined, limit: number, offset: number, signal: AbortSignal) =>
    request<Job[]>(`/jobs${queryString({ status, limit, offset })}`, { signal }),
  job: (id: number, signal: AbortSignal) => request<JobDetail>(`/jobs/${id}`, { signal }),
  factors: (params: FactorQuery, signal: AbortSignal) =>
    request<FactorPage>(`/factors${queryString({ ...params })}`, { signal }),
  factor: (id: number, signal: AbortSignal) => request<FactorFullDetail>(`/factors/${id}`, { signal }),
  updateFactor: (id: number, input: UpdateFactor) => write<FactorFullDetail>(`/factors/${id}`, 'PUT', input),
  submitJob: (input: SubmitJob) => write<Job>('/jobs', 'POST', input),
  cancelJob: (id: number) => write<Job>(`/jobs/${id}/cancel`, 'POST'),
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
  parser: (signal: AbortSignal) => request<ParserConfig>('/settings/pricing-parser', { signal }),
  sources: (signal: AbortSignal) => request<PricingSource[]>('/pricing/sources', { signal }),
  createSource: (input: SourceInput) => write<PricingSource>('/pricing/sources', 'POST', input),
  updateSource: (id: number, input: SourceInput) =>
    write<PricingSource>(`/pricing/sources/${id}`, 'PUT', input),
  deleteSource: (id: number) => write<{ id: number; deleted: true }>(`/pricing/sources/${id}`, 'DELETE'),
  syncSource: (id: number) => write<MaintenanceEvent>(`/pricing/sources/${id}/sync`, 'POST'),
  models: (signal: AbortSignal) => request<ModelPricing[]>('/pricing/models', { signal }),
  createModel: (input: ModelSchedule) => write<ModelPricing>('/pricing/models', 'POST', input),
  updateModel: (model: string, input: ModelSchedule) => write<ModelPricing>(modelPath(model), 'PUT', input),
  deleteModel: (model: string) => write<{ model: string; deleted: true }>(modelPath(model), 'DELETE'),
};
