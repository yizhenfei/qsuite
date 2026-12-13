import type { LlmModelInput } from '../api/types';

const MAX_U32 = 4_294_967_295;

export const numericParameters = [
  { field: 'batchSize', toml: 'batch_size', label: '每轮生成因子数', min: 1, max: 128 },
  { field: 'maxOutputTokens', toml: 'max_tokens', label: '单次输出上限（max_tokens）', min: 1, max: MAX_U32 },
  { field: 'temperature', toml: 'temperature', label: '采样温度', min: 0, max: 2 },
  { field: 'timeoutSecs', toml: 'timeout_secs', label: '请求超时（秒）', min: 1, max: MAX_U32 },
  { field: 'maxRetries', toml: 'max_retries', label: '最大重试次数', min: 0, max: MAX_U32 },
] as const;

export type NumericParameters = Record<typeof numericParameters[number]['field'], string>;

export function modelParameters(model?: LlmModelInput): NumericParameters {
  return {
    batchSize: String(model?.default_batch_size ?? ''),
    maxOutputTokens: String(model?.default_max_tokens ?? ''),
    temperature: String(model?.default_temperature ?? ''),
    timeoutSecs: String(model?.timeout_secs ?? ''),
    maxRetries: String(model?.max_retries ?? ''),
  };
}

export function validateParameters(values: NumericParameters, supportsTemperature: boolean) {
  for (const { field, label, min, max } of numericParameters) {
    if (!values[field].trim() || (field === 'temperature' && !supportsTemperature)) continue;
    const value = Number(values[field]);
    if (field !== 'temperature' && !Number.isSafeInteger(value)) return `${label}须为整数`;
    if (!Number.isFinite(value) || value < min || value > max) {
      return `${label}须在 ${min}–${max} 之间`;
    }
  }
}

export function optionalNumber(raw: string) {
  return raw.trim() ? Number(raw) : null;
}
