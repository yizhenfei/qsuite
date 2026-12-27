import type { LlmProvider, LlmProviderInput } from '../api/types';

export interface ProviderFormValues {
  id: string;
  name: string;
  protocol: string;
  endpoint: string;
  sortOrder: number;
  maxConcurrentRequests: number;
  requiresApproval: boolean;
}

/**
 * Builds the `LlmProviderInput` payload for create/update requests.
 *
 * When editing an existing provider, `requires_approval` is only included if
 * the user explicitly toggled it relative to `initial.requires_approval`.
 * Omitting the field lets the backend preserve concurrent policy changes made
 * by another administrator while this editor was open.
 */
export function buildProviderInput(
  values: ProviderFormValues,
  initial?: Pick<LlmProvider, 'requires_approval'>,
): LlmProviderInput {
  const isCodexCli = values.protocol === 'codex_cli';
  const trimmedEndpoint = values.endpoint.trim() || (isCodexCli ? 'codex' : '');
  const input: LlmProviderInput = {
    max_concurrent_requests: values.maxConcurrentRequests,
    sort_order: values.sortOrder,
    id: values.id.trim(),
    name: values.name.trim(),
    endpoint: trimmedEndpoint,
    protocol: values.protocol,
  };
  const initialRequiresApproval = initial?.requires_approval ?? true;
  if (!initial || values.requiresApproval !== initialRequiresApproval) {
    input.requires_approval = values.requiresApproval;
  }
  return input;
}
