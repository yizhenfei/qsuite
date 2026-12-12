import type { LlmModel, LlmProvider } from '../api/types';

export function ProviderOptions({ providers }: { providers: LlmProvider[] }) {
  return (
    <>
      <option value="" disabled>{providers.length ? '请选择供应商' : '请先添加供应商'}</option>
      {providers.map(({ id, name }) => <option key={id} value={id}>{name} · {id}</option>)}
    </>
  );
}

export function ModelOptions({ providers, models }: { providers?: LlmProvider[]; models?: LlmModel[] }) {
  const names = new Map(providers?.map(({ id, name }) => [id, name]));
  return models?.map(({ id, provider_id, display_name }) => (
    <option key={id} value={id}>{names.get(provider_id) ?? provider_id} · {display_name}</option>
  ));
}
