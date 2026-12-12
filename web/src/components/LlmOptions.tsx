import type { LlmModel, LlmProvider } from '../api/types';

const MODEL_NAME_OVERRIDES: Record<string, string> = {
  'deepseek-flash': 'DeepSeek Flash',
  'deepseek-v4-pro': 'DeepSeek V4 Pro',
  'minimax-m4': 'MiniMax M4',
};

export function cleanProviderName(name: string) {
  return name
    .replace(/智谱\s*BigModel\s*官方/i, '智谱官方')
    .replace(/\s+/g, ' ')
    .trim();
}

export function cleanModelName(displayName: string) {
  const stripped = displayName
    .replace(/\s*[（(]\s*(?:OpenRouter|官方|智谱官方|DeepSeek|Kimi|MiniMax|Bedrock)\s*[)）]\s*$/i, '')
    .trim();
  const normalized = stripped || displayName.trim();
  return MODEL_NAME_OVERRIDES[normalized.toLowerCase()] ?? normalized;
}

function providerRank(id: string, name: string) {
  const lower = id.toLowerCase();
  if (lower.includes('openrouter') || lower.includes('bedrock')) return 1;
  if (name.includes('官方')) return 0;
  return 0;
}

export function ProviderOptions({ providers }: { providers: LlmProvider[] }) {
  return (
    <>
      <option value="" disabled>{providers.length ? '请选择供应商' : '请先添加供应商'}</option>
      {providers.map(({ id, name }) => <option key={id} value={id}>{cleanProviderName(name)} · {id}</option>)}
    </>
  );
}

export function ModelOptions({ providers, models }: { providers?: LlmProvider[]; models?: LlmModel[] }) {
  if (!models?.length) return null;
  const providerNames = new Map(providers?.map(({ id, name }) => [id, cleanProviderName(name)]));
  const groups = new Map<string, { label: string; rank: number; items: LlmModel[] }>();
  for (const model of models) {
    const label = providerNames.get(model.provider_id) ?? model.provider_id;
    let group = groups.get(model.provider_id);
    if (!group) {
      group = { label, rank: providerRank(model.provider_id, label), items: [] };
      groups.set(model.provider_id, group);
    }
    group.items.push(model);
  }
  const orderedGroups = [...groups.entries()].sort(([, a], [, b]) =>
    a.rank - b.rank || a.label.localeCompare(b.label, 'zh-CN'));
  return (
    <>
      {orderedGroups.map(([providerId, group]) => (
        <optgroup key={providerId} label={group.label}>
          {group.items
            .slice()
            .sort((a, b) => cleanModelName(a.display_name).localeCompare(cleanModelName(b.display_name), 'en'))
            .map((model) => (
              <option key={model.id} value={model.id}>{cleanModelName(model.display_name)}</option>
            ))}
        </optgroup>
      ))}
    </>
  );
}
