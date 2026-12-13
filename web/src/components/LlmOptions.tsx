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
  if (!models?.length) return null;
  const providerNames = new Map(providers?.map(({ id, name }) => [id, name]));
  const groups = new Map<string, LlmModel[]>();
  for (const model of models) {
    const group = groups.get(model.provider_id);
    if (group) group.push(model);
    else groups.set(model.provider_id, [model]);
  }
  return (
    <>
      {Array.from(groups, ([id, items]) => (
        <optgroup key={id} label={providerNames.get(id) ?? id}>
          {items.map((model) => <option key={model.id} value={model.id}>{model.display_name}</option>)}
        </optgroup>
      ))}
    </>
  );
}

const MIN_ORDER = -2_147_483_648;
const MAX_ORDER = 2_147_483_647;

export function validSortOrder(raw: string) {
  const value = Number(raw);
  return raw.trim() !== '' && Number.isInteger(value) && value >= MIN_ORDER && value <= MAX_ORDER;
}

export function SortOrderInput({ value, onChange }: { value: string; onChange: (value: string) => void }) {
  return (
    <label>排序值（整数，升序）
      <input className="mono" required type="number" step={1} min={MIN_ORDER} max={MAX_ORDER}
        value={value} onChange={(event) => onChange(event.target.value)} />
    </label>
  );
}
