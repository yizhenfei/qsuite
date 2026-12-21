import type { MiningUniverse } from '../api/types';

export function universeCoverageText(option?: MiningUniverse): string | undefined {
  if (!option?.coverage_start) return undefined;
  return `当前覆盖自 ${option.coverage_start}${option.monthly_approximation ? '，成分按月末快照近似' : ''}`;
}

export function UniverseSelect({ id, name, options, value, onChange, locked, hideHint = false }: {
  id?: string;
  name?: string;
  options?: MiningUniverse[];
  value: string;
  onChange: (value: string) => void;
  locked?: boolean;
  hideHint?: boolean;
}) {
  const selected = options?.find(item => item.id === value);
  const hint = !hideHint ? universeCoverageText(selected) : undefined;
  return (
    <>
      <select id={id} name={name} value={value} disabled={locked || !options} onChange={event => onChange(event.target.value)}>
        {!selected && <option value={value} disabled>{value}{options && '（当前不可用）'}</option>}
        {options?.map(item => (
          <option key={item.id} value={item.id}>
            {item.name}{item.coverage_start && `（${item.id}）`}{item.monthly_approximation && ' · 月末快照近似'}
          </option>
        ))}
      </select>
      {hint && <span className="muted">{hint}</span>}
    </>
  );
}
