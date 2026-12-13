import type { MiningUniverse } from '../api/types';

export function UniverseSelect({ options, value, onChange, locked }: {
  options?: MiningUniverse[];
  value: string;
  onChange: (value: string) => void;
  locked?: boolean;
}) {
  const selected = options?.find(item => item.id === value);
  return (
    <>
      <select value={value} disabled={locked || !options} onChange={event => onChange(event.target.value)}>
        {!selected && <option value={value} disabled>{value}{options && '（当前不可用）'}</option>}
        {options?.map(item => (
          <option key={item.id} value={item.id}>
            {item.name}{item.coverage_start && `（${item.id}）`}{item.monthly_approximation && ' · 月末快照近似'}
          </option>
        ))}
      </select>
      {selected?.coverage_start && (
        <span className="muted">当前覆盖自 {selected.coverage_start}{selected.monthly_approximation && '，成分按月末快照近似'}</span>
      )}
    </>
  );
}
