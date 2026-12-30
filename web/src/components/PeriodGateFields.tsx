import type { PeriodGateConfig } from '../api/types';
import { parsePeriodGates, periodGates } from './periodGates';
import type { PeriodGateInputs } from './periodGates';
import { ErrorText } from './ui';

export function PeriodGateFields({ values, onChange, arena, locked }: {
  values: PeriodGateInputs;
  onChange: (values: PeriodGateInputs) => void;
  arena?: PeriodGateConfig;
  locked?: boolean;
}) {
  const parsed = parsePeriodGates(values, arena);
  return (
    <div className="form-stack">
      <div>
        <strong>有效期数与收益稳定性</strong>
        {!locked && <p className="muted">
          {arena ? '任务只能收紧靶场已设置的数值。' : '继承时沿用默认配置。'}
          按自然年或自然月汇总超额收益，单期贡献按所有正超额期的收益总和计算。比例填 0 到 1。
        </p>}
      </div>
      <div className="field-grid three">
        {periodGates.map(([key, label]) => {
          const value = values[key];
          const limit = arena?.[key];
          const mode = value === undefined ? 'inherit' : value === null ? 'off' : 'custom';
          const inherited = limit === undefined ? '默认值' : limit === null ? '关闭' : String(limit);
          return (
            <div key={key}>
              <label>{label}
                <select value={mode} disabled={locked} onChange={(e) => onChange({
                  ...values,
                  [key]: e.target.value === 'inherit' ? undefined : e.target.value === 'off' ? null : String(limit ?? ''),
                })}>
                  <option value="inherit">继承{arena ? '靶场 · ' : ''}{inherited}</option>
                  <option value="off" disabled={limit != null}>关闭</option>
                  <option value="custom">指定阈值</option>
                </select>
              </label>
              {mode === 'custom' && (
                <input type="text" inputMode={key === 'min_ic_periods' ? 'numeric' : 'decimal'}
                  className="mono" autoComplete="off" aria-label={`${label}阈值`} disabled={locked}
                  placeholder={key === 'min_ic_periods' ? '非负整数' : '0 – 1'} value={value ?? ''}
                  onChange={(e) => onChange({ ...values, [key]: e.target.value })} />
              )}
            </div>
          );
        })}
      </div>
      {!parsed.ok && <ErrorText message={parsed.error} />}
    </div>
  );
}
