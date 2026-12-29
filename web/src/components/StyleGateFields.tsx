import type { StyleGateConfig } from '../api/types';
import { parseStyleGate, styleConstraints, styleMetrics } from './styleGate';
import type { StyleInputs } from './styleGate';
import { ErrorText } from './ui';

export function StyleGateFields({ universe, values, onChange, inherited }: {
  universe: string;
  values: StyleInputs;
  onChange: (next: StyleInputs) => void;
  inherited?: StyleGateConfig;
}) {
  const parsed = parseStyleGate(values, universe, false, inherited);
  const current = inherited ? styleConstraints(inherited) : [];
  return (
    <>
      <div>
        <div style={{ display: 'flex', justifyContent: 'space-between' }}>
          <strong>风格准入（可选）</strong>
          <button type="button" className="text-button muted" onClick={() => onChange({})}>
            {inherited ? '清空任务限制' : '清空限制'}
          </button>
        </div>
        <p className="muted">
          {inherited ? '任务限制与靶场限制取交集，留空沿用靶场限制。' : '留空不限。'}
          下限和上限取 −1 到 1，绝对值上限取 0 到 1。
        </p>
        {current.length > 0 && <p className="muted">靶场限制　{current.join(' · ')}</p>}
      </div>
      {styleMetrics.map(({ label, name, keys }) =>
        name === 'corr_size' && universe.trim().toLowerCase() === 'all-etf' ? null : (
          <div className="field-grid three" key={name}>
            {keys.map((key, i) => (
              <label key={key}>{label}相关{['下限', '上限', '绝对值上限'][i]}
                <input type="text" inputMode="decimal" className="mono" autoComplete="off"
                  placeholder={inherited ? '沿用靶场' : '不限'} value={values[key] ?? ''}
                  onChange={(e) => onChange({ ...values, [key]: e.target.value })} />
              </label>
            ))}
          </div>
        ),
      )}
      {!parsed.ok && <ErrorText message={parsed.error} />}
    </>
  );
}
