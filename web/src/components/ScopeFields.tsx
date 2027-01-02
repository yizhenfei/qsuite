import type { MiningUniverse, SampleOptions, TrainingOptions } from '../api/types';
import { archivedScope, featureNeutralizeLabel, predictionLabel, scopeChoices, setTrainingScope } from './scopeUniverse';
import { UniverseSelect } from './UniverseSelect';
import { ErrorText } from './ui';

type UniverseList = {
  data?: MiningUniverse[];
  error?: string;
  retry: () => void;
};

export function ScopeSelect({ label, universes, value, change, locked }: {
  label: string;
  universes: UniverseList;
  value?: string | null;
  change: (value: string) => void;
  locked?: boolean;
}) {
  const options = universes.data && scopeChoices(universes.data);
  const monthly = options?.find(item => item.id === value)?.monthly_approximation;
  return <div className="form-stack">
    <label>{label}{locked && <span className="blue"> · 继承因子集，已锁定</span>}
      <UniverseSelect options={options} value={value ?? ''} locked={locked} onChange={change} />
    </label>
    <ErrorText message={universes.error} retry={universes.retry} />
    {monthly && <span className="amber">月内成分调整可能存在偏差。</span>}
    {options?.length === 1 && <span className="muted">当前行情没有可用的指数成分数据。</span>}
  </div>;
}

export function TrainingScope<T extends SampleOptions>({ universes, inherited, config, change, stacked }: {
  universes: UniverseList;
  inherited?: string | null;
  stacked?: boolean;
  config: T;
  change: (config: T) => void;
}) {
  const scope = inherited || config.scope_universe;
  return <section className="form-stack" aria-label="训练和预测范围">
    <div className={stacked ? 'form-stack scope-fields' : 'field-grid two scope-fields'}>
      <ScopeSelect label="训练股票池" universes={universes} locked={!!inherited}
        value={scope} change={value => change(setTrainingScope(config, value))} />
      {(scope || config.sample_filter) && <fieldset>
        <legend className="muted">预测范围</legend>
        <div className="gru-choices">
          {(['filtered', 'all'] as const).map(option =>
            <label key={option}>
              <input type="radio" name="predict_scope" value={option} checked={(config.predict_scope ?? 'filtered') === option}
                onChange={() => change({ ...config, predict_scope: option })} />
              {option === 'filtered'
                ? (scope ? '仅子池内合格股票' : '仅通过过滤的股票')
                : (scope ? '扩展到母课题股票池' : '整个课题股票池')}
            </label>)}
        </div>
      </fieldset>}
    </div>
    {scope && <p className="muted" aria-live="polite">
      训练 {scope} · 预测 {predictionLabel({ ...config, scope_universe: scope })}
      {config.predict_scope === 'all' && '。池外股票沿用子池的截面变换参数。'}
      {'post_neutralize' in config && !!config.post_neutralize && '合成后中性化按实际输出范围计算。'}
    </p>}
  </section>;
}

export function ModelScopeSummary({ config, selectionUniverse }: {
  config: TrainingOptions; selectionUniverse?: string;
}) {
  const scope = archivedScope(config, selectionUniverse);
  const feature = featureNeutralizeLabel(config);
  if (!scope && !feature) return null;
  return <dl className="combine-contract">
    {scope && <>
      <div><dt className="muted">选片范围</dt><dd>{scope.selection}</dd></div>
      <div><dt className="muted">训练股票池</dt><dd>{scope.training}</dd></div>
      <div><dt className="muted">预测范围</dt><dd>{scope.prediction}</dd></div>
    </>}
    {feature && <div><dt className="muted">输入特征中性化</dt><dd className="wrap-anywhere">{feature}</dd></div>}
  </dl>;
}
