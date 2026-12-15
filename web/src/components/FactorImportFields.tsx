import type { FactorImportDefaults } from '../api/types';

export function factorImportDraft(value?: FactorImportDefaults) {
  if (!value) {
    return {
      minIr: '1.25', minFitness: '1.0', minRankIc: '0.02', maxTurnover: '1.40',
      maxCorr: '0.70', minPosYear: '0.70', minAutocorr: '', autoFlipSign: true,
    };
  }
  return {
    minIr: value.min_ir?.toString() ?? '',
    minFitness: String(value.min_fitness),
    minRankIc: String(value.min_rank_ic_mean),
    maxTurnover: value.max_two_sided_turnover?.toString() ?? '',
    maxCorr: String(value.max_abs_rank_corr),
    minPosYear: value.min_positive_year_ratio?.toString() ?? '',
    minAutocorr: value.min_autocorr?.toString() ?? '',
    autoFlipSign: value.auto_flip_sign,
  };
}

export type FactorImportDraft = ReturnType<typeof factorImportDraft>;

const inputs = [
  { key: 'minIr', label: '最低 IR' },
  { key: 'minFitness', label: '最低 Fitness', required: true },
  { key: 'minRankIc', label: '最低 |RankIC|', required: true, min: 0, max: 1 },
  { key: 'maxTurnover', label: '最大双边换手', min: 0 },
  { key: 'maxCorr', label: '截面秩相关上限', required: true, min: 0, max: 1 },
  { key: 'minPosYear', label: '正收益年份占比', min: 0, max: 1 },
  { key: 'minAutocorr', label: '日秩自相关下限', min: -1, max: 1 },
] as const;

export function parseFactorImport(fields: FactorImportDraft): FactorImportDefaults {
  const optional = (value: string) => value.trim() ? Number(value) : null;
  const corr = Number(fields.maxCorr);
  if (!(corr > 0 && corr <= 1)) throw new Error('截面秩相关上限需在 (0, 1] 区间内');
  return {
    min_ir: optional(fields.minIr),
    min_fitness: Number(fields.minFitness),
    min_rank_ic_mean: Number(fields.minRankIc),
    max_two_sided_turnover: optional(fields.maxTurnover),
    max_abs_rank_corr: corr,
    min_positive_year_ratio: optional(fields.minPosYear),
    min_autocorr: optional(fields.minAutocorr),
    auto_flip_sign: fields.autoFlipSign,
  };
}

export function FactorImportFields({ fields, onChange, busy }: {
  fields: FactorImportDraft;
  onChange: (value: FactorImportDraft) => void;
  busy: boolean;
}) {
  return (
    <div className="field-grid two">
      {inputs.map(({ key, label, ...constraints }) => (
        <label key={key}>
          {label}
          <input className="mono" type="number" step="any" {...constraints}
            placeholder={'required' in constraints ? undefined : '不限'}
            disabled={busy} value={fields[key]}
            onChange={event => onChange({ ...fields, [key]: event.target.value })} />
        </label>
      ))}
      <label className="check-label">
        <input type="checkbox" disabled={busy} checked={fields.autoFlipSign}
          onChange={event => onChange({ ...fields, autoFlipSign: event.target.checked })} />
        <span>反向显著信号自动翻转符号后复评导入</span>
      </label>
    </div>
  );
}
