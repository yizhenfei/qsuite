import type { CombineDiff, CombineFactorRef } from '../api/types';

function preview(label: string, factors: CombineFactorRef[]) {
  return <span>{label} {factors.length} 项 {factors.slice(0, 5).map(({ id }) => '#' + id).join('、')}
    {factors.length > 5 && '…'}</span>;
}

function display(value: string) {
  return value === '不预处理' ? '不处理（原始值）' : value === '抗噪回归' ? '抗噪回归 (Huber)' : value;
}

export default function CombineDiffCard({ diff }: { diff: CombineDiff }) {
  return <section className="surface factor-card combine-diff">
    <div className="toolbar">
      <strong>结构化派生变更对比（相对 #{diff.base_factor_id} {diff.base_factor_name}）</strong>
      <span className="muted">特征 {diff.base_feature_count} → {diff.current_feature_count} 项</span>
    </div>
    <div className="toolbar-actions">
      {diff.removed_factors.length || diff.added_factors.length
        ? <>
            {diff.removed_factors.length > 0 && preview('剔除', diff.removed_factors)}
            {diff.added_factors.length > 0 && preview('新增并入', diff.added_factors)}
          </>
        : '与来源模型特征集完全一致'}
    </div>
    <p className="muted">{diff.param_changes.map(({ field, label, before, after }) =>
      `${field === 'label_horizon' ? '预测收益周期（交易日）' : label} ${display(before)} → ${display(after)}`
    ).join('，') || '所有窗口与树模型超参保持不变'}</p>
  </section>;
}
