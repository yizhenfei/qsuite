import type { GruFeature, GruLoss, GruMiningRunRecord } from '../api/types';
import { statuses } from './taskLabels';

export const features: Record<GruFeature, string> = {
  price_volume_std: '标准价量', ohlcv_basic: '基础行情 OHLCV', none: '仅附加因子',
};
export const losses: Record<GruLoss, string> = { ic_loss: 'IC 损失', mse: '均方误差', huber: 'Huber' };
export const runStates = {
  queued: statuses.queued,
  running: statuses.running,
  completed: statuses.completed,
  stopped: '已停止',
  cancelled: statuses.cancelled,
  failed: statuses.failed,
};
export function runTab(run: Pick<GruMiningRunRecord, 'status'>) {
  return run.status === 'queued' || run.status === 'running' ? run.status : 'ended';
}
