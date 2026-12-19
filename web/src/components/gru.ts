import type { GruFeature, GruLoss, GruMiningRunRecord, ServiceStatus } from '../api/types';

export const features: Record<GruFeature, string> = {
  price_volume_std: '标准价量', ohlcv_basic: '基础行情 OHLCV', none: '仅附加因子',
};
export const losses: Record<GruLoss, string> = { ic_loss: 'IC 损失', mse: '均方误差', huber: 'Huber' };
export const runStates = {
  queued: '排队中', running: '进行中', completed: '已完成', stopped: '已停止', cancelled: '已取消', failed: '失败',
};
export function runTab(run: GruMiningRunRecord) {
  return run.status === 'queued' || run.status === 'running' ? run.status : 'ended';
}
export function initialGruTab(run: GruMiningRunRecord, status?: ServiceStatus) {
  if (run.status !== 'queued') return runTab(run);
  const slotsFull = status !== undefined && status.running_jobs >= status.max_concurrent_jobs;
  return slotsFull ? 'queued' : 'running';
}
