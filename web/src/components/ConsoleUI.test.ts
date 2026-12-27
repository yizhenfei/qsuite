import assert from 'node:assert/strict';
import test from 'node:test';
import { createServer } from 'vite';

test('console dictionary maps external reclaim action and reason without raw keys', async (context) => {
  const vite = await createServer({
    root: new URL('../..', import.meta.url).pathname,
    configFile: false,
    server: { middlewareMode: true, hmr: false, watch: null, ws: false },
    optimizeDeps: { noDiscovery: true },
    esbuild: { jsx: 'automatic' },
  });
  context.after(() => vite.close());
  const { label, reasons } = await vite.ssrLoadModule('/src/components/ConsoleUI.tsx');
  assert.equal(reasons.external_reclaim, '云端抢占或外部释放');
  assert.equal(label('external_reclaim'), '云端抢占或外部释放');
  assert.equal(label('reclaimed'), '外部回收');
  assert.notEqual(label('reclaimed'), 'reclaimed');
  assert.notEqual(label('external_reclaim'), 'external_reclaim');
});
