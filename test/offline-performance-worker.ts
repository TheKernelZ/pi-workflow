import assert from 'node:assert/strict';
import { join } from 'node:path';
import { Workflows, type GraphActionBinding, type State } from '../src/index.ts';
import { offlinePerformance, type PerformanceFixture } from '../examples/offline/performance.ts';
import { OfflineTarget } from '../examples/offline/support.ts';
import { scripted } from './support.ts';

export const performanceBox = (root: string) => ({ directory: root, domain: 'offline-px-boundary', version: 1,
  resources: { 'physical-slot': {}, 'performance-review': {}, experiment: {} }, resolve: ({ key }: { key: string }) => key });
const testPair = { a: 100, b: 95, samplesA: 1000, samplesB: 1000, direction: 'lower' as const, noise: 1, minimum: 2,
  loadA: 'same', loadB: 'same', fingerprintA: 'slot', fingerprintB: 'slot', correct: true, restored: true, errors: 0 };
export const performanceFixture: PerformanceFixture = { parent: 'parent', candidate: 'trial', approve: true, upstream: true,
  kernelReady: true, recoverablePair: true, finalReview: 'approve', pair: testPair };
export const waitKey = (state: State, id: string) => state.graphs![0].nodes.find(n => n.id === id)!.wait!.key;
if (import.meta.main) {
  const [root, mode, argument] = process.argv.slice(2);
  const target = new OfflineTarget(join(root, 'external.sqlite'));
  const emit = (type: string, data: object = {}) => process.send?.({ type, ...data });
  if (mode === 'restore') {
    const binding = JSON.parse(argument) as GraphActionBinding;
    assert.equal(target.restoreInterruptedPair(binding, performanceFixture.candidate), true);
    emit('witness', { key: binding.key });
  } else {
    const flow = offlinePerformance(performanceFixture, target, mode === 'hold-A' ? { async afterBaseline(ctx) {
      const { key, runId, position, generation, node, attempt, inputHash, authorization, targetHash } = ctx;
      const binding = { key, runId, position, generation, node, attempt, inputHash, authorization, targetHash };
      emit('in-A', { binding });
      await new Promise<void>(resolve => process.once('message', () => resolve()));
    } } : {});
    const w = new Workflows({ ...scripted(), directory: join(root, 'original'), workflows: [flow], coordination: performanceBox(root) });
    if (mode === 'resume-A') {
      const done = await (await w.resume(argument)).done;
      emit('done', { id: done.id, status: done.status });
    } else if (mode === 'resume-promotion') {
      const before = await w.status(argument), key = waitKey(before, 'P12');
      emit('reopen', { id: before.id, key });
      await w.respond(argument, key, { type: 'approve' });
      const done = await (await w.resume(argument)).done;
      emit('done', { id: done.id, status: done.status });
    } else {
      const run = await w.start(flow.name, 'fixed simulated pair'); emit('run', { id: run.id });
      await w.respond(run.id, waitKey(await run.done, 'P09'), { type: 'approve' });
      const after = await (await w.resume(run.id)).done;
      if (mode === 'hold-promotion') emit('promotion-wait', { id: run.id, key: waitKey(after, 'P12') });
    }
  }
  target.close(); process.disconnect?.();
}
