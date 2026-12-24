import assert from 'node:assert/strict';
import { join } from 'node:path';
import type { TestContext } from 'node:test';
import { OfflineTarget } from '../examples/offline/support.ts';
import { initializeGraphCoordination, Workflows, type State, type Workflow } from '../src/index.ts';
import { node } from './matrix-support.ts';
import { scripted, temp } from './support.ts';

export const pair = { a: 100, b: 95, samplesA: 1000, samplesB: 1000, direction: 'lower' as const, noise: 1, minimum: 2,
  loadA: 'load', loadB: 'load', fingerprintA: 'slot', fingerprintB: 'slot', correct: true, restored: true, errors: 0 };
export function businessFixture(t: TestContext) {
  const root = temp(t), sink = new OfflineTarget(join(root, 'fake.sqlite'));
  t.after(() => sink.close());
  const keys = 'diff-review cpu-checkout commit push image source-checkout repro-checkout upstream official implementation-plan test-plan implementation performance-review physical-slot experiment history envoy frontend prefill-read decode-read expert diagnosis-review diagnosis-case diagnosis-probe'.split(' ');
  const coordination = { directory: root, domain: 'round-two-offline', version: 1,
    resources: Object.fromEntries(keys.map(key => [key, {}])), resolve: ({ key }: { key: string }) => key };
  initializeGraphCoordination(coordination);
  const engine = (flow: Workflow, script = scripted()) => new Workflows({ ...script, directory: join(root, 'runs'), coordination, workflows: [flow] });
  const calls = (target: string) => sink.activity().filter(row => row.phase === 'execute' && row.target === target).length;
  return { sink, engine, calls };
}

export async function approve(engine: Workflows, state: State, id: string) {
  const action = state.actions?.find(action => action.id === id);
  const wait = state.format === 'graph-v1' ? node(state, id)?.wait : state.waits?.find(wait => wait.actionKey === action?.key);
  assert.ok(wait && wait.kind === 'approval' && !wait.response, `distinct approval: ${id}`);
  await engine.respond(state.id, wait.key, { type: 'approve' });
  return (await engine.resume(state.id)).done;
}
