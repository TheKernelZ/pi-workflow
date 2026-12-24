import assert from 'node:assert/strict';
import { once } from 'node:events';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { Workflows, type State, type Workflow } from '../src/index.ts';
import { Coordinator } from '../src/coordination.ts';
import { OfflineTarget, object, offlineOwnership } from '../examples/offline/support.ts';
import { nodeWhen } from './matrix-support.ts';
import { routeCoordination } from './offline-ownership-worker.ts';
import { scripted } from './support.ts';

const [root, mode, caller, domain] = process.argv.slice(2);
assert.ok(domain === 'DX' || domain === 'FX' || domain === 'PX');
const db = new DatabaseSync(join(root, 'routes.sqlite'), { timeout: 500 });
const routes = offlineOwnership(db), sink = new OfflineTarget(join(root, 'dispatch.sqlite'));
const cfg = routeCoordination(root), coordination = new Coordinator(cfg);
const note = (type: string, value: object) => process.send?.({ type, ...value });
const route = routes.assign(domain, caller);
const saved = routes.inspect(domain, caller)!;
note('route', saved);
if (mode === 'before-dispatch') await once(process, 'message');
const graph = route.engine === 'graph-v1';
const common = { name: 'routed', version: 1, uses: { actions: ['private:dispatch' as const] } };
const claims = [{ key: 'dispatch', mode: 'write' as const }];
const workflow: Workflow = graph ? { ...common, graphFormat: 1,
  resources: { actions: { dispatch: sink.action('dispatch', () => ({ applied: true, caller, owner: route.run }), { approval: true,
    async beforeEffect(ctx) {
      if (mode !== 'interrupt') return;
      sink.stage('dispatch', ctx, 'entered');
      note('intent', { id: ctx.runId, key: ctx.key });
      await once(process, 'message');
    }
  }) } },
  async run(ctx) {
    const result = await ctx.graph({ id: 'route', version: 1, generation: 1, nodes: [{ id: 'dispatch', kind: 'action', action: 'private:dispatch',
      input: caller, approval: 'Approve simulated dispatch', verify: v => object(v).owner === route.run }] });
    await ctx.conclude({ passed: result.passed, output: result.nodes[0].output ?? null });
  }
} : { ...common, resources: { actions: { dispatch: {
  version: 1, requiresApproval: true,
  async execute({ key, runId }) {
    // Existing legacy journal still owns the call; the *offline* host bridge shares the same physical-slot fence.
    const entry = coordination.acquire(key, runId, claims);
    if (entry.status !== 'granted' || entry.authorization === null) {
      if (entry.status === 'queued') coordination.withdraw(key, runId, claims);
      return { applied: false };
    }
    db.prepare('INSERT INTO legacy_writes VALUES (?,?)').run(caller, key);
    coordination.finish(key, runId, claims, entry.authorization, true);
    return { applied: true };
  },
  async reconcile({ key }) {
    if (db.prepare('SELECT 1 FROM legacy_writes WHERE caller=? AND key=?').get(caller, key)) return { status: 'completed', output: { applied: true } };
    return { status: 'unknown' };
  }
} } }, async run(ctx) {
  const effect = await ctx.action({ id: 'dispatch', action: 'private:dispatch', input: caller, approval: { message: 'Approve simulated dispatch' } });
  await ctx.conclude({ passed: object(effect.output).applied === true, output: effect.output });
} };
const w = new Workflows({ ...scripted(), directory: join(root, 'owner-' + route.run), coordination: cfg, workflows: [workflow] });
const noteDone = (state: State) => note('done', { id: state.id, status: state.status, format: state.format ?? 'legacy' });
if (mode === 'resume') {
  assert.ok(saved.intent && saved.workflow);
  const before = await w.status(saved.workflow);
  if (before.status === 'waiting') {
    const wait = before.graphs?.[0].nodes[0].wait ?? before.waits?.[0]; assert.ok(wait);
    note('wait', { id: before.id, key: wait.key });
    await w.respond(before.id, wait.key, { type: 'approve' });
  }
  noteDone(await (await w.resume(saved.workflow)).done);
} else if (routes.claimDispatch(domain, caller, graph ? 'graph-v1' : 'legacy', route.run)) {
  const run = await w.start(workflow.name, 'owned offline dispatch');
  routes.bindDispatch(route.run, run.id);
  const approval = await run.done, wait = approval.graphs?.[0].nodes[0].wait ?? approval.waits?.[0]; assert.ok(wait);
  note('wait', { id: run.id, key: wait.key });
  if (mode !== 'pending') {
    await w.respond(run.id, wait.key, { type: 'approve' });
    const active = await w.resume(run.id);
    if (mode === 'contender') {
      const state = await nodeWhen(w, active, 'dispatch', 'queued');
      const node = state.graphs![0].nodes[0];
      note('queued', { id: state.id, key: node.action!.key, status: node.status });
      await w.pause(state.id);
    } else noteDone(await active.done);
  }
}
sink.close(); db.close(); process.disconnect?.();
