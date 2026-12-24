import assert from 'node:assert/strict';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { initializeGraphCoordination, Workflows, type GraphActionNode, type GraphCoordination, type State, type Workflow } from '../src/index.ts';
import { coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';
import { node, nodeWhen, until } from './matrix-support.ts';
import { scripted, temp } from './support.ts';

const write: GraphActionNode = { id: 'write', kind: 'action', action: 'private:write', input: 'same', verify: pass };
function setup(t: TestContext, flow: Workflow, resolve?: GraphCoordination['resolve']) {
  const root = temp(t), coordination = coordinationAt(root);
  if (resolve) coordination.resolve = resolve;
  initializeGraphCoordination(coordination);
  return () => new Workflows({ ...scripted(), directory: join(root, 'runs'), coordination, workflows: [flow] });
}

for (const extra of [false, true]) test(`R01 rejected optional approval, next generation ${extra ? 'extra read' : 'unchanged control'}`,
  { timeout: 12_000 }, async t => {
    let writes = 0;
    const flow: Workflow = { ...graphFlow([], {}, { write: localAction(() => { writes++; return 'OK'; }) }), async run(ctx) {
      await ctx.graph({ id: 'g', version: 1, generation: 1, nodes: [{ ...write, approval: 'optional' }] });
      const last = await ctx.graph({ id: 'g', version: 1, generation: 2, nodes: [extra ?
        { ...write, claims: [{ key: 'three', mode: 'read' }] } : write] });
      await ctx.conclude({ passed: last.passed, output: null });
    } };
    const owner = setup(t, flow)();
    const run = await owner.start(flow.name, 'deny');
    const first = await run.done;
    assert.equal(first.status, 'waiting');
    assert.equal(writes, 0);
    await owner.respond(run.id, node(first, 'write')!.wait!.key, { type: 'reject' });
    const state = await (await owner.resume(run.id)).done;
    assert.equal(state.graphs!.length, 2);
    assert.equal(state.graphs![0].nodes[0].wait?.response?.type, 'reject');
    const next = node(state, 'write')!;
    t.diagnostic(JSON.stringify({ extra, writes, next: next.status, reason: next.reason, claims: next.action?.claims }));
    assert.deepEqual({ writes, next: next.status }, { writes: 0, next: 'blocked' });
  });

for (const drift of [false, true]) test(`R02 live approval alias ${drift ? 'one to two' : 'stable control'}`,
  { timeout: 15_000 }, async t => {
    const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    let alias = 'one', held = false, executions = 0, overlap = 0;
    const slow = localAction(async () => {
      held = true; entered.resolve();
      try { await release.promise; return 'OK'; } finally { held = false; }
    }, 'two');
    const action = localAction(ctx => {
      if (!ctx.authorized()) throw new Error('stale fence');
      executions++;
      if (held && alias === 'two') overlap++;
      return 'OK';
    }, 'alias', { approval: true });
    const flow = graphFlow([{ ...write, id: 'slow', action: 'private:slow' }, { ...write, approval: 'one only' }], {}, { slow, write: action });
    const owner = setup(t, flow, c => c.key === 'alias' ? alias : c.key)();
    const run = await owner.start(flow.name, 'active resume');
    let finished = false;
    const settled = run.done.then(state => ({ state }), (error: unknown) => ({ error })).finally(() => { finished = true; });
    function rejection(error: unknown) {
      if (!drift || error instanceof assert.AssertionError || !(error instanceof Error) || !/target|claim|resource|alias|drift|approval/i.test(error.message)) throw error;
      return error.message;
    }
    let refusal = '', observed = '';
    try {
      await Promise.race([entered.promise, settled.then(() => assert.fail('slow branch never entered'))]);
      const waiting = await nodeWhen(owner, run, 'write', 'awaiting_response');
      const pending = node(waiting, 'write')!;
      assert.deepEqual(pending.action?.claims, [{ key: 'one', mode: 'write' }]);
      assert.deepEqual(node(waiting, 'slow')?.action?.claims, [{ key: 'two', mode: 'write' }]);
      assert.equal(node(waiting, 'slow')?.status, 'running');
      assert.ok(held);
      if (drift) alias = 'two';
      try {
        const saved = await owner.respond(run.id, pending.wait!.key, { type: 'approve' });
        assert.equal(node(saved, 'write')?.wait?.response?.type, 'approve');
        assert.equal((await owner.resume(run.id)).done, run.done);
      } catch (error) {
        refusal = rejection(error);
      }
      if (!refusal) {
        // A sleeping scheduler, a stale wait and a queued old grant are NOT evidence of refusal.
        const state = await until(() => owner.status(run.id), state => {
          const n = node(state, 'write')!;
          return finished || ['blocked', 'verified', 'cancelled'].includes(n.status) ||
            (n.status === 'awaiting_response' && !!n.wait && n.wait.key !== pending.wait!.key && !n.wait.response);
        }, 'explicit denial, renewed approval or completed action');
        const outcome = finished ? await settled : { state };
        if ('error' in outcome) refusal = rejection(outcome.error);
        else {
          const current = node(outcome.state, 'write')!;
          if (current.status === 'awaiting_response') assert.notEqual(current.wait?.key, pending.wait!.key);
          observed = current.status;
        }
      }
    } finally {
      release.resolve();
      const result = await settled;
      if ('error' in result) refusal = rejection(result.error);
      t.diagnostic(JSON.stringify({ alias, executions, overlap, observed, refusal }));
      await owner.close();
    }
    assert.deepEqual({ executions, overlap }, { executions: drift ? 0 : 1, overlap: 0 });
    if (drift) assert.ok(refusal || ['blocked', 'cancelled', 'awaiting_response'].includes(observed));
    else assert.equal(observed, 'verified');
  });

for (const route of ['needs control', 'needs', 'selectedNeeds.allowEmpty']) test(`R03 same-source expansion ${route}`,
  { timeout: 12_000 }, async t => {
    const valid = route === 'needs control';
    let writes = 0;
    const flow = graphFlow([
      { id: 'source', kind: 'reduce', reduce: () => ['a', 'b'], verify: Array.isArray },
      { id: 'up', kind: 'reduce', needs: ['source'], expand: { from: 'source', max: valid ? 2 : 1 }, reduce: () => 'OK', verify: pass },
      { ...write, expand: { from: 'source', max: 2 }, ...(route.startsWith('selected') ?
        { needs: ['source'], selectedNeeds: { nodes: ['up'], allowEmpty: true } } : { needs: ['source', 'up'] }) }
    ], {}, { write: localAction(() => { writes++; return 'OK'; }) });
    const create = setup(t, flow), owner = create(), run = await owner.start(flow.name, 'expand');
    async function result(engine: Workflows, done: Promise<State>) {
      let error = '';
      const state = await done.catch(e => {
        if (!(e instanceof Error) || e.message !== 'Unreachable graph dependencies') throw e;
        error = e.message;
        return engine.status(run.id);
      });
      const graph = state.graphs![0];
      assert.deepEqual(graph.manifests.write.keys, ['a', 'b']);
      if (!valid) assert.equal(node(state, 'up')?.status, 'blocked');
      return { error, status: state.status, writes, down: graph.nodes.filter(n => n.id === 'write').map(n => n.status) };
    }
    const first = await result(owner, run.done);
    const reopened = create();
    const again = await result(reopened, (await reopened.resume(run.id)).done);
    const expected = { error: '', status: valid ? 'completed' : 'blocked', writes: valid ? 2 : 0,
      down: valid ? ['verified', 'verified'] : ['blocked', 'blocked'] };
    t.diagnostic(JSON.stringify({ first, again }));
    assert.deepEqual([first, again], [expected, expected]);
  });
