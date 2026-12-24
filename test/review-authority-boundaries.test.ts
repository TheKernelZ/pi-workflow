import assert from 'node:assert/strict';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { Coordinator } from '../src/coordination.ts';
import { Replay } from '../src/replay.ts';
import { initializeGraphCoordination, Workflows, type GraphActionNode, type GraphAgentNode, type State, type Workflow } from '../src/index.ts';
import { coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';
import { node, nodeWhen, until } from './matrix-support.ts';
import { agent, reply, scripted, temp } from './support.ts';

const write: GraphActionNode = { id: 'write', kind: 'action', action: 'private:write', input: 'one', verify: pass };

function setup(t: TestContext, ...flows: Workflow[]) {
  const root = temp(t), config = coordinationAt(root);
  let alias = 'one';
  config.resolve = ({ key }) => {
    if (key !== 'alias') return key;
    if (!alias) throw new Error('synthetic missing alias');
    return alias;
  };
  initializeGraphCoordination(config);
  const ledger = new Coordinator(config), script = scripted();
  const create = () => new Workflows({ ...script, directory: join(root, 'runs'), coordination: config, workflows: flows });
  return { ledger, create, drift: (next = 'two') => { alias = next; } };
}

test('R01 denial of one physical target does not forbid a different target', async t => {
  const effects: unknown[] = [];
  const flow: Workflow = { ...graphFlow([], {}, { write: localAction(ctx => { effects.push(ctx.input); return 'OK'; }, 'one', {
    claims: input => [{ key: String(input), mode: 'write' }]
  }) }), async run(ctx) {
    await ctx.graph({ id: 'graph', version: 1, generation: 1, nodes: [{ ...write, approval: 'one only' }] });
    const next = await ctx.graph({ id: 'graph', version: 1, generation: 2, nodes: [{ ...write, input: 'two' }] });
    await ctx.conclude({ passed: next.passed, output: null });
  } };
  const owner = setup(t, flow).create(), run = await owner.start(flow.name, 'deny one');
  await owner.respond(run.id, node(await run.done, 'write')!.wait!.key, { type: 'reject' });
  const done = await (await owner.resume(run.id)).done;
  assert.equal(node(done, 'write')?.status, 'verified');
  assert.deepEqual(effects, ['two']);
});

for (const window of ['queued', 'grant', 'grant-cleanup-reopen', 'executor', 'resolver-error'] as const) {
  test(`R02 ${window}: stale physical target cannot execute and only an intent-free ticket can be cleaned`, { timeout: 10_000 }, async t => {
    const release = Promise.withResolvers<void>(), entered = Promise.withResolvers<void>();
    const holderRelease = Promise.withResolvers<void>(), holderEntered = Promise.withResolvers<void>();
    let effects = 0, executions = 0, fence: boolean | undefined;
    const raceBranch = window === 'executor' || window === 'grant-cleanup-reopen';
    const flow = graphFlow([{ ...write, approval: 'exact physical target', input: () => 'one' },
      { id: 'island', kind: 'reduce', reduce: () => 'OK', verify: pass },
      ...(raceBranch ? [{ id: 'followup', kind: 'wait' as const, wait: 'input' as const, message: 'unrelated input', verify: pass }] : [])
    ], {}, {
      write: localAction(async ctx => {
        executions++;
        entered.resolve();
        if (window === 'executor') {
          assert.deepEqual(ctx.requiredClaims, [{ key: 'one', mode: 'write' }]);
          await release.promise;
        }
        fence = ctx.authorized();
        if (!fence) throw new Error('stale physical target');
        effects++;
        return 'OK';
      }, 'alias', { approval: true })
    });
    const holder = { ...graphFlow([write], {}, { write: localAction(async () => {
      holderEntered.resolve(); await holderRelease.promise; return 'OK';
    }) }), name: 'hold-one' };
    const rival = { ...graphFlow([write], {}, { write: localAction(() => 'OK') }), name: 'rival-one' };
    const { ledger, create, drift } = setup(t, flow, holder, rival);
    const owner = create();
    t.after(() => { release.resolve(); holderRelease.resolve(); });
    if (window === 'queued') {
      await owner.start(holder.name, 'hold');
      await holderEntered.promise;
    }
    const run = await owner.start(flow.name, 'fence');
    const prepared = node(await run.done, 'write')!;
    const { key, claims } = prepared.action!;
    const read = () => ledger.inspect(key, run.id, claims);
    await owner.respond(run.id, prepared.wait!.key, { type: 'approve' });
    const acquire = Coordinator.prototype.acquire, finish = Coordinator.prototype.finish;
    let grant: number | null | undefined, cleanupCut = 0;
    if (window === 'grant' || window === 'grant-cleanup-reopen' || window === 'resolver-error') Coordinator.prototype.acquire = function (k, ...args) {
      const result = acquire.call(this, k, ...args);
      if (k === key && result.status === 'granted') { grant = result.authorization; drift(window === 'resolver-error' ? '' : 'two'); }
      return result;
    };
    if (window === 'grant-cleanup-reopen') Coordinator.prototype.finish = function (k, ...args) {
      finish.call(this, k, ...args);
      if (k === key && ++cleanupCut === 1) throw new Error('synthetic interruption after ledger release');
    };
    try {
      const active = await owner.resume(run.id);
      if (window === 'queued') {
        await until(async () => read()?.status, status => status === 'queued', 'old durable ticket');
        assert.equal(node(await owner.status(run.id), 'write')?.action?.authorization, undefined);
        drift();
        await until(async () => read(), value => value === undefined, 'old ticket withdrawal', 2500);
      } else if (window === 'executor') {
        await Promise.race([entered.promise, active.done.then(() => assert.fail('executor did not enter'))]);
        drift(); release.resolve();
      }
      let done;
      if (window === 'grant-cleanup-reopen') {
        await assert.rejects(active.done, /synthetic interruption/);
        assert.equal(cleanupCut, 1);
        assert.equal(read()?.status, 'released');
        assert.equal(node(await owner.status(run.id), 'write')?.action?.authorization, undefined);
        done = await (await create().resume(run.id)).done;
      } else done = await active.done;
      assert.equal(node(done, 'island')?.status, 'verified');
      assert.equal(effects, 0);
      if (window === 'executor') {
        assert.deepEqual([executions, fence, read()?.status, done.status], [1, false, 'quarantined', 'waiting']);
        assert.ok(node(done, 'write')?.action?.authorization);
      } else {
        assert.deepEqual([executions, node(done, 'write')?.status, node(done, 'write')?.action?.authorization], [0, 'blocked', undefined]);
        if (window === 'queued') assert.equal(read(), undefined);
        else { assert.ok(grant); assert.equal(read()?.status, 'released'); assert.equal(read()?.authorization, grant); }
        holderRelease.resolve();
        assert.equal((await (await owner.start(rival.name, 'valid old physical slot')).done).status, 'completed');
      }
      if (raceBranch) {
        assert.equal(done.status, 'waiting');
        const next = create();
        await next.respond(run.id, node(done, 'followup')!.wait!.key, { type: 'answer', value: 'OK' });
        const closed = await (await next.resume(run.id)).done;
        assert.equal(node(closed, 'followup')?.status, 'verified');
        assert.equal(node(closed, 'write')?.status, 'blocked');
        assert.equal(effects, 0);
      }
    } finally {
      Coordinator.prototype.acquire = acquire;
      Coordinator.prototype.finish = finish;
      release.resolve(); holderRelease.resolve();
      await owner.close();
    }
  });
}

test('R03 legal empty expansion is ignored only by a selection join', async t => {
  let effects = 0;
  const flow = graphFlow([
    { id: 'source', kind: 'reduce', reduce: () => [], verify: Array.isArray },
    { id: 'item', kind: 'reduce', needs: ['source'], expand: { from: 'source', max: 2 }, reduce: () => 'OK', verify: pass },
    { ...write, needs: ['item'], id: 'hard' },
    { ...write, selectedNeeds: { nodes: ['item'], allowEmpty: true }, id: 'selected' }
  ], {}, { write: localAction(() => { effects++; return 'OK'; }) });
  const owner = setup(t, flow).create();
  const result = await (await owner.start(flow.name, 'empty')).done;
  assert.deepEqual(['item', 'hard', 'selected'].map(id => node(result, id)?.status), ['not_selected', 'blocked', 'verified']);
  assert.equal(effects, 1);
});


for (const scenario of ['approve', 'deny-identical', 'deny-changed-input-extra-lock', 'deny-different-target'] as const) {
  test(`N01 same-graph scoped response: ${scenario}`, { timeout: 12000 }, async t => {
    const writes: string[] = [], changed = scenario === 'deny-changed-input-extra-lock', other = scenario === 'deny-different-target';
    const flow = graphFlow([{ ...write, id: 'A', approval: 'Publish once' },
      { id: 'gate', kind: 'wait', wait: 'input', message: 'Independent input', verify: pass },
      { ...write, id: 'B', needs: ['gate'], input: other ? 'two' : changed ? 'one:new-payload' : 'one',
        ...(changed ? { claims: [{ key: 'three', mode: 'read' }] } : {}) }
    ], {}, { write: localAction(ctx => { writes.push(ctx.node); return 'OK'; }, 'one', {
      claims: input => [{ key: String(input).split(':')[0], mode: 'write' }]
    }) });
    const { create, ledger } = setup(t, flow), engine = create();
    const run = await engine.start(flow.name, 'same graph scoped denial');
    const initial = await run.done;
    const approved = scenario === 'approve';
    await engine.respond(run.id, node(initial, 'A')!.wait!.key, { type: approved ? 'approve' : 'reject' });
    const afterA = await (await engine.resume(run.id)).done;
    assert.equal(node(afterA, 'A')?.reason, approved ? undefined : 'rejected');
    assert.equal(afterA.status, 'waiting');
    await engine.respond(run.id, node(afterA, 'gate')!.wait!.key, { type: 'answer', value: 'OK' });
    const done = await (await engine.resume(run.id)).done;
    const prior = node(done, 'A')!, b = node(done, 'B')!, held = b.action!;
    assert.equal(held.approvalScope === prior.action!.approvalScope, !other);
    assert.deepEqual(writes, approved ? ['A', 'B'] : other ? ['B'] : []);
    if (!approved && !other) {
      assert.equal(b.reason, 'previous_rejection');
      assert.equal(held.authorization, undefined);
      assert.equal(ledger.inspect(held.key, run.id, held.claims), undefined);
      assert.ok(!done.graphEvents!.some(event => event.type === 'intent_committed' && event.node === 'B'));
    }
  });
}

for (const window of ['queued', 'grant'] as const) {
  test(`N01 recorded scoped rejection retires an intent-free ${window} ticket`, { timeout: 12000 }, async t => {
    const writes: string[] = [];
    const holderEntered = Promise.withResolvers<void>(), holderRelease = Promise.withResolvers<void>();
    const holder = { ...graphFlow([write], {}, { write: localAction(async () => {
      holderEntered.resolve(); await holderRelease.promise; return 'OK';
    }) }), name: 'n01-hold-one' };
    const flow = graphFlow([{ ...write, id: 'A', approval: 'Cancel this physical target' },
      { id: 'gate', kind: 'wait', wait: 'input', message: 'Independent input', verify: pass },
      { ...write, id: 'B', needs: ['gate'] }
    ], {}, { write: localAction(ctx => { writes.push(ctx.node); return 'OK'; }) });
    const { create, ledger } = setup(t, flow, holder), engine = create();
    let denied: Promise<State> | undefined;
    let ticket: { key: string; authorization: number | null } | undefined;
    let interruptedForResponse = false;
    try {
      if (window === 'queued') { await engine.start(holder.name, 'occupy one'); await holderEntered.promise; }
      const run = await engine.start(flow.name, 'race response against B');
      const first = await run.done;
      const aKey = node(first, 'A')!.wait!.key;
      await engine.respond(run.id, node(first, 'gate')!.wait!.key, { type: 'answer', value: 'OK' });
      if (window === 'grant') {
        const acquire = Coordinator.prototype.acquire, change = Replay.prototype.change;
        t.mock.method(Coordinator.prototype, 'acquire', function (this: Coordinator, ...args: Parameters<typeof acquire>) {
          const entry = acquire.apply(this, args);
          if (args[1] === run.id && entry.status === 'granted' && !ticket) {
            ticket = { key: args[0], authorization: entry.authorization };
            denied = engine.respond(run.id, aKey, { type: 'reject' });
          }
          return entry;
        });
        // Hold only the real scheduler commit immediately following the real grant until respond has recorded the refusal.
        t.mock.method(Replay.prototype, 'change', async function (this: Replay, work: Parameters<typeof change>[0]) {
          if (denied && !interruptedForResponse) { interruptedForResponse = true; await denied; }
          return change.call(this, work);
        });
      }
      const live = await engine.resume(run.id);
      if (window === 'queued') {
        const b = node(await nodeWhen(engine, live, 'B', 'queued'), 'B')!.action!;
        assert.equal(ledger.inspect(b.key, run.id, b.claims)?.status, 'queued');
        assert.equal(b.authorization, undefined);
        ticket = { key: b.key, authorization: null };
        await engine.respond(run.id, aKey, { type: 'reject' });
        holderRelease.resolve();
      } else {
        await until(() => interruptedForResponse, Boolean, 'real grant before candidate commit');
        await denied;
      }
      const parked = await live.done;
      assert.equal(parked.status, 'waiting');
      assert.equal(node(parked, 'A')?.wait?.activated, undefined);
      const closed = await (await engine.resume(run.id)).done;
      assert.equal(closed.status, 'blocked');
      const b = node(closed, 'B')!, actual = ledger.inspect(b.action!.key, run.id, b.action!.claims);
      assert.equal(node(closed, 'A')?.reason, 'rejected');
      assert.equal(b.reason, 'previous_rejection');
      assert.equal(b.action!.key, ticket?.key);
      assert.equal(b.action!.authorization, undefined);
      assert.deepEqual(writes, []);
      assert.equal(closed.graphEvents!.some(e => e.node === 'B' && e.type === 'intent_committed'), false);
      if (window === 'queued') assert.equal(actual, undefined);
      else assert.deepEqual([actual?.status, actual?.authorization], ['released', ticket?.authorization]);
      t.diagnostic(JSON.stringify({ run: run.id, window, key: b.action!.key, ticket: actual?.status ?? 'withdrawn', writes }));
    } finally { holderRelease.resolve(); await engine.close(); }
  });
}

for (const mutate of [false, true]) {
  test(`N02 live approval freezes original prompt and nested view: mutate=${mutate}`, { timeout: 12000 }, async t => {
    const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const allowed = ['allowed'], fromSource = ['safe'], role = { ...agent };
    const task: GraphAgentNode = { id: 'inspect', kind: 'agent', agent: role, prompt: 'N02 original task',
      needs: ['source'], view: { input: allowed, results: { source: fromSource } }, verify: pass };
    const content: string[] = [];
    const script = scripted(ctx => { content.push(JSON.stringify(ctx.messages)); return reply('OK'); });
    const flow = graphFlow([write, { id: 'source', kind: 'reduce', reduce: () => ({ safe: 'safe-result', secret: 'new-result' }),
      verify: () => true }, task], { input: { allowed: 'safe-input', private: 'new-input' } }, {
      write: localAction(async () => { entered.resolve(); await release.promise; return 'OK'; })
    });
    const root = temp(t), coordination = coordinationAt(root);
    initializeGraphCoordination(coordination);
    const engine = new Workflows({ ...script, coordination, directory: join(root, 'runs'), workflows: [flow], graphApproval: 'every-agent-and-action' });
    try {
      const run = await engine.start(flow.name, 'old approval');
      const before = await run.done, pending = node(before, 'inspect')!;
      await engine.respond(run.id, node(before, 'write')!.wait!.key, { type: 'approve' });
      const live = await engine.resume(run.id);
      await Promise.race([entered.promise, live.done.then(() => assert.fail('slow Action did not enter'))]);
      if (mutate) {
        task.prompt = 'N02 changed task'; allowed.push('private'); fromSource.push('secret');
        role.instructions = 'N02 changed role';
        task.verify = () => false;
      }
      await engine.respond(run.id, pending.wait!.key, { type: 'approve' });
      assert.equal((await engine.resume(run.id)).done, live.done);
      await nodeWhen(engine, live, 'inspect', 'verified');
      release.resolve();
      const done = await live.done, finished = node(done, 'inspect')!;
      assert.equal(done.status, 'completed');
      assert.deepEqual([finished.wait!.key, finished.inputHash], [pending.wait!.key, pending.inputHash]);
      assert.equal(script.faux.state.callCount, 1);
      assert.equal(content.length, 1);
      for (const sample of ['N02 original task', 'safe-input', 'safe-result']) assert.ok(content[0].includes(sample), sample);
      assert.doesNotMatch(content[0], /changed task|changed role|new-input|new-result/);
    } finally { release.resolve(); await engine.close(); }
  });
}
