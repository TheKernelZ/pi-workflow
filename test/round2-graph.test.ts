import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import test, { type TestContext } from 'node:test';
import { Coordinator } from '../src/coordination.ts';
import { clearGraphIsolation, initializeGraphCoordination, Workflows, type GraphActionNode, type GraphAgentNode, type Workflow } from '../src/index.ts';
import { coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';
import { coordinatedRows } from './graph-process.ts';
import { node, nodeWhen, until } from './matrix-support.ts';
import { unknownFixture } from './round2-unknown-worker.ts';
import { agent, reply, scripted, temp } from './support.ts';

const write: GraphActionNode = { id: 'A', kind: 'action', action: 'private:write', input: 'fixture', verify: pass };
const model: GraphAgentNode = { id: 'B', kind: 'agent', agent, prompt: 'local model', verify: pass };
function setup(t: TestContext, options: ReturnType<typeof scripted>, ...workflows: Workflow[]) {
  const root = temp(t), coordination = coordinationAt(root);
  initializeGraphCoordination(coordination);
  const engine = new Workflows({ ...options, directory: join(root, 'runs'), workflows, coordination });
  return { engine, coordination, ledger: new Coordinator(coordination) };
}

test('N05 real death after unknown commits, original ticket quarantines under retained drift', { timeout: 20000 }, async t => {
  const root = temp(t), path = fileURLToPath(new URL('round2-unknown-worker.ts', import.meta.url));
  const death = spawnSync(process.execPath, [path, root], { cwd: root, encoding: 'utf8', timeout: 9000 });
  assert.ifError(death.error);
  assert.equal(death.signal, 'SIGKILL', death.stderr);
  const cut = JSON.parse(death.stdout);
  const alias = { current: 'two' }, { coordination, rival, create } = unknownFixture(root, alias), owner = create();
  const before = await owner.status(cut.owner), a = node(before, 'write')!.action!;
  assert.equal(a.unknown, true);
  assert.equal(a.receipt, undefined);
  assert.deepEqual([a.key, a.authorization, a.claims], [cut.key, cut.authorization, cut.claims]);
  const [grant] = coordinatedRows(root, cut.owner);
  assert.deepEqual([grant.key, grant.status, grant.authorization], [cut.key, 'granted', cut.authorization]);
  const log = () => readFileSync(join(root, 'calls.log'), 'utf8').trim().split('\n');
  let competition;
  try {
    const inspect = Coordinator.prototype.inspect;
    const inconsistent = t.mock.method(Coordinator.prototype, 'inspect', function (this: Coordinator, ...args: Parameters<typeof inspect>) {
      const row = inspect.apply(this, args);
      return args[0] === cut.key && row ? { ...row, authorization: cut.authorization + 1 } : row;
    });
    try {
      await assert.rejects((await owner.resume(cut.owner)).done, /ledger disagrees with intent/);
      assert.deepEqual(coordinatedRows(root, cut.owner), [grant]);
      assert.deepEqual(log(), ['entered', 'refused']);
    } finally { inconsistent.mock.restore(); }
    const first = await (await owner.resume(cut.owner)).done;
    const after = await (await create().resume(cut.owner)).done;
    assert.equal(alias.current, 'two');
    assert.equal(after.status, 'blocked');
    assert.deepEqual(after, first);
    assert.equal(node(after, 'write')!.action!.disposition, 'quarantined');
    assert.deepEqual(coordinatedRows(root, cut.owner), [{ ...grant, status: 'quarantined' }]);
    assert.deepEqual(log(), ['entered', 'refused']);
    competition = await owner.start(rival.name, 'original physical resource');
    await until(() => coordinatedRows(root, competition!.id), rows => rows[0]?.status === 'queued', 'original slot blocked');
    assert.deepEqual(log(), ['entered', 'refused']);
    const proof = { key: a.key, owner: cut.owner, claims: a.claims, authorization: a.authorization!, proof: 'verified local restoration' };
    assert.throws(() => clearGraphIsolation(coordination, { ...proof, proof: 'untrusted' }), /trusted isolation clearance/);
    assert.throws(() => clearGraphIsolation(coordination, { ...proof, authorization: proof.authorization + 1 }), /Stale graph clearance/);
    assert.deepEqual(log(), ['entered', 'refused']);
    clearGraphIsolation(coordination, proof);
    assert.equal((await competition.done).status, 'completed');
    assert.deepEqual(log(), ['entered', 'refused', 'rival entered']);
    assert.deepEqual(await (await owner.resume(cut.owner)).done, after);
    t.diagnostic(JSON.stringify({ cut, signal: death.signal, run: after.id, originalAllocation: grant.authorization,
      competitor: competition.id, effects: log(), final: after.status }));
  } finally { await owner.close(); }
});

for (const agentFirst of [true, false]) {
  test(`N08 total=1 mixed readiness in both directions: agentFirst=${agentFirst}`, { timeout: 12000 }, async t => {
    const order: string[] = [];
    const flow = graphFlow(agentFirst ? [model, write] : [write, model], { limits: { total: 1 } }, {
      write: localAction(() => { order.push('A'); return 'OK'; })
    });
    const { engine } = setup(t, scripted(() => { order.push('B'); return reply('OK'); }), flow);
    const done = await (await engine.start(flow.name, 'mixed schedule')).done;
    const expected = agentFirst ? ['B', 'A'] : ['A', 'B'];
    assert.equal(done.status, 'completed');
    for (const type of ['ready', 'running']) assert.deepEqual(done.graphEvents!.filter(e => e.type === type).map(e => e.node), expected);
    assert.deepEqual(order, expected);
  });
}

test('N08 a resource-conflicted first Action cannot block a later independent Agent', { timeout: 12000 }, async t => {
  const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
  const holder = { ...graphFlow([write], {}, { write: localAction(async () => {
    entered.resolve(); await release.promise; return 'OK';
  }) }), name: 'n08-holder' };
  const flow = graphFlow([write, model], { limits: { total: 1 } }, { write: localAction(() => 'OK') });
  const script = scripted(reply('OK'));
  const { engine, ledger } = setup(t, script, holder, flow);
  try {
    const hold = await engine.start(holder.name, 'conflicting original slot');
    await entered.promise;
    const run = await engine.start(flow.name, 'independent work before resource');
    const observed = await nodeWhen(engine, run, 'B', 'verified');
    const a = node(observed, 'A')!;
    assert.equal(ledger.inspect(a.action!.key, run.id, a.action!.claims)?.status, 'queued');
    assert.equal(script.faux.state.callCount, 1);
    assert.equal(a.action!.authorization, undefined);
    release.resolve(); await hold.done;
    const done = await run.done;
    assert.deepEqual(done.graphEvents!.filter(e => e.type === 'running').map(e => e.node), ['B', 'A']);
    assert.equal(done.status, 'completed');
  } finally { release.resolve(); await engine.close(); }
});

for (const reason of ['resource_wait', 'total_budget', 'action_budget'] as const) {
  test(`N09 public ${reason} matches acquisition evidence and repeated waits do not emit events`, { timeout: 12000 }, async t => {
    const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const competing = reason === 'resource_wait';
    const input = 'PRIVATE_QUEUE_INPUT';
    const flow = graphFlow([write, { ...write, id: 'later', action: 'private:later', input }],
      { limits: { total: reason === 'total_budget' ? 1 : 2, action: reason === 'action_budget' ? 1 : 2 } }, {
        write: localAction(async () => { entered.resolve(); await release.promise; return 'OK'; }),
        later: localAction(() => 'OK', competing ? 'one' : 'two')
      });
    const { engine, ledger } = setup(t, scripted(), flow);
    const run = await engine.start(flow.name, 'observe queue and budget separately');
    try {
      await entered.promise;
      const saved = await nodeWhen(engine, run, 'later', 'queued'), later = node(saved, 'later')!.action!;
      assert.equal(ledger.inspect(later.key, run.id, later.claims)?.status, competing ? 'queued' : undefined);
      assert.equal(node(saved, 'later')!.queueReason, reason);
      const observe = async () => (await engine.observeGraph(run.id))!;
      const frame = await observe(), publicNode = frame.snapshot.graphs[0].nodes.find(n => n.id === 'later')!;
      assert.equal(publicNode.next, reason);
      assert.doesNotMatch(JSON.stringify(frame), /PRIVATE_QUEUE_INPUT/);
      const causes = () => engine.observeGraph(run.id).then(frame => frame!.events.filter(e => e.type === 'queued' && e.node === 'later').map(e => e.reason));
      assert.deepEqual(await causes(), [reason]);
      await delay(350); // Cross several real ledger polling cycles without releasing the barrier.
      assert.deepEqual(await causes(), [reason]);
      release.resolve();
      const done = await run.done;
      assert.equal(done.status, 'completed');
      assert.equal(node(done, 'later')!.queueReason, undefined);
    } finally { release.resolve(); await engine.close(); }
  });
}
