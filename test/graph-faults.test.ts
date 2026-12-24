import assert from 'node:assert/strict';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import { Harness, type TaskId } from '@earendil-works/pi-durable';
import { NodeSqliteDatabase } from '@earendil-works/pi-durable/storage/sqlite/node';
import { Workflows, initializeGraphCoordination, type Action, type GraphAgentNode, type GraphNode, type Options, type Run, type State } from '../src/index.ts';
import { acquire } from '../src/store.ts';
import { branches, retryAfterSibling } from './graph-worker.ts';
import { coordinatedRows, worker } from './graph-process.ts';
import { bindReceipt, coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';
import { chronology, matrix, node, nodeWhen, until } from './matrix-support.ts';
import { agent, scripted, reply, temp } from './support.ts';

const read = (id: string): GraphAgentNode => ({ kind: 'agent', id, agent, prompt: 'fixture-'+id, verify: pass });
const write: GraphNode = { kind: 'action', id: 'write', action: 'private:write', input: null, verify: pass };
function setup(t: Parameters<typeof temp>[0]) {
  const root = temp(t), ledger = join(root, 'coord'); mkdirSync(ledger);
  const coordination = coordinationAt(ledger); initializeGraphCoordination(coordination);
  return { directory: join(root, 'run'), coordination };
}
function cancel(engine: Workflows, run: Run, state: State, id: string) {
  const graph = state.graphs!.at(-1)!;
  return engine.cancelNode(run.id, { position: graph.position, generation: graph.generation, node: node(state, id)!.key, revision: node(state, id)!.revision });
}

matrix('RC08', 'not-started', async t => {
  const flow = graphFlow([{ id: 'answer', kind: 'wait', wait: 'input', message: 'do not dispatch', verify: pass },
    { ...read('blocked'), needs: ['answer'] }, read('island')]);
  const script = scripted(reply('OK'));
  const e = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const run = await e.start(flow.name, 'test');
  const state = await run.done;
  assert.equal(state.status, 'waiting');
  assert.equal(node(state, 'blocked')?.status, 'pending');
  await cancel(e, run, state, 'blocked');
  await e.respond(run.id, node(state, 'answer')!.wait!.key, { type: 'answer', value: 'OK' });
  const final = await (await e.resume(run.id)).done;
  const expected = ['cancelled', 'verified', 1];
  const actual = [node(final, 'blocked')!.status, node(final, 'island')!.status, script.faux.state.callCount];
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: chronology(final) };
});

for (const target of ['running-read', 'inflight-write'] as const) for (const order of ['completion-first', 'cancel-first'] as const)
  for (let round = 1; round <= 10; round++) matrix('RC08', target + '.' + order, async t => {
    const e1 = Promise.withResolvers<void>(), e2 = Promise.withResolvers<void>(), release1 = Promise.withResolvers<void>(), release2 = Promise.withResolvers<void>();
    t.after(() => { release1.resolve(); release2.resolve(); });
    const env = setup(t);
    const trace: string[] = [];
    const flow = graphFlow([target === 'inflight-write' ? write : read('write'), read('island')], {}, {
      write: localAction(async ctx => {
        e1.resolve(); trace.push('write entered');
        const done = Promise.withResolvers<void>();
        ctx.signal.addEventListener('abort', () => { trace.push('write abort'); done.resolve(); });
        await Promise.race([release1.promise, done.promise]);
        trace.push('write executor ended'); return 'OK';
      })
    });
    const model = async (ctx: unknown, options?: { signal?: AbortSignal }) => {
      const own = JSON.stringify(ctx).includes('fixture-write');
      if (!own) {
        const signal = options!.signal!;
        const abort = Promise.withResolvers<void>();
        const onAbort = () => { trace.push('island abort'); abort.resolve(); };
        signal.addEventListener('abort', onAbort, { once: true });
        try {
          trace.push('island entered'); e2.resolve();
          await Promise.race([release2.promise, abort.promise]);
          signal.throwIfAborted();
          trace.push('island ended');
          return reply('OK');
        } finally { signal.removeEventListener('abort', onAbort); }
      }
      trace.push('read entered'); e1.resolve();
      const done = Promise.withResolvers<void>();
      options!.signal!.addEventListener('abort', () => { trace.push('read abort'); done.resolve(); });
      await Promise.race([release1.promise, done.promise]);
      trace.push('read ended'); return reply('OK');
    };
    const script = scripted(model, model), opts = { ...script, ...env, workflows: [flow] };
    const e = new Workflows(opts);
    const run = await e.start(flow.name, 'test');
    await Promise.race([Promise.all([e1.promise, e2.promise]), run.done.then(() => assert.fail('did not enter both'))]);
    if (order === 'completion-first') {
      release1.resolve();
      const complete = await nodeWhen(e, run, 'write', 'verified');
      await assert.rejects(cancel(e, run, complete, 'write'), /stale/i);
    } else {
      const cancellation = await cancel(e, run, await e.status(run.id), 'write');
      assert.equal(node(cancellation, 'write')?.status, 'cancelling');
      await cancel(e, run, cancellation, 'write');
      // Release only the other conversation later; cancellation must prove a safe stop first.
      const proof = await until(() => e.status(run.id), value => ['cancelled', 'blocked'].includes(node(value, 'write')!.status), 'settled cancellation');
      if (target === 'inflight-write') assert.equal(node(proof, 'write')?.action?.disposition, 'released');
      assert.equal(node(proof, 'write')?.status, 'cancelled');
      assert.ok(trace.includes(target === 'inflight-write' ? 'write abort' : 'read abort'));
    }
    assert.equal(node(await e.status(run.id), 'island')?.status, 'running');
    assert.deepEqual(trace.filter(event => event.startsWith('island')), ['island entered']);
    trace.push('release island'); release2.resolve();
    const state = await run.done;
    const expected = { statuses: [order === 'completion-first' ? 'verified' : 'cancelled', 'verified'],
      models: target === 'running-read' ? 2 : 1, executions: 1, island: ['island entered', 'release island', 'island ended'] };
    const actual = { statuses: [node(state, 'write')!.status, node(state, 'island')!.status],
      models: script.faux.state.callCount, executions: trace.filter(event => event === `${target === 'running-read' ? 'read' : 'write'} entered`).length,
      island: trace.filter(event => event.includes('island')) };
    assert.deepEqual(actual, expected);
    if (target === 'running-read' && order === 'cancel-first') {
      const store = await acquire(opts, run.id);
      try { const raw = await store.h.inspect(bg); assert.deepEqual(raw.tasks, []); assert.deepEqual(raw.submissions, []); }
      finally { await store.release(); }
    }
    return { expected, actual, trace: { executor: trace, transitions: chronology(state) } };
  }, round);

for (const variant of ['reconcile-timeout', 'remote-unknown', 'digest-mismatch', 'ignores-abort', 'late-after-cancel'])
  for (let round = 1; round <= 10; round++) matrix('RC05', variant, async t => {
    const env = setup(t);
    const gate = Promise.withResolvers<void>(), entered = Promise.withResolvers<void>();
    const late = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    const trace: string[] = [];
    const uncooperative = variant === 'ignores-abort' || variant === 'late-after-cancel';
    const action: Action = { version: 1, timeoutMs: variant === 'ignores-abort' ? 100 : 300,
      async execute() { throw new Error('legacy dispatch'); }, async reconcile() { return { status: 'unknown' }; },
      graph: {
        claims: () => [{ key: 'one', mode: 'write' }],
        async execute(ctx) {
          assert.ok(ctx.authorized()); trace.push('once'); entered.resolve();
          if (!uncooperative) throw new Error('lost receipt');
          await gate.promise; trace.push('late'); late.resolve(); return bindReceipt(ctx, 'OK');
        },
        async reconcile(ctx) {
          trace.push('reconcile');
          if (variant === 'reconcile-timeout') await new Promise<void>(resolve => ctx.signal.addEventListener('abort', () => { trace.push('timeout'); resolve(); }));
          if (variant === 'digest-mismatch') return bindReceipt({ ...ctx, targetHash: 'wrong' }, 'OK');
          return undefined;
        },
        verifyReceipt: receipt => receipt.output === 'OK'
      } };
    const flow = graphFlow([write], {}, { write: action });
    const e = new Workflows({ ...scripted(), ...env, workflows: [flow] });
    const run = await e.start(flow.name, 'first');
    await entered.promise;
    if (variant === 'late-after-cancel') await cancel(e, run, await e.status(run.id), 'write');
    let state = await run.done;
    if (state.status === 'interrupted') state = await (await e.resume(run.id)).done;
    assert.equal(state.status, 'blocked');
    assert.equal(node(state, 'write')?.action?.disposition, 'quarantined');
    assert.equal((await (await e.resume(run.id)).done).status, 'blocked');
    if (uncooperative) { gate.resolve(); await late.promise; }
    const competitor = await e.start(flow.name, 'competitor');
    await until(() => coordinatedRows(env.coordination.directory, competitor.id), rows => rows[0]?.status === 'queued', 'quarantine blocks competitor');
    assert.equal((await e.pause(competitor.id)).status, 'paused');
    const actual = { calls: trace.filter(s => s === 'once').length, reconcile: trace.filter(s => s === 'reconcile').length,
      quarantined: coordinatedRows(env.coordination.directory, run.id)[0]?.status === 'quarantined', passed: state.conclusion?.passed ?? false };
    const expected = { calls: 1, reconcile: 1, quarantined: true, passed: false };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { executor: trace, commits: chronology(state) } };
  }, round);

for (const variant of ['long-pause', 'clock-rollback', 'paused-with-queue', 'paused-with-unresolved-write']) matrix('RC07', variant, async t => {
  const env = setup(t);
  let at = 1_800_000;
  const now = () => at;
  const holder = Promise.withResolvers<void>(), entered = Promise.withResolvers<void>();
  const releaseModel = Promise.withResolvers<void>();
  t.after(() => { holder.resolve(); releaseModel.resolve(); });
  let executed = 0, reconciled = 0;
  const action = localAction(async () => { executed++; entered.resolve(); await holder.promise; return 'OK'; }, 'one',
    { reconcile: async () => { reconciled++; return undefined; } });
  const fake = scripted(async (_ctx, options) => {
    entered.resolve();
    const aborted = Promise.withResolvers<void>();
    options!.signal!.addEventListener('abort', () => aborted.resolve());
    await Promise.race([releaseModel.promise, aborted.promise]);
    return reply('OK');
  });
  const isWrite = variant.includes('with-');
  const flow = graphFlow(isWrite ? [write] : [{ ...read('n'), timeoutMs: 240_000 }], {}, { write: action });
  const options = { ...fake, ...env, now, workflows: [flow] };
  const engine = new Workflows(options);
  const run = await engine.start(flow.name, 'first'); await entered.promise;
  if (variant === 'paused-with-queue') {
    const queued = await engine.start(flow.name, 'second');
    const before = await until(() => coordinatedRows(env.coordination.directory, queued.id), rows => rows[0]?.status === 'queued', 'queue');
    const paused = await engine.pause(queued.id);
    assert.deepEqual(coordinatedRows(env.coordination.directory, queued.id), []);
    holder.resolve(); assert.equal((await run.done).status, 'completed');
    at += 1_800_000;
    const done = await (await engine.resume(queued.id)).done;
    assert.equal(done.status, 'completed'); assert.equal(executed, 2);
    return { expected: 2, actual: executed, trace: [before, chronology(paused), chronology(done)] };
  }
  const before = await engine.pause(run.id);
  assert.equal(before.status, 'paused');
  at += variant === 'clock-rollback' ? -1000 : 1_800_000;
  const replay = new Workflows({ ...options, ...scripted(reply('OK')) });
  if (variant === 'clock-rollback') {
    await assert.rejects(replay.resume(run.id), /clock moved backwards/);
    assert.deepEqual((await replay.status(run.id)).turns, before.turns);
    return { expected: 'paused', actual: (await replay.status(run.id)).status, trace: [at, before.pausedAt ?? 0, chronology(before)] };
  }
  const done = await (await replay.resume(run.id)).done;
  if (isWrite) {
    assert.equal(done.status, 'blocked'); assert.equal(executed, 1); assert.equal(reconciled, 1);
    assert.equal(node(done, 'write')?.action?.disposition, 'quarantined');
    return { expected: [1, 1, 'blocked'], actual: [executed, reconciled, done.status], trace: chronology(done) };
  }
  const expected = before.turns[0].deadline + 1_800_000;
  assert.equal(done.turns[0].deadline, expected); assert.equal(done.status, 'completed');
  return { expected, actual: done.turns[0].deadline, trace: [before.turns[0].task, done.turns[0].task, ...chronology(done)] };
});

for (let round = 1; round <= 10; round++) matrix('RC07', 'same-duration-crash-offline', async t => {
  const directory = temp(t);
  const original = worker(t, directory, 'B-offline');
  const id = await original.receive('run'); await original.receive('entered', 'B');
  original.child.kill('SIGKILL'); assert.equal((await original.exit).signal, 'SIGKILL');
  const prompts: string[] = [];
  const script = scripted(ctx => { prompts.push(JSON.stringify(ctx)); return reply('analysis'); }, ctx => {
    prompts.push(JSON.stringify(ctx)); return reply('{"action":"block"}');
  });
  const engine = new Workflows({ ...script, directory, workflows: [retryAfterSibling(240_000)], now: () => 3_600_000 });
  const before = await engine.status(id);
  const done = await (await engine.resume(id)).done;
  const expected = { deadline: before.turns[1].deadline, generated: 0, phases: ['work', 'work', 'analysis', 'decision'] };
  const actual = { deadline: done.turns[1].deadline, generated: prompts.filter(p => !p.includes('Summarize unfinished') && !p.includes('Return JSON only')).length,
    phases: done.turns.map(turn => turn.graph!.phase) };
  assert.deepEqual(actual, expected); assert.equal(done.status, 'blocked');
  return { expected, actual, trace: chronology(done) };
}, round);

for (const variant of ['writer-resume', 'writer-respond', 'kill-reopen-all-turns'] as const)
  for (let round = 1; round <= 10; round++) matrix('RC09', variant, async t => {
    const directory = temp(t), original = worker(t, directory, 'models');
    const id = await original.receive('run');
    await Promise.all([original.receive('entered', 'A'), original.receive('entered', 'B')]);
    const script = scripted(reply('OK'), reply('OK'));
    const opts: Options = { ...script, directory, workflows: [branches()] };
    const contender = new Workflows(opts);
    if (variant !== 'kill-reopen-all-turns') {
      if (variant === 'writer-resume') await assert.rejects(contender.resume(id), /in use/);
      else await assert.rejects(contender.respond(id, 'different-key', { type: 'approve' }), /in use/);
      assert.equal(original.child.exitCode, null);
    }
    assert.equal(original.child.kill('SIGKILL'), true);
    assert.equal((await original.exit).signal, 'SIGKILL');
    const inspection: number[] = [];
    let identities: { task: number; conversation: number; request: string; submission: number; entry: number }[] = [];
    let recovered: typeof identities = [];
    let admission = { schedulerCalls: 0, modelCalls: 0 };
    if (variant === 'kill-reopen-all-turns') {
      const history = await contender.status(id);
      assert.equal(history.turns.length, 2);
      assert.deepEqual(history.turns.map(turn => turn.graph?.node), ['A', 'B']);
      const readIdentities = async (turns: State['turns']) => {
        const store = await acquire(opts, id);
        try {
          return await store.h.commit(async tx => Promise.all(turns.map(async turn => {
            const request = 'turn:' + turn.task;
            const found = await tx.submissionByRequest(turn.conversation, request);
            assert.ok(found && found.entry !== undefined);
            return { task: turn.task, conversation: turn.conversation, request, submission: found.id, entry: found.entry };
          })), bg);
        } finally { await store.release(); }
      };
      identities = await readIdentities(history.turns);
      assert.notEqual(identities[0].submission, identities[1].submission);
      const open = Harness.open;
      const fault = t.mock.method(Harness, 'open', async (...args: Parameters<typeof open>) => {
        const h = await open(...args);
        const readTask = h.getTask.bind(h), wait = h.waitForTask.bind(h);
        h.getTask = async <R>(taskId: TaskId<R>, context: Parameters<typeof readTask>[1]) => {
          const task = await readTask(taskId, context);
          if (task && task.kind === 'workflow.turn') inspection.push(task.id);
          // Do not mutate a durable record: only the inspection view of B is incompatible.
          return task?.id === history.turns[1].task ? { ...task, input: null } : task;
        };
        h.waitForTask = <R>(taskId: TaskId<R>, context: Parameters<typeof wait>[1]) => {
          admission.schedulerCalls++;
          return wait(taskId, context);
        };
        return h;
      });
      try { await assert.rejects(async () => (await contender.resume(id)).done, /Graph durable task mismatch/); }
      finally { fault.mock.restore(); }
      admission = { ...admission, modelCalls: script.faux.state.callCount };
      assert.deepEqual(inspection, history.turns.map(turn => turn.task));
      assert.deepEqual(admission, { schedulerCalls: 0, modelCalls: 0 });
      const afterDenied = await contender.status(id);
      assert.deepEqual(afterDenied.turns, history.turns);
      assert.deepEqual(await readIdentities(afterDenied.turns), identities);
      const final = await (await contender.resume(id)).done;
      assert.equal(final.status, 'completed');
      assert.deepEqual(final.turns, history.turns);
      recovered = await readIdentities(final.turns);
      assert.deepEqual(recovered, identities);
      assert.equal((await (await contender.resume(id)).done).status, 'completed');
    }
    const expected = { models: variant === 'kill-reopen-all-turns' ? 2 : 0, original: 2 };
    const actual = { models: script.faux.state.callCount, original: original.messages.filter(e => e.type === 'entered').length };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { run: id, signal: 'SIGKILL', identities, recovered, inspection, admission,
      worker: original.messages.map(item => [item.type, item.key]) } };
  }, round);

for (let round = 1; round <= 10; round++) matrix('RC09', 'storage-io-failure', async t => {
  const env = setup(t);
  let armed = false, hit = 0, downstream = 0, effect = 0;
  const original = NodeSqliteDatabase.prototype.transaction;
  t.mock.method(NodeSqliteDatabase.prototype, 'transaction', async function (this: NodeSqliteDatabase, fn: Parameters<typeof original>[0]) {
    if (armed) { armed = false; hit++; await this.exec('PRAGMA query_only=ON'); }
    return original.call(this, fn);
  });
  const flow = graphFlow([write, { id: 'next', kind: 'reduce', needs: ['write'], reduce: () => { downstream++; return 'OK'; }, verify: pass }], {}, {
    write: localAction(() => { effect++; armed = true; return 'OK'; })
  });
  const engine = new Workflows({ ...scripted(), ...env, workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  let failure = '';
  await assert.rejects(run.done, err => {
    const cause = (err as Error).cause;
    failure = String(err) + ' ' + String(cause);
    return /read.?only|session failed|storage/i.test(failure);
  });
  const expected = { storage: 1, downstream: 0, effect: 1, hold: 'granted' };
  const actual = { storage: hit, downstream, effect, hold: coordinatedRows(env.coordination.directory, run.id)[0]?.status };
  assert.deepEqual(actual, expected);
  const before = await engine.status(run.id);
  assert.equal(node(before, 'write')?.action?.receipt, undefined);
  const state = await (await engine.resume(run.id)).done;
  assert.equal(state.status, 'completed'); assert.equal(effect, 1); assert.equal(downstream, 1);
  return { expected, actual, trace: { failure, events: chronology(state) } };
}, round);
