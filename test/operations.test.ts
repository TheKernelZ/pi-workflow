import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Workflows, type AgentHandle, type Workflow } from '../src/index.ts';
import { continuity, publication, waiting } from './operation-crash.ts';
import { agent, reply, scripted, temp } from './support.ts';

function child(t: TestContext, variant: string, code: number) {
  const directory = temp(t);
  const processResult = spawnSync(process.execPath, [fileURLToPath(new URL('operation-crash.ts', import.meta.url)), directory, variant],
    { timeout: 10000, encoding: 'utf8' });
  assert.equal(processResult.status, code, processResult.stderr);
  return { directory, id: readFileSync(join(directory, 'id'), 'utf8') };
}

test('cross-step send and historical reads survive a real process exit after the reply', async t => {
  const { directory, id } = child(t, 'continuity', 74);
  const script = scripted();
  const engine = new Workflows({ ...script, directory, workflows: [continuity] });
  const prior = await engine.status(id);
  assert.equal(prior.status, 'interrupted');
  assert.equal(prior.steps.length, 1);
  assert.equal(prior.values?.counter, 2);
  assert.equal(prior.turns.length, 2);
  assert.equal(prior.turns[0].conversation, prior.turns[1].conversation);
  assert.notEqual(prior.turns[0].task, prior.turns[1].task);
  const result = await (await engine.resume(id)).done;
  assert.equal(result.status, 'completed');
  assert.equal(script.faux.state.callCount, 0);
  assert.deepEqual(result.turns, prior.turns);
  assert.deepEqual(result.artifacts, prior.artifacts);
  assert.deepEqual(result.evidence, prior.evidence);
  assert.deepEqual(result.conclusion?.output, { old: 1, latest: 2 });
  assert.deepEqual(result.steps.map(s => s.id), ['first', 'second']);
});

test('restart during a persisted send does not append the second user request again', async t => {
  const { directory, id } = child(t, 'continuity-pending', 74);
  const script = scripted(ctx => {
    assert.equal(ctx.messages.filter(message => message.role === 'user').length, 2);
    assert.match(JSON.stringify(ctx.messages), /historical seed[\s\S]*review 1:/);
    return reply('sealed');
  });
  const engine = new Workflows({ ...script, directory, workflows: [continuity] });
  const before = await engine.status(id);
  assert.equal(before.turns.length, 2);
  const state = await (await engine.resume(id)).done;
  assert.equal(state.status, 'completed');
  assert.deepEqual(state.turns, before.turns);
  assert.equal(script.faux.state.callCount, 1);
});

test('handles reject cross-run use and same-conversation contention before dispatch', async t => {
  const script = scripted(reply('ok'));
  let foreign: AgentHandle;
  const send = { id: 'turn', prompt: 'task', verify: (text: string) => text === 'ok' };
  const flow: Workflow = {
    name: 'handles', version: 1,
    async run(ctx) {
      if (ctx.goal === 'foreign') { await ctx.send(foreign, send); return; }
      foreign = await ctx.spawn('shared', agent);
      if (ctx.goal === 'parallel') {
        await ctx.parallel([{ ...send, handle: foreign }, { ...send, id: 'second', handle: foreign }]);
      } else await ctx.send(foreign, send);
    }
  };
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  assert.equal((await (await engine.start(flow.name, 'first')).done).status, 'completed');
  await assert.rejects((await engine.start(flow.name, 'foreign')).done, /foreign|handle/i);
  await assert.rejects((await engine.start(flow.name, 'parallel')).done, /busy|parallel|concurrent/i);
  assert.equal(script.faux.state.callCount, 1);
});

test('journal bounds values, checks operation order, and does not turn a model pass into business acceptance', async t => {
  const directory = temp(t);
  const script = scripted(reply('ok'));
  const flow: Workflow = {
    name: 'bounds', version: 1,
    async run(ctx) {
      if (ctx.goal === 'huge') { await ctx.set('too-large', 'a'.repeat(100000)); return; }
      if (ctx.goal === 'evidence') {
        await ctx.evidence('bad', { source: { kind: 'step', id: 'missing' }, data: null });
        return;
      }
      await ctx.get('missing');
      if (ctx.goal === 'wait') { await ctx.waitFor({ id: 'review', kind: 'input', message: 'review' }); }
      await ctx.run({ id: 'one', agent, prompt: 'task', verify: text => text === 'ok' });
      await ctx.conclude({ passed: false, output: { cause: 'business evidence insufficient' } });
    }
  };
  const engine = new Workflows({ directory, ...script, workflows: [flow] });
  await assert.rejects((await engine.start(flow.name, 'huge')).done, /too large|limit/i);
  await assert.rejects((await engine.start(flow.name, 'evidence')).done, /source|evidence/i);
  const pending = await (await engine.start(flow.name, 'wait')).done;
  const revised = { ...flow, async run(ctx: Parameters<Workflow['run']>[0]) { await ctx.get('different'); } };
  const second = new Workflows({ directory, ...script, workflows: [revised] });
  await second.respond(pending.id, pending.waits![0].key, { type: 'answer', value: true });
  await assert.rejects((await second.resume(pending.id)).done, /replay|operation changed/i);
  assert.equal(script.faux.state.callCount, 0);
  const ended = await (await engine.resume(pending.id)).done;
  assert.equal(ended.steps[0].status, 'verified');
  assert.equal(ended.status, 'blocked');
  assert.equal(ended.conclusion?.passed, false);
  assert.equal(script.faux.state.callCount, 1);
});

for (const variant of ['effect', 'receipt', 'unknown']) {
  test('action exits after ' + variant + ': durable receipt or reconciliation, never another dispatch', async t => {
    const { directory, id } = child(t, variant, 75);
    const ledger = join(directory, 'effects');
    const reconciliations = join(directory, 'reconciliations');
    const effects = readFileSync(ledger, 'utf8');
    if (variant === 'unknown') rmSync(ledger); // simulated offline service cannot prove the effect
    const engine = new Workflows({ ...scripted(), directory, workflows: [publication(directory)] });
    const before = await engine.status(id);
    assert.equal(before.actions![0].status, variant === 'receipt' ? 'completed' : 'intent');
    const result = await (await engine.resume(id)).done;
    const again = await (await engine.resume(id)).done;
    assert.deepEqual(result, again);
    assert.equal(result.actions![0].key, before.actions![0].key);
    if (variant === 'unknown') {
      assert.equal(result.status, 'blocked');
      assert.equal(result.actions![0].status, 'unknown');
      assert.throws(() => readFileSync(ledger), /ENOENT/);
    } else {
      assert.equal(result.status, 'completed');
      assert.equal(readFileSync(ledger, 'utf8'), effects);
      assert.deepEqual(result.conclusion?.output, { reference: effects.trim() });
    }
    if (variant === 'receipt') assert.throws(() => readFileSync(reconciliations), /ENOENT/);
    else assert.equal(readFileSync(reconciliations, 'utf8'), effects);
  });
}

test('a separate process cannot settle, answer or resume while an Action holds the writer', { timeout: 7000 }, async t => {
  const directory = temp(t);
  const other = spawn(process.execPath, [fileURLToPath(new URL('operation-crash.ts', import.meta.url)), directory, 'active']);
  const exited = once(other, 'exit');
  t.after(() => other.kill('SIGKILL'));
  let errors = '';
  other.stderr.on('data', data => { errors += data; });
  const ready = await Promise.race([once(other.stdout, 'data').then(([data]) => String(data)), exited.then(() => errors)]);
  assert.match(ready, /holding the writer/);
  const id = readFileSync(join(directory, 'id'), 'utf8');
  const engine = new Workflows({ ...scripted(), directory, workflows: [publication(directory)] });
  await assert.rejects(engine.status(id), /in use/);
  await assert.rejects(engine.resume(id), /in use/);
  await assert.rejects(engine.respond(id, 'wrong-key', { type: 'approve' }), /in use/);
  other.kill('SIGKILL');
  await exited;
  const result = await (await engine.resume(id)).done;
  assert.equal(result.status, 'completed');
  assert.equal(readFileSync(join(directory, 'effects'), 'utf8'), result.actions![0].key + '\n');
});

test('a child parks for an event, a second engine answers/approves by exact key, and conflicts are rejected', async t => {
  const { directory, id } = child(t, 'waiting', 0);
  const engine = new Workflows({ ...scripted(), directory, workflows: [waiting] });
  const pending = await engine.status(id);
  const first = pending.waits![0];
  assert.equal(pending.status, 'waiting');
  assert.deepEqual(await (await engine.resume(id)).done, pending);
  await assert.rejects(engine.respond(id, 'wrong-key', { type: 'answer', value: 1 }), /key/i);
  await assert.rejects(engine.respond(id, first.key, { type: 'approve' }), /response|approval/i);
  const answer = { type: 'answer' as const, value: { latency: 21 } };
  const answered = await engine.respond(id, first.key, answer);
  assert.equal(answered.status, 'waiting');
  assert.deepEqual(await engine.respond(id, first.key, answer), answered);
  await assert.rejects(engine.respond(id, first.key, { ...answer, value: 99 }), /conflict/i);

  const review = await (await engine.resume(id)).done;
  const challenge = review.waits![1];
  assert.equal(review.status, 'waiting');
  assert.equal(challenge.kind, 'approval');
  assert.notEqual(challenge.key, first.key);
  assert.equal(challenge.actionKey, review.actions![0].key);
  assert.deepEqual(review.actions![0].input, answer.value);
  assert.equal(review.actions![0].status, 'approval');
  const different = new Workflows({ ...scripted(), directory, workflows: [{ ...waiting, version: 2 }] });
  await assert.rejects(different.respond(id, challenge.key, { type: 'approve' }), /version/i);
  await assert.rejects(engine.respond(id, review.actions![0].key, { type: 'approve' }), /key/i);
  await engine.respond(id, challenge.key, { type: 'approve' });
  const done = await (await engine.resume(id)).done;
  assert.equal(done.status, 'completed');
  assert.deepEqual(done.conclusion?.output, answer.value);
  await assert.rejects(engine.respond(id, challenge.key, { type: 'reject' }), /conflict/i);
});

test('Action registration alone is not authorization and approval cannot transfer to modified input', async t => {
  let executions = 0;
  const directory = temp(t);
  let target = 'original';
  const flow: Workflow = {
    name: 'binding', version: 1, uses: { actions: ['private:record'] },
    resources: { actions: { record: {
      version: 1, requiresApproval: true,
      async execute({ input }) { executions++; return input; },
      async reconcile() { return { status: 'unknown' }; }
    } } },
    async run(ctx) {
      await ctx.action({ id: 'write', action: 'private:record', input: { target }, approval: { message: 'Confirm target' } });
    }
  };
  const script = scripted();
  const unauthorized = new Workflows({ ...script, directory, workflows: [{ ...flow, uses: undefined }] });
  await assert.rejects((await unauthorized.start(flow.name, 'test')).done, /unselected Action/i);
  const engine = new Workflows({ ...script, directory, workflows: [flow] });
  const pending = await (await engine.start(flow.name, 'test')).done;
  await engine.respond(pending.id, pending.waits![0].key, { type: 'approve' });
  const bumped = new Workflows({ ...script, directory, workflows: [{ ...flow, resources: { actions: {
    record: { ...flow.resources!.actions!.record, version: 2 }
  } } }] });
  await assert.rejects(bumped.resume(pending.id), /fingerprint/i);
  target = 'other';
  await assert.rejects((await engine.resume(pending.id)).done, /refusing replay/);
  assert.equal(executions, 0);
  target = 'original';
  assert.equal((await (await engine.resume(pending.id)).done).status, 'completed');
  assert.equal(executions, 1);
});

test('rejecting an approval stops the action and an uncooperative action times out without redelivery', { timeout: 3000 }, async t => {
  let dispatches = 0;
  let reconciles = 0;
  const flow: Workflow = {
    name: 'bounded', version: 1, uses: { actions: ['private:record'] },
    resources: { actions: { record: {
      version: 1, timeoutMs: 25,
      async execute() { dispatches++; return new Promise(() => {}); },
      async reconcile() { reconciles++; return new Promise(() => {}); }
    } } },
    async run(ctx) {
      await ctx.action({ id: 'action', action: 'private:record', input: {},
        approval: ctx.goal === 'reject' ? { message: 'approve?' } : undefined });
    }
  };
  const engine = new Workflows({ ...scripted(), directory: temp(t), workflows: [flow] });
  const waiting = await (await engine.start(flow.name, 'reject')).done;
  await engine.respond(waiting.id, waiting.waits![0].key, { type: 'reject', reason: 'not authorized' });
  const rejected = await (await engine.resume(waiting.id)).done;
  assert.equal(rejected.actions![0].status, 'rejected');
  assert.equal(rejected.status, 'blocked');
  assert.equal(dispatches, 0);
  const timeout = await (await engine.start(flow.name, 'timeout')).done;
  assert.equal(timeout.status, 'interrupted');
  assert.match(timeout.actions![0].reason!, /timeout/i);
  const unknown = await (await engine.resume(timeout.id)).done;
  assert.equal(unknown.status, 'blocked');
  assert.equal(unknown.actions![0].status, 'unknown');
  assert.equal(dispatches, 1);
  assert.equal(reconciles, 1);
});
