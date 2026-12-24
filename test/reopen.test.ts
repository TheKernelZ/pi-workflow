import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { readFileSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import { Workflows } from '../src/index.ts';
import { journal } from '../src/runtime.ts';
import { acquire } from '../src/store.ts';
import { answered, retry, sequence } from './crash.ts';
import { scripted, temp, reply } from './support.ts';

test('crash while generating B: no replay of A or duplicate user input, status is passive', async t => {
  const directory = temp(t);
  const child = spawnSync(process.execPath, [fileURLToPath(new URL('crash.ts', import.meta.url)), directory],
    { timeout: 10000, encoding: 'utf8' });
  assert.equal(child.status, 73, child.stderr);
  const id = readFileSync(join(directory, 'id'), 'utf8');
  let userMessages = 0;
  const script = scripted(ctx => {
    userMessages = ctx.messages.filter(m => m.role === 'user').length;
    return reply('two');
  });
  const engine = new Workflows({ ...script, directory, workflows: [sequence] });
  const before = await engine.status(id);
  assert.equal(before.status, 'interrupted');
  assert.deepEqual(before.steps.map(s => s.id), ['A']);
  assert.equal(before.turns.length, 2);
  const drift = new Workflows({ ...script, directory, workflows: [{ ...sequence, version: 2 }] });
  await assert.rejects(drift.resume(id), /version/i);
  const changed = new Workflows({ ...script, directory, workflows: [{
    ...sequence, run: ctx => sequence.run({ ...ctx, goal: 'changed' })
  }] });
  await assert.rejects((await changed.resume(id)).done, /definition changed/);
  assert.equal(script.faux.state.callCount, 0);
  const result = await (await engine.resume(id)).done;
  assert.equal(result.status, 'completed', JSON.stringify(result));
  assert.deepEqual(result.steps.map(s => s.id), ['A', 'B']);
  assert.deepEqual(result.turns, before.turns);
  assert.equal(userMessages, 1);
  assert.deepEqual(await (await engine.resume(id)).done, result);
  await assert.rejects(drift.resume(id), /version/i);
  assert.equal(script.faux.state.callCount, 1);
  await assert.rejects(engine.status('../x'), /invalid/i);
});

test('pause releases the database even if workflow code outside an agent is awaiting a promise', { timeout: 2000 }, async t => {
  const directory = temp(t);
  const ready = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  const slow = {
    ...sequence, async run(ctx: Parameters<typeof sequence.run>[0]) {
      await sequence.run(ctx);
      ready.resolve();
      await gate.promise;
    }
  };
  const engine = new Workflows({ directory, ...scripted(reply('one'), reply('two')), workflows: [slow] });
  const run = await engine.start('pair', 'do A');
  await ready.promise;
  try {
    await engine.pause(run.id);
    assert.equal((await engine.status(run.id)).status, 'paused');
  } finally {
    gate.resolve();
  }
});

test('an answer committed before a verifier crash is recovered without any provider call', async t => {
  const directory = temp(t);
  const child = spawnSync(process.execPath, [fileURLToPath(new URL('crash.ts', import.meta.url)), directory, 'answered'],
    { timeout: 10000, encoding: 'utf8' });
  assert.equal(child.status, 73, child.stderr);
  const id = readFileSync(join(directory, 'id'), 'utf8');
  const script = scripted();
  const engine = new Workflows({ ...script, directory, workflows: [answered] });
  assert.deepEqual((await engine.status(id)).steps, []);
  const result = await (await engine.resume(id)).done;
  assert.equal(result.status, 'completed');
  assert.equal(result.steps[0].text, 'sealed');
  assert.equal(script.faux.state.callCount, 0);
});

test('a restart during the last retry does not renew the budget or repeat recovery', async t => {
  const directory = temp(t);
  const child = spawnSync(process.execPath, [fileURLToPath(new URL('crash.ts', import.meta.url)), directory, 'retry'],
    { timeout: 10000, encoding: 'utf8' });
  assert.equal(child.status, 73, child.stderr);
  const id = readFileSync(join(directory, 'id'), 'utf8');
  const script = scripted(reply('bad again'));
  const engine = new Workflows({ ...script, directory, workflows: [retry] });
  const state = await (await engine.resume(id)).done;
  assert.equal(state.status, 'blocked');
  assert.equal(state.decisions.length, 1);
  assert.equal(state.turns.length, 4);
  assert.equal(script.faux.state.callCount, 1);
});

test('single-writer lock, pause and resume through a new engine', { timeout: 6000 }, async t => {
  const directory = temp(t);
  const ready = Promise.withResolvers<void>();
  const script = scripted(reply('one'), async (_ctx, options) => {
    ready.resolve();
    await new Promise(resolve => options?.signal?.addEventListener('abort', resolve, { once: true }));
    return reply('discard me');
  });
  const engine = new Workflows({ directory, ...script, workflows: [sequence] });
  const second = new Workflows({ directory, ...scripted(reply('two')), workflows: [sequence] });
  const run = await engine.start('pair', 'do A');
  await ready.promise;
  try {
    assert.equal((await engine.status(run.id)).status, 'running');
    await assert.rejects(second.resume(run.id), /in use/);
  } finally {
    await engine.pause(run.id);
  }
  assert.equal((await run.done).status, 'paused');
  const later = Date.now() + 86_400_000;
  t.mock.method(Date, 'now', () => later);
  const resumed = await (await second.resume(run.id)).done;
  assert.ok(resumed.turns[1].deadline > later, 'the day spent paused must not consume the deadline');
  assert.equal(resumed.status, 'completed', JSON.stringify(resumed));
  assert.equal(resumed.steps.length, 2);
});

test('a pre-operation format SQLite journal reopens using its original group and in-flight turn', async t => {
  const directory = temp(t);
  const child = spawnSync(process.execPath, [fileURLToPath(new URL('crash.ts', import.meta.url)), directory],
    { timeout: 10000, encoding: 'utf8' });
  assert.equal(child.status, 73, child.stderr);
  const id = readFileSync(join(directory, 'id'), 'utf8');
  const script = scripted(ctx => {
    assert.equal(ctx.messages.filter(m => m.role === 'user').length, 1);
    return reply('two');
  });
  const options = { ...script, directory, workflows: [sequence] };
  const store = await acquire(options, id);
  try {
    // Fixture: the v1 document fields only, with the genuine SQLite conversation/task tables untouched.
    await store.h.commit(async tx => {
      const state = (await tx.doc(journal)).run!;
      delete state.operations;
      delete state.fingerprint;
    }, bg);
  } finally { await store.release(); }
  const engine = new Workflows(options);
  const before = await engine.status(id);
  assert.equal(before.operations, undefined);
  assert.equal(before.fingerprint, undefined);
  // Digests from the 6869b83 producer, independent of the current group implementation.
  assert.deepEqual(before.groups, [
    'a890b1bb06755a3b1792bffa2e3154008dd2bb945bf178a508f2070accf515fb',
    '66bb9901506584d46e0933703895382e4e4addb999e514aeaa5929e53113b7cd'
  ]);
  const result = await (await engine.resume(id)).done;
  assert.equal(result.status, 'completed');
  assert.deepEqual(result.groups, before.groups);
  assert.deepEqual(result.turns, before.turns);
  assert.deepEqual(result.operations?.map(op => op.inputHash), before.groups);
  assert.equal(script.faux.state.callCount, 1);
});

test('state rejects linked owner and SQLite sidecar files without touching their targets', async t => {
  const directory = temp(t);
  const engine = new Workflows({ directory, ...scripted(reply('one'), reply('two')), workflows: [sequence] });
  const state = await (await engine.start('pair', 'do A')).done;
  assert.equal(state.status, 'completed');
  const runDir = join(directory, state.id);
  const target = join(directory, 'outside');
  writeFileSync(target, 'untouched');
  const journalLink = join(runDir, 'workflow.sqlite-wal');
  symlinkSync(target, journalLink);
  await assert.rejects(engine.status(state.id), /Symlink denied/);
  unlinkSync(journalLink);
  const owner = join(runDir, 'owner.lock');
  unlinkSync(owner);
  symlinkSync(target, owner);
  await assert.rejects(engine.status(state.id), /Symlink denied/);
  assert.equal(readFileSync(target, 'utf8'), 'untouched');
});
