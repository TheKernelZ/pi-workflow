import assert from 'node:assert/strict';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout } from 'node:timers/promises';
import { DatabaseSync } from 'node:sqlite';
import { Coordinator, coordinationBusy } from '../src/coordination.ts';
import { initializeGraphCoordination, Workflows } from '../src/index.ts';
import { branches, coordination, publication, retryAfterSibling } from './graph-worker.ts';
import { reply, scripted, temp } from './support.ts';

import { coordinatedRows, externalEvents, worker } from './graph-process.ts';
import { chronology, matrix, node, until } from './matrix-support.ts';

for (const drift of ['definition-version', 'private-dependency', 'role', 'model-unavailable', 'action-version',
  'graph-input', 'budget', 'position']) matrix('BC04', drift, async t => {
  const root = temp(t), directory = join(root, 'runs');
  mkdirSync(join(root, 'roles'));
  const role = join(root, 'roles', 'second.md');
  writeFileSync(role, 'Read only and verify facts.');
  initializeGraphCoordination(coordination(root));
  const host = worker(t, directory, 'models', root);
  const id = await host.receive('run');
  await Promise.all([host.receive('entered', 'A'), host.receive('entered', 'B')]);
  assert.equal(host.child.kill('SIGKILL'), true);
  assert.deepEqual(await host.exit, { code: null, signal: 'SIGKILL' });
  assert.equal(existsSync(join(directory, id, 'workflow.sqlite')), false);
  const script = scripted(reply('OK'), reply('OK'));
  const options = { ...script, directory, coordination: coordination(root) };
  const drifted = new Workflows({ ...options, workflows: [branches(drift === 'graph-input' ? 'input' : drift, root)] });
  const before = await drifted.status(id);
  assert.equal(before.turns.length, 2);
  assert.deepEqual(before.graphs![0].nodes.map(item => item.status), ['running', 'running', 'pending']);
  const available = script.models.getModel.bind(script.models);
  if (drift === 'private-dependency') writeFileSync(role, 'Drifted permission instructions.');
  if (drift === 'model-unavailable') script.models.getModel = (provider, model) => model === 'faux-2' ? undefined : available(provider, model);
  let reason = '';
  await assert.rejects(async () => (await drifted.resume(id)).done, err => {
    reason = String(err);
    return /definition changed|version mismatch|fingerprint mismatch|model unavailable/i.test(reason);
  });
  const during = [script.faux.state.callCount, externalEvents(root).length];
  assert.deepEqual(during, [0, 0]);
  writeFileSync(role, 'Read only and verify facts.'); script.models.getModel = available;
  const good = new Workflows({ ...options, workflows: [branches('', root)] });
  const state = await (await good.resume(id)).done;
  assert.equal(state.status, 'completed');
  assert.deepEqual(state.turns, before.turns);
  assert.equal(script.faux.state.callCount, 2);
  assert.deepEqual(externalEvents(root).map(item => item.type), ['execute', 'effect', 'return']);
  return { expected: { refused: [0, 0], reopened: [2, 1] },
    actual: { refused: during, reopened: [script.faux.state.callCount, externalEvents(root).filter(e => e.type === 'effect').length] },
    trace: { reason, dead: 'SIGKILL', originalTurns: before.turns.map(turn => [turn.task, turn.conversation]), commits: chronology(state) } };
});

for (let round = 1; round <= 10; round++) matrix('RC03', 'effect-before-receipt-kill-A-block-B-resume-A-twice', async t => {
  const root = temp(t), directory = join(root, 'runs');
  initializeGraphCoordination(coordination(root));
  const original = worker(t, directory, 'hold', root, 'alias-first');
  const id = await original.receive('run');
  const key = await original.receive('effect');
  original.child.kill('SIGKILL');
  assert.deepEqual(await original.exit, { code: null, signal: 'SIGKILL' });
  const flow = publication(root);
  const options = { ...scripted(), directory, workflows: [flow], coordination: coordination(root) };
  const engine = new Workflows(options);
  const before = await engine.status(id);
  assert.equal(before.graphs![0].nodes[0].action?.receipt, undefined);
  assert.equal(before.graphs![0].nodes[0].action?.key, key);
  const competitor = worker(t, join(root, 'competitor'), 'hold', root, 'alias-competitor');
  const waitingId = await competitor.receive('run');
  const file = join(root, 'effects.jsonl');
  let queued = false;
  for (let i = 0; i < 500 && !queued; i++) {
    const db = new DatabaseSync(join(root, 'coordination-v1.sqlite'), { readOnly: true, timeout: 50 });
    try { queued = db.prepare('SELECT status FROM operations WHERE owner=?').get(waitingId)?.status === 'queued'; }
    finally { db.close(); }
    if (!queued) await setTimeout(10);
  }
  assert.equal(queued, true);
  assert.equal(readFileSync(file, 'utf8').trim().split('\n').length, 2);
  const result = await (await engine.resume(id)).done;
  assert.equal(result.status, 'completed');
  assert.equal(result.graphs![0].nodes[0].action?.disposition, 'released');
  const competingKey = await competitor.receive('effect');
  assert.notEqual(competingKey, key);
  competitor.child.send({ release: true });
  assert.equal(await competitor.receive('done'), 'completed');
  assert.equal((await (await engine.resume(id)).done).status, 'completed');
  const events = readFileSync(join(root, 'effects.jsonl'), 'utf8').trim().split('\n').map(line => JSON.parse(line));
  const expected = [...['execute', 'effect', 'reconcile'].map(type => ({ type, key })),
    ...['execute', 'effect', 'return'].map(type => ({ type, key: competingKey }))];
  assert.deepEqual(events, expected);
  return { expected, actual: events, trace: { signal: 'SIGKILL', queued, original: id, competitor: waitingId, commits: chronology(result) } };
}, round);

for (const [caseId, variant, targets, shared, rounds] of [
  ['LK01', 'A-first', ['alias-a', 'alias-b'], false, 10], ['LK01', 'B-first', ['alias-b', 'alias-a'], false, 10],
  ['LK02', 'distinct-slots', ['alias-a', 'independent'], true, 1], ['LK02', 'frozen-shared-read', ['read:alias-a', 'read:alias-b'], true, 1],
  ['LK02', 'distinct-worktrees', ['write:physical', 'write:independent'], true, 1],
  ['LK02', 'same-worktree-write', ['write:physical', 'write:physical'], false, 10],
  ['LK02', 'overlapping-parent-gpu', ['write:alias-parent-0', 'write:alias-parent-1'], false, 10]
] as const) for (let round = 1; round <= rounds; round++) matrix(caseId, variant, async t => {
  const root = temp(t), a = join(root, 'a'), b = join(root, 'b');
  initializeGraphCoordination(coordination(root));
  const first = worker(t, a, 'hold', root, targets[0]);
  const idA = await first.receive('run'), keyA = await first.receive('effect');
  const second = worker(t, b, 'hold', root, targets[1]);
  const idB = await second.receive('run');
  let keyB;
  if (shared) {
    keyB = await second.receive('effect');
    assert.deepEqual(externalEvents(root).map(e => e.type), ['execute', 'effect', 'execute', 'effect']);
    first.child.send({ release: true }); second.child.send({ release: true });
  } else {
    await until(() => coordinatedRows(root, idB), rows => rows[0]?.status === 'queued', 'second process queued');
    assert.deepEqual(externalEvents(root).map(e => e.type), ['execute', 'effect']);
    first.child.send({ release: true });
    keyB = await second.receive('effect');
    second.child.send({ release: true });
  }
  assert.equal(await first.receive('done'), 'completed');
  assert.equal(await second.receive('done'), 'completed');
  assert.equal((await first.exit).code, 0); assert.equal((await second.exit).code, 0);
  assert.notEqual(keyA, keyB);
  const actualEvents = externalEvents(root);
  let active = 0, peak = 0;
  for (const event of actualEvents) {
    if (event.type === 'effect') peak = Math.max(peak, ++active);
    if (event.type === 'return') active--;
  }
  const expected = { peak: shared ? 2 : 1, active: 0, completed: 2 };
  const actual = { peak, active, completed: coordinatedRows(root).filter(row => row.status === 'released').length };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { events: actualEvents, runIds: [idA, idB], pid: [first.child.pid ?? 0, second.child.pid ?? 0] } };
}, round);

for (const [id, variant, boundary] of [
  ['RC01', 'prepared-no-grant', 'prepared'], ['RC01', 'grant-no-intent', 'grant'], ['RC01', 'authorization-unproven', 'grant'],
  ['RC02', 'intent-before-execute-absent', 'intent'], ['RC04', 'receipt-before-release', 'receipt'],
  ['RC04', 'release-before-settlement', 'release'], ['RC04', 'verified-before-graph-return', 'verified']
] as const) for (let round = 1; round <= 10; round++) matrix(id, variant, async t => {
  const root = temp(t), directory = join(root, 'runs');
  initializeGraphCoordination(coordination(root));
  const original = worker(t, directory, boundary, root, 'alias-target');
  const run = await original.receive(boundary);
  assert.equal(original.child.kill('SIGKILL'), true);
  assert.deepEqual(await original.exit, { code: null, signal: 'SIGKILL' });
  const options = { ...scripted(), directory, workflows: [publication(root)], coordination: coordination(root) };
  const engine = new Workflows(options);
  const before = await engine.status(run);
  const ledger = coordinatedRows(root, run);
  const stored = node(before, 'write')!;
  const beforeEffects = externalEvents(root);
  if (id === 'RC01') {
    assert.ok(stored.action?.key, 'action preparation must already be durable');
    assert.equal(stored.action?.authorization, undefined); assert.equal(stored.action?.receipt, undefined);
    assert.equal(ledger[0]?.status, boundary === 'prepared' ? undefined : 'granted');
    assert.deepEqual(beforeEffects, []);
  } else if (id === 'RC02') {
    assert.equal(stored.action?.authorization, ledger[0]?.authorization); assert.equal(stored.action?.receipt, undefined);
    assert.deepEqual(beforeEffects, []);
  } else {
    assert.ok(stored.action?.receipt?.safe);
    assert.equal(ledger[0]?.status, boundary === 'receipt' ? 'granted' : 'released');
    assert.deepEqual(beforeEffects.map(e => e.type), ['execute', 'effect', 'return']);
    assert.equal(stored.status, boundary === 'verified' ? 'verified' : 'running');
    assert.notEqual(before.graphs![0].complete, true);
  }
  if (variant === 'authorization-unproven') {
    const changed = new Workflows({ ...options, coordination: { ...options.coordination, domain: 'other' } });
    await assert.rejects(async () => (await changed.resume(run)).done, /coordination|definition changed/i);
    assert.deepEqual(externalEvents(root), []);
    assert.deepEqual(coordinatedRows(root, run), ledger);
    return { expected: [], actual: externalEvents(root), trace: ['held', run, ledger] };
  }
  const result = await (await engine.resume(run)).done;
  const expected = { outcome: id === 'RC02' ? 'blocked' : 'completed', events: id === 'RC02' ? ['reconcile'] : ['execute', 'effect', 'return'],
    ledger: id === 'RC02' ? 'quarantined' : 'released' };
  const audit = externalEvents(root);
  const actual = { outcome: result.status, events: audit.map(e => e.type), ledger: coordinatedRows(root, run)[0]?.status };
  assert.deepEqual(actual, expected);
  assert.ok(audit.every(e => e.key === stored.action?.key));
  assert.equal((await (await engine.resume(run)).done).status, expected.outcome);
  assert.deepEqual(externalEvents(root), audit);
  return { expected, actual, trace: { signal: 'SIGKILL', original: run, before: [beforeEffects, ledger], after: chronology(result) } };
}, round);

for (const [variant, workerMode] of [['B-generating', 'sibling'], ['B-answered-before-verify', 'B-answered'],
  ['B-after-last-decision', 'B-last-decision']] as const) for (let round = 1; round <= 10; round++) matrix('RC06', variant, async t => {
  const directory = temp(t);
  const original = worker(t, directory, workerMode);
  const middle = workerMode === 'sibling' ? await original.receive('run') : await original.receive(workerMode);
  if (workerMode === 'sibling') await original.receive('entered', 'B');
  assert.equal(original.child.kill('SIGKILL'), true);
  assert.equal((await original.exit).signal, 'SIGKILL');
  const script = workerMode === 'B-answered' ? scripted() : scripted(reply(workerMode === 'sibling' ? 'OK' : 'still bad'));
  const flow = workerMode === 'sibling' ? branches('', undefined, false, true) : retryAfterSibling();
  const engine = new Workflows({ ...script, directory, workflows: [flow] });
  const before = await engine.status(middle);
  assert.equal(node(before, 'A')?.status, 'verified');
  assert.equal(before.turns.filter(t => t.graph?.node === 'A').length, 1);
  const result = await (await engine.resume(middle)).done;
  assert.deepEqual(result.turns.slice(0, before.turns.length), before.turns);
  const expected = { calls: workerMode === 'B-answered' ? 0 : 1, sibling: 1, status: workerMode === 'B-last-decision' ? 'blocked' : 'completed' };
  const actual = { calls: script.faux.state.callCount, sibling: result.turns.filter(t => t.graph?.node === 'A').length, status: result.status };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { statusBefore: node(before, 'B')!.status, turns: result.turns.map(t => [t.task, t.graph?.phase ?? '', t.graph?.attempt ?? 0]),
    events: chronology(result) } };
}, round);

for (const variant of ['writer-before-later-readers', 'cancel-queued', 'kill-queued'] as const)
  for (let round = 1; round <= 10; round++) matrix('LK04', variant, async t => {
    const root = temp(t), runs = join(root, 'runs'), cfg = coordination(root);
    initializeGraphCoordination(cfg);
    const reader = worker(t, runs, 'hold', root, 'read:alias-a', root);
    const first = await reader.receive('effect');
    const writer = worker(t, runs, variant === 'cancel-queued' ? variant : 'hold', root, 'write:alias-b', runs);
    const writerId = await writer.receive('run');
    const queued = await until(() => coordinatedRows(root, writerId), rows => rows[0]?.status === 'queued', 'writer waiting');
    const later = worker(t, runs, 'hold', root, 'read:alias-a', runs);
    const laterId = await later.receive('run');
    await until(() => coordinatedRows(root, laterId), rows => rows[0]?.status === 'queued', 'later reader does not overtake');
    assert.deepEqual(externalEvents(root), ['execute', 'effect'].map(type => ({ type, key: first })));
    let withdrawalBusy = 0;
    if (variant === 'kill-queued') {
      const owner = new Workflows({ ...scripted(), directory: runs, workflows: [publication(root)], coordination: cfg });
      await assert.rejects(owner.withdrawGraphQueue(writerId), /in use/);
      assert.equal(writer.child.kill('SIGKILL'), true);
      assert.equal((await writer.exit).signal, 'SIGKILL');
      assert.deepEqual(coordinatedRows(root, writerId), queued);
      assert.equal(queued[0].authorization, null);
      const lock = worker(t, join(root, 'ledger-lock'), 'ledger-busy', root);
      assert.equal(await lock.receive('locked'), 'write-transaction');
      const withdraw = Coordinator.prototype.withdraw;
      const spy = t.mock.method(Coordinator.prototype, 'withdraw', function (this: Coordinator, ...args: Parameters<typeof withdraw>) {
        try { return withdraw.apply(this, args); }
        catch (error) { if (coordinationBusy(error)) withdrawalBusy++; throw error; }
      });
      try {
        const removing = owner.withdrawGraphQueue(writerId);
        await Promise.race([until(() => withdrawalBusy, hits => hits >= 2, 'withdrawal observes real contention'),
          removing.then(() => assert.fail('withdrawal settled while the independent SQLite transaction was held'))]);
        assert.deepEqual(coordinatedRows(root, writerId), queued);
        assert.deepEqual(externalEvents(root), ['execute', 'effect'].map(type => ({ type, key: first })));
        lock.child.send({ key: 'write-transaction' });
        await lock.receive('released'); assert.equal((await lock.exit).code, 0);
        assert.equal(await removing, 1);
        assert.equal(await owner.withdrawGraphQueue(writerId), 0);
      } finally { spy.mock.restore(); }
    } else if (variant === 'cancel-queued') {
      writer.child.send({ cancel: true });
      assert.equal(await writer.receive('done'), 'blocked'); assert.equal((await writer.exit).code, 0);
    } else {
      reader.child.send({ release: true });
      const writeKey = await writer.receive('effect');
      assert.equal(writeKey, queued[0].key);
      assert.equal(coordinatedRows(root, laterId)[0].status, 'queued');
      writer.child.send({ release: true });
      assert.equal(await writer.receive('done'), 'completed'); assert.equal((await writer.exit).code, 0);
    }
    const last = await later.receive('effect');
    if (variant !== 'writer-before-later-readers') {
      assert.deepEqual(coordinatedRows(root, writerId), []);
      assert.equal(coordinatedRows(root).find(row => row.key === first)?.status, 'granted');
      reader.child.send({ release: true });
    }
    later.child.send({ release: true });
    assert.equal(await reader.receive('done'), 'completed'); assert.equal((await reader.exit).code, 0);
    assert.equal(await later.receive('done'), 'completed'); assert.equal((await later.exit).code, 0);
    const events = externalEvents(root);
    const actual = events.filter(e => e.type === 'execute').map(e => e.key);
    const expected = variant === 'writer-before-later-readers' ? [first, queued[0].key, last] : [first, last];
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { events, ledger: coordinatedRows(root), queued: queued[0], signal: writer.child.signalCode, withdrawalBusy } };
  }, round);
