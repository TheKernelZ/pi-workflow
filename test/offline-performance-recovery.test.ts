import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { join } from 'node:path';
import type { TestContext } from 'node:test';
import { Workflows, initializeGraphCoordination, type GraphActionBinding } from '../src/index.ts';
import { OfflineTarget, object } from '../examples/offline/support.ts';
import { offlinePerformance, startPerformanceAfter } from '../examples/offline/performance.ts';
import { coordinatedRows } from './graph-process.ts';
import { chronology, matrix, node, nodeWhen, until } from './matrix-support.ts';
import { performanceBox, performanceFixture, waitKey } from './offline-performance-worker.ts';
import { scripted, temp } from './support.ts';

type Event = { type: string; id?: string; key?: string; binding?: GraphActionBinding; status?: string };
function child(t: TestContext, root: string, mode: string, input = '') {
  const p = fork(new URL('./offline-performance-worker.ts', import.meta.url), [root, mode, input], { cwd: root, stdio: ['ignore', 'ignore', 'inherit', 'ipc'] });
  const events: Event[] = []; p.on('message', (item: Event) => events.push(item));
  const exit = new Promise<{ code: number | null; signal: string | null }>(accept => p.once('exit', (code, signal) => accept({ code, signal })));
  t.after(async () => { p.kill('SIGKILL'); await exit; });
  return { p, exit, receive: async (type: string) => (await until(() => {
    const event = events.find(m => m.type === type);
    if (!event && (p.exitCode !== null || p.signalCode !== null)) throw new Error(`Child ${mode} exited before ${type}`);
    return event;
  }, Boolean, `${mode}/${type}`))! };
}
function fixture(t: TestContext) {
  const root = temp(t), target = new OfflineTarget(join(root, 'external.sqlite')), cfg = performanceBox(root);
  t.after(() => target.close()); target.seed('best', 'parent'); initializeGraphCoordination(cfg);
  const forRun = (directory: string, flow: ReturnType<typeof offlinePerformance>) => new Workflows({ ...scripted(), directory: join(root, directory), coordination: cfg, workflows: [flow] });
  return { root, target, forRun };
}
for (const variant of ['exit-after-A', 'recovery-unknown'] as const)
  for (let round = 1; round <= 10; round++) matrix('PX02', variant, async t => {
    const { root, target, forRun } = fixture(t);
    const external = child(t, root, 'hold-A');
    const { id } = await external.receive('run'), { binding } = await external.receive('in-A');
    assert.equal(binding!.runId, id);
    assert.deepEqual(target.activity().filter(e => e.key === binding!.key).map(e => e.phase), ['execute', 'A']);
    assert.equal(target.pairStatus(binding!.key), 'A');
    assert.equal(external.p.kill('SIGKILL'), true); assert.equal((await external.exit).signal, 'SIGKILL');
    const ledger = coordinatedRows(root, id).find(row => row.key === binding!.key)!; assert.equal(ledger.authorization, binding!.authorization); assert.equal(ledger.status, 'granted');
    const f2 = offlinePerformance({ ...performanceFixture, candidate: 'competitor', approve: false }, target);
    const w2 = forRun('other', f2), attempt = await w2.start(f2.name, 'same physical slot');
    await w2.respond(attempt.id, waitKey(await attempt.done, 'P09'), { type: 'approve' });
    const inFlight = await w2.resume(attempt.id);
    const queued = await nodeWhen(w2, inFlight, 'P09', 'queued');
    const competingKey = node(queued, 'P09')!.action!.key;
    assert.equal(target.activity().some(e => e.key === competingKey), false);
    const known = variant === 'exit-after-A';
    if (known) {
      const witness = child(t, root, 'restore', JSON.stringify(binding));
      assert.equal((await witness.receive('witness')).key, binding!.key); assert.equal((await witness.exit).code, 0);
      assert.equal(coordinatedRows(root, id).find(row => row.key === binding!.key)?.status, 'granted', 'witness does not itself unlock the slot');
    }
    const reopen = child(t, root, 'resume-A', id!);
    assert.equal((await reopen.receive('done')).status, 'blocked'); assert.equal((await reopen.exit).code, 0);
    const old = forRun('original', offlinePerformance(performanceFixture, target));
    const stored = await old.status(id!), acted = node(stored, 'P09')!.action!;
    assert.equal(acted.key, binding!.key); assert.equal(acted.authorization, binding!.authorization);
    assert.deepEqual((await (await old.resume(id!)).done).graphs, stored.graphs);
    if (known) {
      assert.equal((await inFlight.done).status, 'blocked');
      const outcome = object(acted.receipt!.output);
      assert.equal(outcome.B, false); assert.equal(outcome.restored, true);
    } else {
      assert.equal(acted.receipt, undefined);
      assert.equal(coordinatedRows(root, attempt.id).find(row => row.key === competingKey)?.status, 'queued');
      await w2.pause(attempt.id);
    }
    const activity = target.activity(), expected = { attempts: ['execute', 'A', ...(known ? ['witness-restored'] : []), 'reconcile'],
      allocation: known ? 'released' : 'quarantined', competitor: known, best: 'parent' };
    const actual = { attempts: activity.filter(row => row.key === binding!.key).map(row => row.phase),
      allocation: coordinatedRows(root, id).find(row => row.key === binding!.key)!.status, competitor: activity.some(row => row.key === competingKey && row.phase === 'execute'), best: String(target.ref('best')) };
    assert.deepEqual(actual, expected);
    assert.equal(activity.some(row => row.key === binding!.key && row.phase === 'B'), false);
    if (known) assert.ok(activity.findIndex(row => row.key === binding!.key && row.phase === 'reconcile') < activity.findIndex(row => row.key === competingKey && row.phase === 'execute'));
    return { expected, actual, trace: { key: binding!.key, authorization: binding!.authorization, oldPid: external.p.pid!, newPid: reopen.p.pid!,
      activity, events: chronology(stored), ledger: coordinatedRows(root) } };
  }, round);

matrix('PX06', 'restart', async t => {
  const { root, target, forRun } = fixture(t);
  const first = child(t, root, 'hold-promotion'), waiting = await first.receive('promotion-wait');
  assert.equal((await first.exit).code, 0);
  const replacement = child(t, root, 'resume-promotion', waiting.id!);
  const reopened = await replacement.receive('reopen');
  assert.equal(reopened.id, waiting.id); assert.equal(reopened.key, waiting.key);
  const done = await replacement.receive('done'); assert.equal((await replacement.exit).code, 0);
  const w = forRun('original', offlinePerformance(performanceFixture, target));
  const records = await w.status(waiting.id!), activity = target.activity();
  await (await w.resume(waiting.id!)).done;
  assert.deepEqual(target.activity(), activity);
  const expected = { sameRun: true, sameApproval: true, newProcess: true, pair: 1, writes: 1, best: 'trial', status: 'completed' };
  const actual = { sameRun: done.id === waiting.id, sameApproval: reopened.key === waiting.key, newProcess: first.p.pid !== replacement.p.pid,
    pair: activity.filter(e => e.target === 'physical-slot' && e.phase === 'execute').length,
    writes: activity.filter(e => e.target === 'experiment' && e.phase === 'execute').length, best: String(target.ref('best')), status: records.status };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { pids: [first.p.pid!, replacement.p.pid!], run: records.id, events: chronology(records), external: activity } };
});

matrix('PX06', 'P12-before-next', async t => {
  const { target, forRun } = fixture(t), committed = Promise.withResolvers<void>(), deliver = Promise.withResolvers<void>();
  const current = offlinePerformance(performanceFixture, target, { afterPromotionWrite: async () => { committed.resolve(); await deliver.promise; } });
  const next: typeof performanceFixture = { ...performanceFixture, parent: 'trial', candidate: 'next' };
  const following = offlinePerformance(next, target), a = forRun('first', current), b = forRun('next', following);
  const first = await a.start(current.name, 'first');
  await a.respond(first.id, waitKey(await first.done, 'P09'), { type: 'approve' });
  const before = await (await a.resume(first.id)).done;
  await assert.rejects(() => startPerformanceAfter(a, first.id, b, next, target), /not durably promoted/);
  assert.deepEqual(await b.list(), []);
  await a.respond(first.id, waitKey(before, 'P12'), { type: 'approve' });
  const promoting = await a.resume(first.id);
  try {
    await Promise.race([committed.promise, promoting.done.then(() => assert.fail('Committed P12 must still await delivery'))]);
    assert.equal(target.ref('best'), 'trial');
    await assert.rejects(() => startPerformanceAfter(a, first.id, b, next, target), /not durably promoted/);
    assert.deepEqual(await b.list(), [], 'an external write alone must not create the next experiment');
    deliver.resolve(); const prepared = await promoting.done;
    const after = await startPerformanceAfter(a, first.id, b, next, target), nextWait = await after.done;
    const expected = { first: 'completed', newRuns: 1, gate: 'approval', best: 'trial', pairs: 1 };
    const actual = { first: prepared.status, newRuns: (await b.list()).length, gate: node(nextWait, 'P09')!.wait!.kind,
      best: String(target.ref('best')), pairs: target.activity().filter(e => e.target === 'physical-slot' && e.phase === 'execute').length };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { previous: chronology(prepared), subsequent: chronology(nextWait), activity: target.activity() } };
  } finally { deliver.resolve(); await promoting.done.catch(() => {}); }
});
