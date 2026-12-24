import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import type { TestContext } from 'node:test';
import { initializeGraphCoordination } from '../src/index.ts';
import { OfflineTarget, offlineOwnership } from '../examples/offline/support.ts';
import { coordinatedRows } from './graph-process.ts';
import { matrix, until } from './matrix-support.ts';
import { routeCoordination } from './offline-ownership-worker.ts';
import { temp } from './support.ts';

type Event = { type: string; run?: string; engine?: string; intent?: boolean; id?: string; key?: string; status?: string; format?: string };
function fixture(t: TestContext) {
  const root = temp(t), db = new DatabaseSync(join(root, 'routes.sqlite'), { timeout: 500 });
  db.exec('PRAGMA journal_mode=WAL; CREATE TABLE legacy_writes (caller TEXT PRIMARY KEY, key TEXT NOT NULL) STRICT;');
  const routes = offlineOwnership(db), sink = new OfflineTarget(join(root, 'dispatch.sqlite'));
  initializeGraphCoordination(routeCoordination(root));
  t.after(() => { db.close(); sink.close(); });
  function launch(mode: string, caller: string, domain: 'DX' | 'FX' | 'PX' = 'DX') {
    const child = fork(new URL('./offline-routing-worker.ts', import.meta.url), [root, mode, caller, domain],
      { cwd: root, stdio: ['ignore', 'ignore', 'inherit', 'ipc'] });
    const events: Event[] = [];
    child.on('message', (event: Event) => events.push(event));
    const exit = new Promise<{ code: number | null; signal: string | null }>(resolve => child.once('exit', (code, signal) => resolve({ code, signal })));
    t.after(async () => { child.kill('SIGKILL'); await exit; });
    return { child, events, exit, wait: async (type: string) => (await until(() => {
      const item = events.find(e => e.type === type);
      if (!item && (child.exitCode !== null || child.signalCode !== null)) throw new Error(`${mode} exited before ${type}`);
      return item;
    }, Boolean, `${caller}/${mode}/${type}`))! };
  }
  const legacy = () => db.prepare('SELECT caller,key FROM legacy_writes ORDER BY caller').all().map(row => ({ caller: String(row.caller), key: String(row.key) }));
  return { root, routes, sink, launch, legacy };
}

for (let round = 1; round <= 10; round++) {
  matrix('GT03', 'crash-after-registration-before-dispatch', async t => {
    const { root, routes, sink, launch, legacy } = fixture(t);
    const first = launch('before-dispatch', 'same'); const registered = await first.wait('route');
    assert.deepEqual(routes.inspect('DX', 'same'), { engine: 'graph-v1', run: registered.run, intent: false, workflow: null });
    assert.deepEqual(sink.activity(), []); assert.deepEqual(coordinatedRows(root), []);
    assert.equal(first.child.kill('SIGKILL'), true); assert.equal((await first.exit).signal, 'SIGKILL');
    routes.disable('DX');
    assert.equal(routes.claimDispatch('DX', 'same', 'legacy', registered.run!), false);
    const second = launch('run', 'same'), checked = await second.wait('route'), done = await second.wait('done');
    assert.equal((await second.exit).code, 0);
    const rec = routes.inspect('DX', 'same')!, activity = sink.activity();
    const expected = { runSame: true, checkedBeforeIntent: true, journalBound: true, status: 'completed', graph: 1, legacy: 0 };
    const actual = { runSame: rec.run === registered.run && checked.run === registered.run, checkedBeforeIntent: !checked.intent,
      journalBound: rec.workflow === done.id, status: done.status, graph: activity.filter(e => e.phase === 'execute').length, legacy: legacy().length };
    assert.deepEqual(actual, expected);
    assert.equal(routes.claimDispatch('DX', 'same', 'graph-v1', rec.run), false);
    const third = launch('resume', 'same'); assert.equal((await third.wait('done')).id, done.id); assert.equal((await third.exit).code, 0);
    assert.deepEqual(sink.activity(), activity);
    return { expected, actual, trace: { registered, checked, done, pids: [first.child.pid!, second.child.pid!, third.child.pid!], activity } };
  }, round);

  matrix('GT03', 'coexistence-roll-back', async t => {
    const { routes, sink, launch, legacy } = fixture(t);
    routes.disable('FX');
    const old = launch('pending', 'prior-legacy', 'FX'), fresh = launch('pending', 'prior-graph');
    const oldWait = await old.wait('wait'), graphWait = await fresh.wait('wait');
    assert.deepEqual(await Promise.all([old.exit, fresh.exit]), [{ code: 0, signal: null }, { code: 0, signal: null }]);
    assert.deepEqual(legacy(), []); assert.deepEqual(sink.activity(), []);
    routes.disable('DX');
    const oldReopen = launch('resume', 'prior-legacy', 'FX');
    const oldDone = await oldReopen.wait('done'); assert.equal((await oldReopen.exit).code, 0);
    // Both original journals existed before rollback; here each reaches its own terminal receipt before the next write.
    const graphReopen = launch('resume', 'prior-graph');
    const graphDone = await graphReopen.wait('done'); assert.equal((await graphReopen.exit).code, 0);
    const post = launch('run', 'post-rollback');
    const postDone = await post.wait('done'); assert.equal((await post.exit).code, 0);
    const unrelated = launch('run', 'other-domain', 'PX');
    const otherDone = await unrelated.wait('done'); assert.equal((await unrelated.exit).code, 0);
    const activity = sink.activity(), legacyActivity = legacy();
    const expected = { same: [true, true], formats: ['legacy', 'graph-v1', 'legacy', 'graph-v1'], statuses: Array(4).fill('completed') as string[],
      graph: 2, legacy: ['post-rollback', 'prior-legacy'] };
    const all = [oldDone, graphDone, postDone, otherDone];
    const actual = { same: [oldWait.id === oldDone.id, graphWait.id === graphDone.id], formats: all.map(e => e.format), statuses: all.map(e => e.status),
      graph: activity.filter(e => e.phase === 'execute').length, legacy: legacyActivity.map(row => row.caller) };
    assert.deepEqual(actual, expected);
    assert.equal((await oldReopen.wait('wait')).key, oldWait.key);
    assert.equal((await graphReopen.wait('wait')).key, graphWait.key);
    return { expected, actual, trace: { oldWait, graphWait, all, activity, legacy: legacyActivity } };
  }, round);

  matrix('GT03', 'unresolved-write-isolated', async t => {
    const { root, routes, sink, launch, legacy } = fixture(t);
    const first = launch('interrupt', 'original'), intent = await first.wait('intent');
    const binding = routes.inspect('DX', 'original')!;
    assert.equal(binding.workflow, intent.id); assert.equal(binding.intent, true);
    assert.equal(first.child.kill('SIGKILL'), true); assert.equal((await first.exit).signal, 'SIGKILL');
    routes.disable('DX');
    const reopen = launch('resume', 'original'), stopped = await reopen.wait('done'); assert.equal((await reopen.exit).code, 0);
    const fallback = launch('run', 'fallback'), alt = await fallback.wait('done'); assert.equal((await fallback.exit).code, 0);
    const graph = launch('contender', 'other', 'PX'), queued = await graph.wait('queued'); assert.equal((await graph.exit).code, 0);
    const activity = sink.activity(), rows = coordinatedRows(root);
    const expected = { original: 'blocked', fallback: 'blocked', queued: 'queued', graph: ['execute', 'entered', 'reconcile'], legacy: 0, allocation: 'quarantined', same: true };
    const actual = { original: stopped.status, fallback: alt.status, queued: queued.status, graph: activity.map(e => e.phase), legacy: legacy().length,
      allocation: rows.find(row => row.key === intent.key)?.status, same: stopped.id === intent.id && routes.inspect('DX', 'original')!.engine === 'graph-v1' };
    assert.deepEqual(actual, expected);
    assert.ok(activity.every(row => row.key === intent.key));
    assert.equal(rows.find(row => row.key === intent.key)?.owner, intent.id);
    assert.equal(rows.find(row => row.key === queued.key), undefined, 'pause withdrew only the contender queue ticket');
    return { expected, actual, trace: { intent, stopped, alt, queued, activity, ledger: rows } };
  }, round);
}
