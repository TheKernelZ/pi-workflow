import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { initializeGraphCoordination } from '../src/index.ts';
import { OfflineTarget, offlineOwnership } from '../examples/offline/support.ts';
import { routeCoordination } from './offline-ownership-worker.ts';
import { coordinatedRows } from './graph-process.ts';
import { matrix, until } from './matrix-support.ts';
import { temp } from './support.ts';

for (let round = 1; round <= 10; round++) matrix('GT03', 'same-key-concurrent', async t => {
  const root = temp(t), external = new OfflineTarget(join(root, 'dispatch.sqlite'));
  const registry = new DatabaseSync(join(root, 'routes.sqlite'), { timeout: 500 });
  t.after(() => { external.close(); registry.close(); });
  registry.exec('PRAGMA journal_mode=WAL'); const routes = offlineOwnership(registry);
  initializeGraphCoordination(routeCoordination(root));
  type Event = { type: string; engine?: string; run?: string; first?: boolean; id?: string; proof?: string };
  const branches = ['one', 'two'].map(entry => {
    const child = fork(new URL('offline-ownership-worker.ts', import.meta.url), [root, entry, 'same-request'], { cwd: root, stdio: ['ignore', 'ignore', 'inherit', 'ipc'] });
    const events: Event[] = [];
    const exit = new Promise<number | null>(accept => child.once('exit', accept));
    child.on('message', (event: Event) => events.push(event));
    t.after(async () => { child.kill('SIGKILL'); await exit; });
    return { child, events, exit };
  });
  await until(() => branches.every(b => b.events[0]?.type === 'ready'), value => value, 'two independent entry processes at receipt barrier');
  assert.equal(external.activity().length, 0);
  for (const entry of round % 2 ? branches : [...branches].reverse()) entry.child.send('assign');
  assert.deepEqual(await Promise.all(branches.map(b => b.exit)), [0, 0]);
  const messages = branches.flatMap(b => b.events), assigned = messages.filter(m => m.type === 'assignment');
  const saved = registry.prepare('SELECT run FROM ownership').all();
  const done = messages.filter(m => m.type === 'completed');
  assert.equal(routes.inspect('DX', 'same-request')?.workflow, done[0]?.id);
  const expected = { assignments: 2, owners: 1, winners: 1, graphRuns: 1, dispatches: 1, accepted: 1 };
  const actual = { assignments: assigned.length, owners: new Set(assigned.map(m => m.run)).size,
    winners: assigned.filter(m => m.first).length, graphRuns: done.length,
    dispatches: external.activity().filter(row => row.phase === 'execute').length, accepted: coordinatedRows(root).filter(row => row.status === 'released').length };
  assert.deepEqual(actual, expected);
  assert.ok(assigned.every(m => m.engine === 'graph-v1' && m.run === saved[0].run));
  assert.match(done[0].proof!, /^[a-f\d]{64}$/);
  return { expected, actual, trace: { owner: String(saved[0].run), entries: messages.map(m => [m.type, m.run ?? m.id ?? '', m.first ?? false]),
    external: external.activity(), ledger: coordinatedRows(root) } };
}, round);
