import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { chmodSync, copyFileSync, existsSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { Coordinator, coordinationBusy } from '../src/coordination.ts';
import { checked } from '../src/paths.ts';
import { GraphControl } from '../src/graph-observe.ts';
import { clearGraphIsolation, initializeGraphCoordination, Workflows, type GraphCoordination } from '../src/index.ts';
import { coordinatedRows, externalEvents, worker } from './graph-process.ts';
import { coordination, publication } from './graph-worker.ts';
import { chronology, matrix, node, until } from './matrix-support.ts';
import { scripted, temp } from './support.ts';

const dbName = 'coordination-v1.sqlite';

for (const variant of ['opposite-AB-BA', 'third-holds-B-free-C'] as const)
  for (let round = 1; round <= 10; round++) matrix('LK03', variant, async t => {
    const root = temp(t);
    initializeGraphCoordination(coordination(root));
    const trace: string[] = [];
    async function start(cwd: string, target: string) {
      const proc = worker(t, join(root, cwd), 'hold', root, target);
      const id = await proc.receive('run');
      return { ...proc, id, target };
    }
    const holder = variant === 'third-holds-B-free-C' ? await start('holder', 'write:B') : undefined;
    if (holder) trace.push(await holder.receive('effect'));
    const targets = round % 2 ? ['write:A+B', 'write:B+A'] : ['write:B+A', 'write:A+B'];
    const first = await start('first', targets[0]);
    if (!holder) trace.push(await first.receive('effect'));
    else await until(() => coordinatedRows(root, first.id), rows => rows[0]?.status === 'queued', 'first complete set queued');
    const second = await start('second', targets[1]);
    await until(() => coordinatedRows(root, second.id), rows => rows[0]?.status === 'queued', 'reversed complete set queued');
    const rows = coordinatedRows(root);
    const queued = rows.filter(row => row.status === 'queued');
    assert.deepEqual(queued.map(row => row.owner), holder ? [first.id, second.id] : [second.id]);
    assert.ok(queued.every(row => row.authorization === null));
    const db = new DatabaseSync(join(root, dbName), { readOnly: true });
    const counts = queued.map(row => Number(db.prepare('SELECT COUNT(*) AS n FROM claims WHERE operation=?').get(row.key)?.n));
    db.close();
    assert.deepEqual(counts, queued.map(() => 2));
    assert.deepEqual(externalEvents(root).filter(row => row.type === 'effect').map(row => row.key), trace);
    if (holder) {
      const independent = await start('independent', 'write:C');
      trace.push(await independent.receive('effect'));
      assert.deepEqual(coordinatedRows(root).filter(row => row.status === 'queued'), queued);
      independent.child.send({ release: true });
      assert.equal(await independent.receive('done'), 'completed'); assert.equal((await independent.exit).code, 0);
      holder.child.send({ release: true });
      trace.push(await first.receive('effect'));
      assert.equal(await holder.receive('done'), 'completed'); assert.equal((await holder.exit).code, 0);
    }
    assert.equal(coordinatedRows(root, second.id)[0].status, 'queued');
    first.child.send({ release: true }); trace.push(await second.receive('effect'));
    second.child.send({ release: true });
    for (const proc of [first, second]) {
      assert.equal(await proc.receive('done'), 'completed'); assert.equal((await proc.exit).code, 0);
    }
    const events = externalEvents(root);
    assert.deepEqual(events.filter(e => e.type === 'execute').map(e => e.key), trace);
    const expected = { effects: holder ? 4 : 2, released: holder ? 4 : 2, overlapAB: false };
    const actual = { effects: events.filter(e => e.type === 'effect').length,
      released: coordinatedRows(root).filter(row => row.status === 'released').length,
      overlapAB: events.findIndex(e => e.key === trace.at(-2) && e.type === 'return') >
        events.findIndex(e => e.key === trace.at(-1) && e.type === 'effect') };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { requests: targets, queued, claimCounts: counts, events } };
  }, round);

for (const variant of ['crash-live-external', 'heartbeat-expired', 'stale-release', 'late-receipt'] as const)
  for (let round = 1; round <= 10; round++) matrix('LK05', variant, async t => {
    const root = temp(t), cfg = coordination(root), runs = join(root, 'original');
    initializeGraphCoordination(cfg);
    const ledger = new Coordinator(cfg);
    const unrelated = [{ key: 'independent', mode: 'write' }] as const;
    const hold = ledger.acquire('unrelated-old', 'other-owner', unrelated);
    ledger.finish('unrelated-old', 'other-owner', unrelated, hold.authorization!, false);
    const original = worker(t, runs, 'remote', root, 'alias-a');
    const id = await original.receive('run'), key = await original.receive('effect');
    const old = coordinatedRows(root, id)[0];
    assert.equal(old.status, 'granted'); assert.equal(old.key, key);
    const remote = worker(t, join(root, 'remote'), 'independent-external', root, JSON.stringify(old));
    assert.equal(await remote.receive('remote-live'), key);
    assert.equal(original.child.kill('SIGKILL'), true); assert.equal((await original.exit).signal, 'SIGKILL');
    // The independent process, unlike the original run, is still alive and has not acknowledged a stop.
    assert.equal(remote.child.exitCode, null);
    const at = variant === 'heartbeat-expired' ? 3_600_000 : 1_800_000;
    const engine = new Workflows({ ...scripted(), directory: runs, workflows: [publication(root, 'remote')], coordination: cfg, now: () => at });
    const before = await engine.status(id), beforeNode = node(before, 'write')!;
    assert.ok(beforeNode.action?.authorization && beforeNode.action.receipt === undefined);
    if (variant === 'heartbeat-expired') assert.ok(at > beforeNode.deadline! + 120_000);
    const competitor = worker(t, join(root, 'competitor'), 'hold', root, 'alias-b');
    const waiting = await competitor.receive('run');
    const queued = await until(() => coordinatedRows(root, waiting), rows => rows[0]?.status === 'queued', 'original grant not stolen');
    assert.deepEqual(coordinatedRows(root, id), [old]);
    assert.deepEqual(externalEvents(root), ['execute', 'effect'].map(type => ({ type, key })));
    const blocked = await (await engine.resume(id)).done;
    const record = node(blocked, 'write')!.action!;
    assert.equal(blocked.status, 'blocked'); assert.equal(record.disposition, 'quarantined');
    const proof = { key, owner: id, authorization: old.authorization!, claims: record.claims, proof: 'external-stopped' };
    assert.throws(() => clearGraphIsolation(cfg, proof), /trusted isolation clearance/);
    assert.deepEqual(coordinatedRows(root, waiting), queued);
    remote.child.send({ key });
    assert.equal(await remote.receive('remote-stopped'), key); assert.equal((await remote.exit).code, 0);
    const settled = await (await engine.resume(id)).done;
    assert.deepEqual(settled, blocked);
    assert.deepEqual(coordinatedRows(root, waiting), queued);
    assert.throws(() => clearGraphIsolation(cfg, { ...proof, authorization: old.authorization! + 1 }), /trusted isolation clearance/);
    clearGraphIsolation(cfg, proof);
    const newKey = await competitor.receive('effect');
    const grant = coordinatedRows(root, waiting)[0];
    assert.equal(grant.key, newKey); assert.equal(grant.status, 'granted'); assert.ok(grant.authorization! > old.authorization!);
    if (variant === 'stale-release') {
      assert.throws(() => ledger.finish(newKey, waiting, record.claims, old.authorization!, true), /Stale/);
      assert.throws(() => ledger.finish(key, id, record.claims, old.authorization!, true), /Stale/);
      assert.deepEqual(coordinatedRows(root, waiting), [grant]);
    }
    competitor.child.send({ key: newKey });
    assert.equal(await competitor.receive('done'), 'completed'); assert.equal((await competitor.exit).code, 0);
    const unrelatedQueued = ledger.acquire('unrelated-new', 'other-next', unrelated);
    assert.equal(unrelatedQueued.status, 'queued');
    const expected = { blocked: 'blocked', old: ['execute', 'effect', 'reconcile', 'external-stopped'], next: ['execute', 'effect', 'return'],
      originalLedger: 'quarantined', unrelated: 'queued' };
    const events = externalEvents(root);
    const actual = { blocked: settled.status, old: events.filter(e => e.key === key).map(e => e.type),
      next: events.filter(e => e.key === newKey).map(e => e.type), originalLedger: coordinatedRows(root, id)[0].status, unrelated: unrelatedQueued.status };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { signal: 'SIGKILL', workerPid: original.child.pid!, remotePid: remote.child.pid!,
      at, beforeDeadline: beforeNode.deadline!, original: old, queued, grant, events, commits: chronology(blocked) } };
  }, round);

for (const variant of ['identity-missing', 'symlink-escape', 'domain-mismatch', 'cross-host-no-arbiter'] as const)
  matrix('LK06', variant, async t => {
    const root = temp(t), trusted = join(root, 'trusted'); mkdirSync(trusted);
    const given = publication(root), initial = coordination(trusted);
    const external = new DatabaseSync(join(root, 'registry.sqlite'));
    t.after(() => external.close());
    external.exec('CREATE TABLE occupancy (target TEXT PRIMARY KEY, path TEXT NOT NULL, scope TEXT NOT NULL) STRICT');
    const expectedPath = join(trusted, 'physical'); writeFileSync(expectedPath, 'fixture');
    const escaped = join(trusted, 'local-link'), outside = join(root, 'other-target');
    writeFileSync(outside, 'separate fixture'); symlinkSync(outside, escaped);
    if (variant !== 'identity-missing') external.prepare('INSERT INTO occupancy VALUES (?,?,?)').run('asset',
      variant === 'symlink-escape' ? escaped : expectedPath,
      variant === 'cross-host-no-arbiter' ? 'foreign host' : 'shared-local');
    let inspected = 0;
    const config: GraphCoordination = { ...initial, resolve() {
      inspected++;
      const source = external.prepare('SELECT * FROM occupancy WHERE target=?').get('asset');
      if (!source) throw new Error('Resource identity unavailable');
      if (typeof source.path !== 'string') throw new Error('Resource identity unavailable');
      checked(trusted, source.path, 'file');
      if (source.scope !== 'shared-local') throw new Error('Exclusive coordination unproven: ' + source.scope);
      return 'physical';
    } };
    initializeGraphCoordination(config);
    const moved = join(root, 'other-root');
    if (variant === 'domain-mismatch') {
      mkdirSync(moved);
      for (const file of [dbName, 'coordination-v1.enrolled']) copyFileSync(join(trusted, file), join(moved, file));
    }
    const workflow = new Workflows({ ...scripted(), directory: join(root, 'run'), workflows: [given],
      coordination: variant === 'domain-mismatch' ? { ...config, directory: moved } : config });
    const run = await workflow.start(given.name, 'asset');
    let denial = '';
    await assert.rejects(run.done, error => {
      denial = (error as Error).message;
      return (variant === 'identity-missing' ? /identity unavailable/ : variant === 'symlink-escape' ? /Symlink denied/ :
        variant === 'domain-mismatch' ? /coordination domain mismatch/ : /Exclusive coordination unproven/).test(denial);
    });
    const expected = { executions: 0, grants: 0, inspected: 1 };
    const actual = { executions: externalEvents(root).length, grants: coordinatedRows(trusted).length, inspected };
    assert.deepEqual(actual, expected);
    if (variant === 'domain-mismatch') assert.deepEqual(coordinatedRows(moved), []);
    return { expected, actual, trace: { denial, route: variant, run: run.id } };
  });

matrix('LK06', 'legacy-writer', async t => {
  const root = temp(t), historical = join(root, 'historical'); mkdirSync(historical);
  const capsule = fileURLToPath(new URL('fixtures/graph-compat/enhanced.tar.gz', import.meta.url));
  const digest = createHash('sha256').update(readFileSync(capsule)).digest('hex');
  assert.equal(digest, '10599ad66a55b65b6e2d7c9388521c10b8cc276c93497a34265dedda622b5b71');
  const extract = spawnSync('tar', ['-xf', capsule, '-C', historical], { timeout: 5000, encoding: 'utf8' });
  assert.equal(extract.status, 0, extract.stderr);
  symlinkSync(fileURLToPath(new URL('../node_modules', import.meta.url)), join(historical, 'node_modules'), 'junction');
  const physical = new DatabaseSync(join(root, 'fixture-device.sqlite'));
  t.after(() => physical.close());
  physical.exec(`PRAGMA journal_mode=WAL;
    CREATE TABLE held (asset TEXT PRIMARY KEY, pid INTEGER NOT NULL, key TEXT NOT NULL) STRICT;
    CREATE TABLE history (phase TEXT NOT NULL, key TEXT NOT NULL) STRICT;`);
  const prior = worker(t, join(root, 'legacy'), 'legacy-occupied', root, historical);
  const oldRun = await prior.receive('legacy-run'), oldKey = await prior.receive('legacy-held');
  const held = () => physical.prepare('SELECT * FROM held WHERE asset=?').get('fixture-device');
  const active = held()!;
  assert.equal(active.pid, prior.child.pid); assert.equal(active.key, oldKey);
  const history = () => physical.prepare('SELECT phase,key FROM history ORDER BY rowid').all().map(row => [String(row.phase), String(row.key)]);
  assert.deepEqual(history(), [['legacy-enter', oldKey]]);
  const config: GraphCoordination = { ...coordination(root), resolve(claim) {
    if (claim.key !== 'fixture-device') throw new Error('Wrong canonical target');
    if (held()) throw new Error('Exclusive coordination unproven: actual legacy writer');
    return 'physical';
  } };
  initializeGraphCoordination(config);
  const f = publication(root), adapter = f.resources!.actions!.write.graph!;
  const execute = adapter.execute;
  adapter.execute = async ctx => {
    physical.prepare('INSERT INTO history VALUES (?,?)').run('graph-write', ctx.key);
    return execute(ctx);
  };
  const w = new Workflows({ ...scripted(), directory: join(root, 'current'), coordination: config, workflows: [f] });
  const blocked = await w.start(f.name, 'fixture-device');
  await assert.rejects(blocked.done, /actual legacy writer/);
  const blockedLedger = coordinatedRows(root);
  assert.deepEqual(blockedLedger, []);
  assert.deepEqual(externalEvents(root), []);
  assert.deepEqual(history(), [['legacy-enter', oldKey]]);
  assert.deepEqual(held(), active);
  prior.child.send({ key: oldKey }); assert.equal((await prior.exit).code, 0);
  assert.equal(held(), undefined);
  const allowed = await w.start(f.name, 'fixture-device'); assert.equal((await allowed.done).status, 'completed');
  const accepted = coordinatedRows(root, allowed.id)[0];
  const expected = { blockedGrants: 0, phases: ['legacy-enter', 'legacy-release', 'graph-write'], graphWrites: 1, released: 'released' };
  const actual = { blockedGrants: blockedLedger.length, phases: history().map(row => row[0]), graphWrites: history().filter(row => row[0] === 'graph-write').length, released: accepted.status };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { digest, oldRun, oldKey, pid: Number(active.pid), blocked: blocked.id, accepted, external: history() } };
});

for (const variant of ['missing', 'corrupt', 'readonly'] as const) matrix('LK07', variant, async t => {
  const root = temp(t), directory = join(root, 'runs'), cfg = coordination(root), ledger = join(root, dbName);
  initializeGraphCoordination(cfg);
  if (variant === 'missing') rmSync(ledger);
  if (variant === 'corrupt') writeFileSync(ledger, 'not a SQLite file');
  if (variant === 'readonly') { chmodSync(ledger, 0o400); t.after(() => { if (existsSync(ledger)) chmodSync(ledger, 0o600); }); }
  const bytes = existsSync(ledger) ? readFileSync(ledger) : undefined;
  const engine = new Workflows({ ...scripted(), directory, workflows: [publication(root)], coordination: cfg });
  const run = await engine.start('locked', 'alias-a');
  let denial = '';
  await assert.rejects(run.done, error => {
    denial = (error as Error).message;
    return (variant === 'missing' ? /missing/i : variant === 'corrupt' ? /not a database/i : /readonly|read.only/i).test(denial);
  });
  const isolated = join(root, 'isolated'); mkdirSync(isolated);
  const other = coordination(isolated); initializeGraphCoordination(other);
  const safe = new Workflows({ ...scripted(), directory: join(isolated, 'runs'), workflows: [publication(isolated)], coordination: other });
  const safeRun = await (await safe.start('locked', 'independent')).done;
  const expected = { originalEffects: 0, untouched: true, independentEffects: 1, independentRun: 'completed' };
  const actual = { originalEffects: externalEvents(root).length,
    untouched: bytes ? existsSync(ledger) && readFileSync(ledger).equals(bytes) : !existsSync(ledger),
    independentEffects: externalEvents(isolated).filter(e => e.type === 'effect').length, independentRun: safeRun.status };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { original: run.id, denial, independent: chronology(safeRun) } };
});

for (let round = 1; round <= 10; round++) matrix('LK07', 'transaction-busy', async t => {
  const root = temp(t), cfg = coordination(root), directory = join(root, 'runs');
  initializeGraphCoordination(cfg);
  const holder = worker(t, join(root, 'holder'), 'ledger-busy', root);
  assert.equal(await holder.receive('locked'), 'write-transaction');
  const delays: number[] = [], waits = GraphControl.prototype.wait;
  const spy = t.mock.method(GraphControl.prototype, 'wait', function (this: GraphControl, ...args: Parameters<typeof waits>) {
    if (args[2] !== undefined) delays.push(args[2]);
    return waits.apply(this, args);
  });
  const engine = new Workflows({ ...scripted(), directory, workflows: [publication(root)], coordination: cfg });
  const run = await engine.start('locked', 'alias-a');
  try {
    // SQLITE_BUSY delays admission before the ledger can issue a queue ticket.
    const busy = await until(() => engine.status(run.id), state =>
      node(state, 'write')?.queueReason === 'coordination_busy', 'write waiting for the ledger');
    assert.equal(node(busy, 'write')!.status, 'ready');
    assert.equal(node(busy, 'write')!.action?.authorization, undefined);
    assert.ok(busy.graphEvents?.some(e => e.node === 'write' && e.type === 'queued' && e.reason === 'coordination_busy'));
    await until(() => delays.length, count => count >= 6, 'actual SQLITE_BUSY retries reach the cap');
    assert.deepEqual(delays.slice(0, 6), [20, 40, 80, 160, 250, 250]);
    assert.deepEqual(coordinatedRows(root), []); assert.deepEqual(externalEvents(root), []);
    const paused = await engine.pause(run.id);
    assert.equal(paused.status, 'paused'); assert.deepEqual(externalEvents(root), []);
    assert.equal(holder.child.exitCode, null);
    holder.child.send({ key: 'write-transaction' });
    await holder.receive('released'); assert.equal((await holder.exit).code, 0);
    const completed = await (await engine.resume(run.id)).done;
    const expected = ['paused', 'completed', 'execute', 'effect', 'return'];
    const actual = [paused.status, completed.status, ...externalEvents(root).map(e => e.type)];
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { delays, child: holder.child.pid!, events: chronology(completed), ledger: coordinatedRows(root) } };
  } finally { spy.mock.restore(); }
}, round);

for (let round = 1; round <= 10; round++) matrix('LK07', 'shared-pool-2-and-run-quotas', async t => {
  const root = temp(t); initializeGraphCoordination(coordination(root));
  const first = worker(t, join(root, 'a'), 'pool', root, '1');
  const a = await first.receive('run'), a1 = await first.receive('effect');
  const second = worker(t, join(root, 'b'), 'pool', root, '2');
  const b = await second.receive('run'), b1 = await second.receive('effect');
  const pending = await until(() => coordinatedRows(root, b), rows => rows.length === 2 && rows[1].status === 'queued', 'pool blocks the spare local slot');
  assert.equal(coordinatedRows(root, a).length, 1, 'run A cannot reserve a second local slot');
  assert.deepEqual(externalEvents(root).map(e => [e.type, e.key]), [['execute', a1], ['effect', a1], ['execute', b1], ['effect', b1]]);
  first.child.send({ key: a1 });
  const b2 = await second.receive('effect', pending[1].key);
  const aQueued = await until(() => coordinatedRows(root, a), rows => rows[1]?.status === 'queued', 'A next is now queued');
  second.child.send({ key: b1 });
  const a2 = await first.receive('effect', aQueued[1].key);
  first.child.send({ key: a2 }); second.child.send({ key: b2 });
  for (const proc of [first, second]) {
    assert.equal(await proc.receive('done'), 'completed'); assert.equal((await proc.exit).code, 0);
  }
  const events = externalEvents(root), owners = new Map([[a1, a], [a2, a], [b1, b], [b2, b]]);
  let active = 0, peak = 0;
  const slots = new Map([[a, 0], [b, 0]]);
  for (const event of events) {
    const change = event.type === 'effect' ? 1 : event.type === 'return' ? -1 : 0;
    const owner = owners.get(event.key)!;
    slots.set(owner, slots.get(owner)! + change);
    assert.ok(slots.get(owner)! >= 0 && slots.get(owner)! <= (owner === a ? 1 : 2));
    active += change; peak = Math.max(peak, active);
  }
  const expected = { peak: 2, active: 0, total: 4, released: 4 };
  const actual = { peak, active, total: events.filter(e => e.type === 'effect').length,
    released: coordinatedRows(root).filter(row => row.status === 'released').length };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { runs: [a, b], pending, aQueued, events } };
}, round);

test('SQLite contention during ledger authentication waits before dispatch and then runs once', { timeout: 12_000 }, async t => {
  const root = temp(t), cfg = coordination(root), directory = join(root, 'runs');
  initializeGraphCoordination(cfg);
  const holder = worker(t, join(root, 'holder'), 'ledger-busy', root);
  await holder.receive('locked');
  let hits = 0, armed = true;
  const exec = DatabaseSync.prototype.exec;
  const intercept = t.mock.method(DatabaseSync.prototype, 'exec', function (this: DatabaseSync, sql: string) {
    if (armed && sql === 'PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;') {
      try { exec.call(this, 'BEGIN IMMEDIATE'); }
      catch (error) {
        assert.ok(coordinationBusy(error)); hits++;
        throw error;
      }
      assert.fail('an actual independent SQLite transaction must prevent acquisition');
    }
    return exec.call(this, sql);
  });
  const account = scripted();
  const engine = new Workflows({ ...account, directory, workflows: [publication(root)], coordination: cfg });
  const run = await engine.start('locked', 'alias-a');
  try {
    await Promise.race([until(() => hits, value => value >= 2, 'retry before opening the graph'),
      run.done.then(() => assert.fail('work dispatched before the coordination read succeeded'))]);
    assert.ok(hits >= 2);
    assert.equal(account.faux.state.callCount, 0);
    assert.deepEqual(externalEvents(root), []);
    assert.deepEqual(coordinatedRows(root), []);
    armed = false;
    holder.child.send({ key: 'write-transaction' });
    await holder.receive('released'); assert.equal((await holder.exit).code, 0);
    assert.equal((await run.done).status, 'completed');
    assert.deepEqual(externalEvents(root).map(event => event.type), ['execute', 'effect', 'return']);
    assert.equal(coordinatedRows(root, run.id)[0].status, 'released');
  } finally { armed = false; intercept.mock.restore(); }
});

for (const persist of [false, true]) test(`trusted clearance ${persist ? 'preserves quarantine under a persistent busy writer' : 'waits for a briefly busy WAL writer'}`, { timeout: 8000 }, async t => {
  const root = temp(t), cfg = coordination(root), claims = [{ key: 'physical', mode: 'write' }] as const;
  initializeGraphCoordination(cfg);
  const ledger = new Coordinator(cfg);
  const old = ledger.acquire('original-key', 'original-owner', claims);
  ledger.finish('original-key', 'original-owner', claims, old.authorization!, false);
  assert.equal(ledger.acquire('later-key', 'later-owner', claims).status, 'queued');
  const external = new DatabaseSync(join(root, 'external.sqlite'));
  try {
    external.exec('CREATE TABLE external (key TEXT PRIMARY KEY, owner TEXT, authorization INTEGER, state TEXT, proof TEXT) STRICT');
    external.prepare('INSERT INTO external VALUES (?,?,?,?,?)').run('original-key', 'original-owner', old.authorization!, 'stopped', 'witness');
  } finally { external.close(); }
  const proof = { key: 'original-key', owner: 'original-owner', claims, authorization: old.authorization!, proof: 'witness' };
  assert.throws(() => clearGraphIsolation(cfg, { ...proof, proof: 'wrong' }), /trusted isolation/);
  const locker = worker(t, join(root, 'competing-writer'), 'ledger-busy-clear', root);
  assert.equal(await locker.receive('locked'), 'write-transaction');
  let atTransaction = false;
  const exec = DatabaseSync.prototype.exec;
  const intercept = t.mock.method(DatabaseSync.prototype, 'exec', function (this: DatabaseSync, sql: string) {
    if (!atTransaction && /^PRAGMA busy_timeout=\d+; BEGIN IMMEDIATE;$/.test(sql)) {
      atTransaction = true;
      if (!persist) locker.child.send({ key: 'write-transaction' });
    }
    return exec.call(this, sql);
  });
  try {
    if (persist) {
      assert.throws(() => clearGraphIsolation(cfg, proof), coordinationBusy);
      assert.equal(ledger.inspect('original-key', 'original-owner', claims)?.status, 'quarantined');
      assert.equal(ledger.inspect('later-key', 'later-owner', claims)?.status, 'queued');
      locker.child.send({ key: 'write-transaction' });
    } else clearGraphIsolation(cfg, proof);
    assert.equal(atTransaction, true);
    assert.equal(await locker.receive('released'), 'write-transaction');
    assert.equal((await locker.exit).code, 0);
  } finally { intercept.mock.restore(); }
  if (persist) clearGraphIsolation(cfg, proof);
  assert.equal(ledger.inspect('original-key', 'original-owner', claims)?.status, 'quarantined');
  const next = ledger.acquire('later-key', 'later-owner', claims);
  assert.equal(next.status, 'granted'); assert.ok(next.authorization! > old.authorization!);
  assert.deepEqual(externalEvents(root), []);
});
