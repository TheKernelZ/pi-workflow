import assert from 'node:assert/strict';
import { join } from 'node:path';
import type { TestContext } from 'node:test';
import { Workflows, initializeGraphCoordination } from '../src/index.ts';
import { OfflineTarget, reduce } from '../examples/offline/support.ts';
import { coordinatedRows } from './graph-process.ts';
import { graphFlow } from './graph-fixtures.ts';
import { matrix, node, nodeWhen, until } from './matrix-support.ts';
import { scripted, temp } from './support.ts';

function box(t: TestContext) {
  const root = temp(t), sink = new OfflineTarget(join(root, 'outside.sqlite'));
  const coordination = { directory: root, domain: 'gt02-contained', version: 1,
    resources: { slot: {} }, resolve: ({ key }: { key: string }) => key };
  initializeGraphCoordination(coordination);
  t.after(() => sink.close());
  return { root, sink, coordination, directory: join(root, 'runs') };
}

matrix('GT02', 'virtual.late-receipt', async t => {
  const { root, sink, directory, coordination } = box(t);
  let tick = 0, joined = -1;
  const external = Promise.withResolvers<string>(), deliver = Promise.withResolvers<void>(), started = Promise.withResolvers<void>();
  const f = graphFlow([
    { id: 'read', kind: 'action', action: 'private:read', input: 'work', verify: value => value === 'receipt:work' },
    reduce('join', ['read'], ({ results }) => { joined = tick; return results.read; }, v => v === 'receipt:work')
  ], {}, { read: sink.action('probe-read', input => `receipt:${input}`, { resource: 'slot', async beforeEffect() { started.resolve(); },
    async afterEffect(ctx) { external.resolve(ctx.key); await deliver.promise; } }) });
  const w = new Workflows({ ...scripted(), directory, coordination, workflows: [f], now: () => 1000 + tick });
  const run = await w.start(f.name, 'virtual late successful receipt');
  try {
    await Promise.race([started.promise, run.done.then(() => assert.fail('ended before starting the adapter'))]);
    const key = await Promise.race([external.promise, run.done.then(() => assert.fail('ended before external commit'))]);
    assert.equal(Number(sink.counts()[0].calls), 1);
    tick = 40;
    const held = await w.status(run.id);
    assert.equal(node(held, 'read')!.action!.receipt, undefined);
    assert.equal(node(held, 'join')!.status, 'pending'); assert.equal(joined, -1);
    assert.equal(coordinatedRows(root, run.id)[0].status, 'granted');
    tick = 80; deliver.resolve();
    const done = await run.done;
    const read = done.graphEvents!.find(e => e.node === 'read' && e.type === 'verified')!;
    const join = done.graphEvents!.find(e => e.node === 'join' && e.type === 'verified')!;
    assert.ok(read.seq < join.seq);
    assert.equal(node(done, 'read')!.action!.receipt!.key, key);
    assert.equal(coordinatedRows(root, run.id)[0].status, 'released');
    const expected = { accept: 80, join: 80, status: 'completed', attempts: ['execute'] };
    const actual = { accept: read.at - 1000, join: joined, status: done.status, attempts: sink.activity().map(e => e.phase) };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { heldAt40: node(held, 'join')!.status, events: done.graphEvents!, external: sink.activity(), allocation: coordinatedRows(root, run.id) } };
  } finally { deliver.resolve(); await run.done.catch(() => {}); }
});

for (let round = 1; round <= 10; round++) matrix('GT02', 'virtual.resource-conflict', async t => {
  const { root, sink, directory, coordination } = box(t);
  const order = ['a', 'b'];
  const [first, second] = order, holder = Promise.withResolvers<string>(), release = Promise.withResolvers<void>();
  let tick = 0, live = 0, peak = 0;
  const trace: (string | number)[][] = [];
  const target = (id: string) => (id === first) === (round % 2 === 1) ? 'left' : 'right';
  const action = (id: string) => sink.action(target(id), input => input, { resource: 'slot', async beforeEffect(ctx) {
    assert.ok(ctx.authorized()); peak = Math.max(peak, ++live); trace.push([id, 'enter', tick, ctx.key]);
    if (id === first) { holder.resolve(ctx.key); await release.promise; }
    trace.push([id, 'leave', tick, ctx.key]); live--;
  } });
  const f = graphFlow([...order.map(id => ({ id, kind: 'action' as const, action: `private:${id}` as const, input: id, verify: (value: unknown) => value === id })),
    reduce('join', order, ({ results }) => order.every(id => results[id] === id), v => v === true)],
  { limits: { total: 4, action: 2 } }, { a: action('a'), b: action('b') });
  const w = new Workflows({ ...scripted(), directory, coordination, workflows: [f], now: () => 1000 + tick });
  const run = await w.start(f.name, 'virtual slot exclusion in SQLite');
  try {
    const firstKey = await Promise.race([holder.promise, run.done.then(() => assert.fail('effect ended before holding the resource'))]);
    const waiting = await nodeWhen(w, run, second, 'queued');
    const key = node(waiting, second)!.action!.key;
    // The journal's queued phase precedes the ledger transaction. Observe both real boundaries.
    const competing = await until(() => coordinatedRows(root, run.id), rows => rows.some(row => row.key === key && row.status === 'queued'),
      'conflicting request reached coordination ledger');
    assert.deepEqual(competing.map(row => [row.key, row.status]), [[firstKey, 'granted'], [key, 'queued']]);
    tick = 70;
    const held = await w.status(run.id);
    assert.equal(node(held, second)!.status, 'queued'); assert.equal(node(held, 'join')!.status, 'pending');
    assert.equal(sink.activity().some(e => e.key === key), false);
    tick = 100; release.resolve();
    const done = await run.done;
    const ended = coordinatedRows(root, run.id);
    const expected = { enters: [[first, 0], [second, 100]], peak: 1, external: [target(first), target(second)], settled: ['released', 'released'], status: 'completed' };
    const actual = { enters: trace.filter(e => e[1] === 'enter').map(e => [e[0], e[2]]), peak, external: sink.activity().map(e => e.target),
      settled: ended.map(row => row.status), status: done.status };
    assert.deepEqual(actual, expected);
    assert.ok(node(done, 'join')?.status === 'verified' && done.graphEvents!.find(e => e.node === second && e.type === 'running')!.at === 1100);
    return { expected, actual, trace: { tape: trace, events: done.graphEvents!, ledger: ended, external: sink.activity() } };
  } finally { release.resolve(); await run.done.catch(() => {}); }
}, round);
