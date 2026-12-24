import assert from 'node:assert/strict';
import test from 'node:test';
import { Workflows, initializeGraphCoordination, type GraphActionContext, type Json, type Workflow } from '../src/index.ts';
import { GraphControl, stalled } from '../src/graph-observe.ts';
import { scripted, temp } from './support.ts';
import { join } from 'node:path';
import { coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';
import { matrix, until } from './matrix-support.ts';

test('OB02/OB03 warning thresholds distinguish recent activity and verified progress', () => {
  const node = { id: 'n', key: 'n', status: 'running' as const, attempt: 1, revision: 1, startedAt: 0, deadline: 300_000 };
  assert.equal(stalled(node, 119_000, 119_000), undefined);
  assert.equal(stalled(node, 120_000, 119_000), 'active_without_progress');
  assert.equal(stalled({ ...node, warned: true }, 180_000, 180_000), undefined);
  assert.equal(stalled({ ...node, lastProgressAt: 90_000 }, 209_999, 209_999), undefined);
  assert.equal(stalled({ ...node, lastProgressAt: 90_000 }, 210_000), 'activity_unobserved');
  assert.equal(stalled({ ...node, deadline: 30_000 }, 18_000), 'activity_unobserved');
  assert.equal(stalled({ ...node, status: 'awaiting_response' }, 1_800_000), undefined);
});

test('OB01/OB05/OB06 persisted graph cursor and passive secret-free snapshot', async t => {
  const script = scripted();
  const directory = temp(t);
  const flow: Workflow = { name: 'projection', graphFormat: 1, version: 1, async run(ctx) {
    for (let generation = 1; generation <= 4; generation++) await ctx.graph({ id: 'g', version: 1, generation,
      input: ctx.goal, nodes: Array.from({ length: 32 }, (_, i) => ({ id: 'v' + i, kind: 'reduce', verify: () => true,
        reduce() { return 'SENSITIVE\x1b[99m'; } })) });
    await ctx.conclude({ passed: true, output: 'SENSITIVE' });
  } };
  const owner = new Workflows({ ...script, directory, workflows: [flow] });
  const run = await owner.start(flow.name, 'SENSITIVE prompt');
  const state = await run.done;
  assert.equal(state.status, 'completed');
  const reader = new Workflows({ ...script, directory, workflows: [] });
  const projection = (await reader.observeGraph(run.id, (state.graphSeq ?? 0) - 4))!;
  assert.equal(projection.realtime, false);
  assert.equal(projection.snapshot.seq, state.graphSeq);
  assert.equal(projection.events.length, 4);
  assert.deepEqual(projection.events.map(e => e.seq), [projection.snapshot.seq - 3, projection.snapshot.seq - 2,
    projection.snapshot.seq - 1, projection.snapshot.seq]);
  assert.doesNotMatch(JSON.stringify(projection), /SENSITIVE|\u001b/);
  assert.equal(script.faux.state.callCount, 0);
});

for (const [caseId, variant] of [
  ['OB02', 'heartbeat-10s-no-progress'], ['OB03', 'milestone90-duplicate110-observe209-210'],
  ['OB03', 'action30-threshold18'], ['OB03', 'no-signal'], ['OB03', 'real-progress-resets']
] as const) matrix(caseId, variant, async t => {
  const directory = temp(t), coordination = coordinationAt(directory);
  initializeGraphCoordination(coordination);
  let now = 1_800_000, scans = 0, calls = 0;
  const origin = now;
  const start = Promise.withResolvers<GraphActionContext>(), release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let proceed: PromiseWithResolvers<void> | undefined;
  const wait = t.mock.method(GraphControl.prototype, 'wait', () => {
    scans++;
    proceed = Promise.withResolvers<void>();
    return proceed.promise;
  });
  const short = variant === 'action30-threshold18', noSignal = variant === 'no-signal';
  const timeout = short ? 30_000 : 300_000;
  const flow = graphFlow([{ id: 'work', kind: 'action', action: 'private:work', input: null, verify: pass }], {}, {
    work: localAction(async ctx => { calls++; start.resolve(ctx); await release.promise; return 'OK'; }, 'one', {
      timeout, milestone: value => typeof value === 'number'
    })
  });
  const engine = new Workflows({ ...scripted(), directory: join(directory, 'runs'), workflows: [flow], coordination, now: () => now });
  const trace: Json[] = [];
  const run = await engine.start(flow.name, 'test');
  try {
    const ctx = await start.promise;
    await until(() => scans, value => value > 0, 'initial scheduler sleep');
    const sample = async (ms: number, options: { activity?: boolean; progress?: number; count: number; warned?: boolean }) => {
      const before = scans;
      now = origin + ms;
      if (options.activity) ctx.activity();
      if (options.progress !== undefined) ctx.milestone(options.progress);
      proceed!.resolve();
      await until(() => scans, count => count > before, `observation sample ${ms}`);
      const observed = (await engine.observeGraph(run.id))!;
      const state = observed.snapshot.graphs[0].nodes[0];
      const warnings = observed.events.filter(event => event.type === 'stalled');
      assert.equal(warnings.length, options.count, JSON.stringify({ ms, now, state, events: observed.events }));
      assert.equal(state.stalled, options.warned ?? options.count > 0);
      assert.equal(state.status, 'running');
      assert.equal(state.deadline, origin + timeout);
      trace.push({ ms, calls, progress: (state.progress ?? 0) - origin, warnings: warnings.map(w => w.reason ?? '') });
      return warnings;
    };
    let last;
    if (caseId === 'OB02') {
      for (let ms = 10_000; ms < 120_000; ms += 10_000) await sample(ms, { activity: true, count: 0 });
      await sample(119_000, { count: 0 });
      await sample(120_000, { activity: true, count: 1 });
      for (let ms = 130_000; ms <= 180_000; ms += 10_000) last = await sample(ms, { activity: true, count: 1 });
    } else if (short || noSignal) {
      const threshold = short ? 18_000 : 120_000;
      await sample(threshold - 1, { activity: !noSignal, count: 0 });
      last = await sample(threshold, { activity: !noSignal, count: 1 });
    } else if (variant === 'real-progress-resets') {
      await sample(120_000, { activity: true, count: 1 });
      await sample(130_000, { activity: true, count: 1, progress: 1, warned: false });
      await sample(249_000, { activity: true, count: 1, warned: false });
      last = await sample(250_000, { activity: true, count: 2 });
    } else {
      await sample(90_000, { activity: true, progress: 1, count: 0 });
      await sample(110_000, { activity: true, progress: 1, count: 0 });
      await sample(209_000, { activity: true, count: 0 });
      last = await sample(210_000, { activity: true, count: 1 });
    }
    assert.equal(last?.at(-1)?.reason, noSignal ? 'activity_unobserved' : 'active_without_progress');
    wait.mock.restore();
    release.resolve();
    proceed!.resolve();
    const done = await run.done;
    assert.equal(calls, 1); assert.equal(done.status, 'completed');
    return { expected: [1, 'completed', noSignal ? 'activity_unobserved' : 'active_without_progress'],
      actual: [calls, done.status, last!.at(-1)!.reason!], trace };
  } finally {
    wait.mock.restore(); release.resolve(); proceed?.resolve(); await run.done.catch(() => {});
  }
});

matrix('OB05', 'cursor-before512', async t => {
  const directory = temp(t), script = scripted();
  const flow = graphFlow(Array.from({ length: 128 }, (_, i) => ({ id: 'wait-' + i, kind: 'wait', wait: 'input', message: 'fixture', verify: pass })));
  const e = new Workflows({ ...script, directory, workflows: [flow] });
  const run = await e.start(flow.name, 'test');
  const waiting = await run.done;
  for (const item of waiting.graphs![0].nodes) await e.respond(run.id, item.wait!.key, { type: 'answer', value: 'OK' });
  const final = await (await e.resume(run.id)).done;
  const passive = new Workflows({ ...script, directory, workflows: [] });
  const oldest = final.graphEvents![0].seq;
  const old = (await passive.observeGraph(run.id, oldest - 2))!;
  const inside = (await passive.observeGraph(run.id, oldest - 1))!;
  assert.equal(old.snapshot.seq, final.graphSeq);
  assert.equal(old.snapshot.status, final.status);
  assert.equal(old.snapshot.graphs[0].nodes.length, 128);
  assert.ok(old.snapshot.graphs[0].nodes.every(n => n.status === 'verified'));
  assert.equal(oldest + 511, final.graphSeq);
  assert.deepEqual(inside.events, final.graphEvents);
  const expected = [true, 0, false, 512, false, 0];
  const actual = [old.gap, old.events.length, inside.gap, inside.events.length, old.realtime, script.faux.state.callCount];
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { staleCursor: oldest - 2, snapshotSeq: old.snapshot.seq, first: inside.events[0].seq,
    last: inside.events.at(-1)!.seq, status: old.snapshot.status } };
});
