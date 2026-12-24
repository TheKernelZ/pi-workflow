import assert from 'node:assert/strict';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { Type } from '@earendil-works/pi-ai';
import { fauxToolCall } from '@earendil-works/pi-ai/providers/faux';
import { defineTool } from '@earendil-works/pi-durable';
import { GraphFrameCursor, watchGraph } from '../src/graph-watch.ts';
import type { GraphObservation } from '../src/graph-projection.ts';
import { Workflows, initializeGraphCoordination, type GraphActionContext, type GraphNode, type Json } from '../src/index.ts';
import { agent, scripted, reply, temp } from './support.ts';
import { coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';
import { chronology, matrix, node, nodeWhen, until } from './matrix-support.ts';

const work: GraphNode = { id: 'work', kind: 'action', action: 'private:work', input: null, verify: pass };
const gate: GraphNode = { id: 'gate', kind: 'wait', wait: 'input', message: 'fixture', verify: pass };
function environment(t: Parameters<typeof temp>[0]) {
  const root = temp(t), directory = join(root, 'runs'), coordination = coordinationAt(join(root, 'ledger'));
  mkdirSync(coordination.directory); initializeGraphCoordination(coordination);
  return { directory, coordination };
}

for (const variant of ['lifecycle', 'midstream-subscribe'] as const) matrix('OB01', variant, async t => {
  const env = environment(t);
  let at = 1_800_000, actions = 0, tools = 0, wrongRoute = 0;
  const origin = at;
  const modelEntered = Promise.withResolvers<void>(), sendTool = Promise.withResolvers<void>();
  const toolEntered = Promise.withResolvers<void>(), toolRelease = Promise.withResolvers<void>();
  const writeEntered = Promise.withResolvers<void>(), writeRelease = Promise.withResolvers<void>();
  t.after(() => { sendTool.resolve(); toolRelease.resolve(); writeRelease.resolve(); });
  const tool = defineTool({ name: 'lookup', description: 'instrumented read of a fixture', replay: 'safe', parameters: Type.Object({}), async execute() {
    tools++; toolEntered.resolve(); await toolRelease.promise; return { output: [{ type: 'text', text: 'fixture read' }] };
  } });
  const script = scripted(async () => {
    modelEntered.resolve(); await sendTool.promise; return reply(fauxToolCall('lookup', {}), { stopReason: 'toolUse' });
  }, reply('not accepted'), reply('read summary'), reply('{"action":"retry"}'), reply('OK'));
  const flow = graphFlow([
    { id: 'select', kind: 'reduce', reduce: () => ({ mode: 'do' }), verify: () => true },
    { ...work, needs: ['select'], when: { node: 'select', field: 'mode', equals: 'do' } },
    { id: 'unselected', kind: 'reduce', needs: ['select'], when: { node: 'select', field: 'mode', equals: 'skip' },
      reduce: () => { wrongRoute++; return 'OK'; }, verify: pass },
    { id: 'model', kind: 'agent', agent: { ...agent, tools: ['lookup'] }, allow: ['lookup'], prompt: 'observe', verify: pass,
      recovery: { maxRetries: 1, analysis: agent, coordinator: agent } },
    gate, { id: 'join', kind: 'reduce', needs: ['gate', 'work', 'model'], reduce: () => 'OK', verify: pass }
  ], {}, { work: localAction(async () => { actions++; writeEntered.resolve(); await writeRelease.promise; return 'OK'; }) });
  const engine = new Workflows({ ...env, ...script, readOnlyTools: [tool], workflows: [flow], now: () => at });
  const run = await engine.start(flow.name, 'test');
  try {
    await Promise.all([writeEntered.promise, modelEntered.promise]);
    const start = await until(() => engine.observeGraph(run.id), o => o?.snapshot.graphs[0]?.nodes.some(n => n.id === 'gate' && n.wait), 'gate waiting');
    assert.equal(start!.gap, false);
    const startNodes = start!.snapshot.graphs[0].nodes;
    assert.deepEqual(startNodes.find(n => n.id === 'join')?.needs, ['gate', 'work', 'model']);
    assert.equal(startNodes.find(n => n.id === 'join')?.next, 'dependencies');
    assert.equal(startNodes.find(n => n.id === 'gate')?.next, 'respond');
    assert.equal(startNodes.find(n => n.id === 'work')?.status, 'running');
    const cursor = new GraphFrameCursor(); assert.ok(cursor.take(start!));
    at += 20_000; sendTool.resolve(); await toolEntered.promise;
    const activity = await until(() => engine.observeGraph(run.id, cursor.seq), o =>
      o?.snapshot.graphs[0].nodes.find(n => n.id === 'model')?.activity === at, 'real tool activity pulse');
    const observedModel = activity!.snapshot.graphs[0].nodes.find(n => n.id === 'model')!;
    assert.equal(observedModel.progress, origin); assert.equal(observedModel.status, 'running');
    assert.equal(activity!.snapshot.seq, start!.snapshot.seq);
    assert.ok(cursor.take(activity!));
    writeRelease.resolve(); toolRelease.resolve();
    const parked = await run.done;
    assert.equal(parked.status, 'waiting');
    const after = cursor.take((await engine.observeGraph(run.id, cursor.seq))!)!;
    assert.equal(after.gap, false);
    assert.ok(after.events.some(e => e.type === 'released' && e.node === 'work'));
    assert.equal(node(parked, 'model')!.attempt, 2);
    await engine.respond(run.id, node(parked, 'gate')!.wait!.key, { type: 'answer', value: 'OK' });
    const done = await (await engine.resume(run.id)).done;
    const last = cursor.take((await engine.observeGraph(run.id, cursor.seq))!)!;
    assert.equal(last.gap, false);
    const combined = [...start!.events, ...after.events, ...last.events];
    assert.deepEqual(combined, done.graphEvents);
    assert.deepEqual(combined.map((e, i) => e.seq === i + 1), combined.map(() => true));
    assert.ok(combined.some(e => e.node === 'unselected' && e.type === 'not_selected'));
    assert.ok(combined.some(e => e.node === 'work' && e.type === 'queued'));
    assert.ok(combined.some(e => e.node === 'model' && e.type === 'ready' && e.attempt === 2));
    assert.ok(combined.some(e => e.node === 'gate' && e.type === 'response_activated'));
    assert.equal(combined.at(-1)!.type, 'graph_complete');
    const expected = { tools: 1, actions: 1, wrongRoute: 0, models: 5, status: 'completed' };
    const actual = { tools, actions, wrongRoute, models: script.faux.state.callCount, status: last.snapshot.status };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { initialSeq: start!.snapshot.seq, observed: [observedModel.activity!, observedModel.progress!],
      resumeSeq: after.snapshot.seq, finalSeq: last.snapshot.seq, phases: done.turns.map(turn => turn.graph!.phase), transitions: chronology(done) } };
  } finally { sendTool.resolve(); toolRelease.resolve(); writeRelease.resolve(); await run.done.catch(() => {}); }
});

for (const variant of ['approval', 'dependency', 'resource-queue', 'paused'] as const) matrix('OB04', variant, async t => {
  const env = environment(t), origin = 1_800_000, gap = 1_800_000;
  let at = origin, entries = 0, dispatchTime = 0;
  const holderWait = Promise.withResolvers<void>(), modelEntered = Promise.withResolvers<void>();
  t.after(() => holderWait.resolve());
  const action = localAction(ctx => { assert.ok(ctx.authorized()); entries++; dispatchTime = at; return 'OK'; }, 'one',
    { approval: variant === 'approval', timeout: 300_000 });
  const holder = { ...graphFlow([work], {}, { work: localAction(() => holderWait.promise.then(() => 'OK'), 'one', { timeout: 3_600_000 }) }), name: 'holder' };
  const flow = graphFlow(variant === 'paused' ? [{ id: 'work', kind: 'agent', agent, prompt: 'park', timeoutMs: 300_000, verify: pass }] :
    variant === 'dependency' ? [gate, { ...work, needs: ['gate'] }] : [{ ...work, ...(variant === 'approval' ? { approval: 'Approve simulated effect' } : {}) }], {}, { work: action });
  const script = scripted(async (_ctx, options) => {
    entries++; modelEntered.resolve();
    await new Promise<void>(resolve => options!.signal!.addEventListener('abort', () => resolve(), { once: true })); return reply('OK');
  });
  const options = { ...env, ...script, workflows: [holder, flow], now: () => at };
  const engine = new Workflows(options);
  const busy = variant === 'resource-queue' ? await engine.start(holder.name, 'hold') : undefined;
  if (busy) await nodeWhen(engine, busy, 'work', 'running');
  const run = await engine.start(flow.name, 'test');
  const pause = variant === 'paused';
  let before;
  if (pause) { await modelEntered.promise; before = await engine.pause(run.id); }
  else if (busy) before = await nodeWhen(engine, run, 'work', 'queued');
  else before = await run.done;
  const beforeWork = node(before, 'work')!;
  assert.equal(beforeWork.deadline, pause ? origin + 300_000 : undefined);
  at += gap;
  const view = (await engine.observeGraph(run.id))!;
  assert.equal(view.snapshot.graphs[0].nodes.find(n => n.id === 'work')?.stalled, false);
  assert.ok(view.events.every(event => !(event.node === 'work' && event.type === 'stalled')));
  assert.equal(entries, pause ? 1 : 0);
  let final;
  if (busy) {
    holderWait.resolve(); await busy.done;
    final = await run.done;
  } else if (pause) {
    const fresh = scripted(() => { entries++; dispatchTime = at; return reply('OK'); });
    const reopened = new Workflows({ ...options, ...fresh });
    assert.equal((await reopened.observeGraph(run.id))!.realtime, false);
    final = await (await reopened.resume(run.id)).done;
    assert.equal(final.turns[0].task, before.turns[0].task);
  } else {
    const waiting = node(before, variant === 'approval' ? 'work' : 'gate')!;
    await engine.respond(run.id, waiting.wait!.key, variant === 'approval' ? { type: 'approve' } : { type: 'answer', value: 'OK' });
    final = await (await engine.resume(run.id)).done;
  }
  const passive = new Workflows({ ...options, ...scripted() });
  const end = (await passive.observeGraph(run.id))!;
  assert.equal(end.realtime, false); assert.equal(end.snapshot.status, 'completed');
  assert.equal((await (await passive.resume(run.id)).done).status, 'completed');
  const expected = { start: origin + gap, dispatch: origin + gap, deadline: origin + gap + 300_000, entries: pause ? 2 : 1, warnings: 0 };
  const actual = { start: node(final, 'work')!.startedAt, dispatch: dispatchTime, deadline: node(final, 'work')!.deadline, entries,
    warnings: final.graphEvents!.filter(e => e.node === 'work' && e.type === 'stalled').length };
  assert.deepEqual(actual, expected);
  return { expected, actual: { ...actual, start: actual.start!, deadline: actual.deadline! }, trace: { at, before: beforeWork.status, visual: view.snapshot.status, terminal: end.snapshot.status, events: chronology(final) } };
});

for (const variant of ['lag-over100', 'disconnect', 'out-of-order', 'duplicate'] as const) matrix('OB05', variant, async t => {
  const directory = temp(t), script = scripted(), many = variant === 'lag-over100' ? 110 : 3;
  const flow = graphFlow(Array.from({ length: many }, (_, i) => ({ ...gate, id: 'gate-' + i })));
  const engine = new Workflows({ ...script, directory, workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  const before = await run.done;
  const reader = new Workflows({ ...scripted(), directory, workflows: [] });
  const cursor = new GraphFrameCursor();
  const initial = (await reader.observeGraph(run.id))!;
  cursor.take(initial);
  const source: GraphObservation[] = [];
  let observedAfter = initial.snapshot.seq;
  for (const n of before.graphs![0].nodes) {
    await engine.respond(run.id, n.wait!.key, { type: 'answer', value: 'OK' });
    const frame = (await reader.observeGraph(run.id, observedAfter))!;
    assert.equal(frame.events.length, 1); assert.equal(frame.events[0].type, 'response_recorded');
    source.push(frame); observedAfter = frame.snapshot.seq;
  }
  let ignored = 0;
  if (variant === 'out-of-order') {
    const newer = (await reader.observeGraph(run.id, cursor.seq))!;
    assert.equal(cursor.take(newer)?.events.length, 3);
    for (const stale of source.slice(0, 2)) if (!cursor.take(stale)) ignored++;
    assert.equal(ignored, 2); assert.equal(cursor.seq, newer.snapshot.seq);
  } else if (variant === 'disconnect') {
    const stop = watchGraph(initial, n => reader.observeGraph(run.id, n), () => assert.fail('closed subscriber read a frame'), () => { ignored++; });
    stop();
    assert.equal(ignored, 1);
  }
  const result = await (await engine.resume(run.id)).done;
  const resumedReader = new Workflows({ ...scripted(), directory, workflows: [] });
  const tail = (await resumedReader.observeGraph(run.id, cursor.seq))!;
  const accepted = cursor.take(tail)!;
  assert.equal(accepted.gap, false);
  assert.equal(accepted.events.filter(e => e.type === 'response_recorded').length, variant === 'out-of-order' ? 0 : many);
  assert.deepEqual(accepted.events, result.graphEvents!.slice(-accepted.events.length));
  if (variant === 'duplicate') { assert.equal(cursor.take(tail), undefined); ignored++; }
  assert.equal(accepted.snapshot.status, result.status); assert.equal(accepted.snapshot.seq, result.graphSeq);
  assert.equal(accepted.realtime, false); assert.ok(result.graphEvents!.length <= 512);
  const expected = { frames: many, ignored: variant === 'out-of-order' ? 2 : variant === 'lag-over100' ? 0 : 1,
    completed: 'completed', model: 0 };
  const actual = { frames: source.length, ignored, completed: accepted.snapshot.status, model: script.faux.state.callCount };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { initial: initial.snapshot.seq, source: source.map(f => f.snapshot.seq),
    consumed: accepted.events.map(e => e.seq), terminal: accepted.snapshot.seq } };
});

for (const variant of ['burst-10000', 'no-subscriber', 'slow-subscriber', 'observer-throws'] as const) matrix('OB08', variant, async t => {
  const env = environment(t);
  let at = 1_800_000, calls = 0, overlay = 0;
  const ready = Promise.withResolvers<GraphActionContext>(), unlock = Promise.withResolvers<void>();
  const seen = Promise.withResolvers<void>(), allowDelivery = Promise.withResolvers<void>();
  t.after(() => { unlock.resolve(); allowDelivery.resolve(); });
  const flow = graphFlow([work], {}, { work: localAction(async ctx => {
    calls++;
    if (calls === 2) { ready.resolve(ctx); await unlock.promise; }
    return 'OK';
  }) });
  const engine = new Workflows({ ...env, ...scripted(), workflows: [flow], now: () => at });
  const reference = await (await engine.start(flow.name, 'baseline')).done;
  assert.equal(reference.status, 'completed');
  const run = await engine.start(flow.name, 'treatment');
  const ctx = await ready.promise;
  const start = (await engine.observeGraph(run.id))!;
  const frames: Json[] = [];
  let stop = () => {}, detached = 0, reads = 0;
  t.mock.timers.enable({ apis: ['setInterval'] });
  try {
    if (variant !== 'no-subscriber') stop = watchGraph(start, sequence => { reads++; return engine.observeGraph(run.id, sequence); }, async frame => {
      frames.push([overlay, frame.snapshot.seq, frame.snapshot.status, frame.snapshot.graphs[0].nodes[0].activity ?? 0]);
      seen.resolve();
      if (variant === 'observer-throws') throw new Error('fixture UI disconnected');
      if (variant === 'slow-subscriber') await allowDelivery.promise;
    }, () => { detached++; });
    const tick = (ms: number) => { overlay += ms; t.mock.timers.tick(ms); };
    for (let i = 0; i < 10_000; i++) { at++; ctx.activity(); }
    tick(249); assert.equal(reads, 0);
    tick(1);
    if (variant !== 'no-subscriber') { await seen.promise; assert.equal(frames.length, 1); }
    if (variant === 'burst-10000') {
      for (let i = 0; i < 3; i++) {
        await new Promise<void>(resolve => setImmediate(resolve));
        const count = frames.length; at++; ctx.activity(); tick(250);
        await until(() => frames.length, n => n === count + 1, 'coalesced frame');
      }
      assert.deepEqual(frames.map(frame => (frame as Json[])[0]), [250, 500, 750, 1000]);
    }
    if (variant === 'observer-throws') await until(() => detached, n => n === 1, 'failed callback detached');
    if (variant === 'slow-subscriber') { tick(2000); assert.equal(reads, 1); }
    unlock.resolve();
    const actualRun = await run.done; // Must finish even while a consumer is blocked on its first frame.
    allowDelivery.resolve();
    if (variant === 'slow-subscriber' || variant === 'burst-10000') {
      await until(() => { tick(250); return detached; }, n => n === 1, 'terminal frame removes watch');
      assert.equal(frames.filter(frame => (frame as Json[])[2] === 'completed').length, 1);
    }
    const count = frames.length; tick(1000); assert.equal(frames.length, count);
    const expected = { calls: 2, terminal: 'completed', digest: node(reference, 'work')!.evidence!.outputHash,
      frames: variant === 'burst-10000' ? 5 : variant === 'no-subscriber' ? 0 : variant === 'slow-subscriber' ? 2 : 1 };
    const actual = { calls, terminal: actualRun.status, digest: node(actualRun, 'work')!.evidence!.outputHash, frames: frames.length };
    assert.deepEqual(actual, expected);
    assert.ok(actualRun.graphEvents!.length <= 512);
    return { expected, actual, trace: { frames, reads, detached, events: chronology(actualRun) } };
  } finally { stop(); unlock.resolve(); allowDelivery.resolve(); await run.done.catch(() => {}); t.mock.timers.reset(); }
});
