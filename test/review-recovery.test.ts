import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import { Workflows, type Workflow } from '../src/index.ts';
import { graphWatchFinished, watchGraph } from '../src/graph-watch.ts';
import { acquire } from '../src/store.ts';
import { graphFlow, pass } from './graph-fixtures.ts';
import { worker } from './graph-process.ts';
import { retryAfterSibling } from './graph-worker.ts';
import { node, until } from './matrix-support.ts';
import { agent, reply, scripted, temp } from './support.ts';

for (const secondCrash of [false, true]) test(`R04 offline timeout, ${secondCrash ? 'two crashes' : 'one crash control'}`,
  { timeout: 30_000 }, async t => {
    const directory = temp(t), child = worker(t, directory, 'B-offline');
    const id = await child.receive('run');
    await child.receive('entered', 'B');
    assert.ok(child.child.kill('SIGKILL'));
    assert.equal((await child.exit).signal, 'SIGKILL');
    const calls: string[] = [];
    const script = scripted(ctx => {
      calls.push(JSON.stringify(ctx).includes('Summarize unfinished') && JSON.stringify(ctx).includes('timeout') ? 'timeout analysis' : 'unexpected');
      return reply('analysis');
    }, ctx => {
      calls.push(JSON.stringify(ctx).includes('Return JSON only') ? 'decision' : 'unexpected');
      return reply('{"action":"block"}');
    });
    const opts = { ...script, directory, workflows: [retryAfterSibling(240_000)], now: () => 3_600_000 };
    const before = await new Workflows(opts).status(id);
    const b = before.turns[1];
    assert.equal(node(before, 'A')?.status, 'verified');
    assert.equal(node(before, 'B')?.status, 'running');
    assert.equal(b.graph?.node, 'B');
    assert.equal(b.deadline, 1_800_000 + 240_000);
    if (secondCrash) {
      const path = fileURLToPath(new URL('review-timeout-child.ts', import.meta.url));
      const killed = spawnSync(process.execPath, [path, directory, id, String(b.task)],
        { cwd: directory, encoding: 'utf8', timeout: 12_000, killSignal: 'SIGKILL' });
      assert.ifError(killed.error);
      assert.equal(killed.status, 73, killed.stderr);
      const evidence = JSON.parse(killed.stdout);
      assert.match(evidence.method, /^(getTask|waitForTask)$/);
      assert.deepEqual(evidence, { method: evidence.method, taskId: b.task, state: 'terminal', status: 'aborted', calls: 0 });
      const store = await acquire(opts, id);
      try {
        const row = await store.h.getTask(b.task, bg);
        assert.ok(row?.state.status === 'terminal' && row.state.outcome.status === 'aborted');
      } finally { await store.release(); }
      const cut = await new Workflows(opts).status(id);
      assert.equal(node(cut, 'B')?.status, 'running');
      assert.equal(cut.turns.length, 2);
      t.diagnostic(JSON.stringify({ ...evidence, graphB: 'running', turns: 2 }));
    }
    const owner = new Workflows(opts);
    try {
      const done = await (await owner.resume(id)).done;
      assert.deepEqual(done.turns.slice(0, 2).map(turn => turn.task), before.turns.map(turn => turn.task));
      assert.equal(done.turns[1].deadline, b.deadline);
      assert.deepEqual(done.turns.map(turn => [turn.graph?.node, turn.graph?.phase, turn.graph?.attempt]),
        [['A', 'work', 1], ['B', 'work', 1], ['B', 'analysis', 1], ['B', 'decision', 1]]);
      assert.deepEqual(calls, ['timeout analysis', 'decision']);
      assert.equal(script.faux.state.callCount, 2);
      assert.deepEqual([done.status, node(done, 'A')?.status, node(done, 'B')?.status], ['blocked', 'verified', 'blocked']);
    } finally {
      const state = await owner.status(id);
      t.diagnostic(JSON.stringify({ status: state.status, A: node(state, 'A')?.status, B: node(state, 'B')?.status, calls }));
      await owner.close();
    }
  });

for (const phase of ['work', 'analysis']) test(`R05 cancel paused ${phase}`, { timeout: 15_000 }, async t => {
  const flow = graphFlow([{ id: 'island', kind: 'wait', wait: 'input', message: 'independent', verify: pass },
    { id: 'job', kind: 'agent', agent, prompt: 'offline', verify: pass,
      recovery: { analysis: agent, coordinator: agent, maxRetries: 1 } }]);
  const directory = temp(t), entered = Promise.withResolvers<void>();
  const script = scripted(...(phase === 'analysis' ? [reply('bad')] : []), async (_ctx, opts) => {
    const signal = opts!.signal!;
    entered.resolve();
    if (!signal.aborted) await new Promise<void>(r => signal.addEventListener('abort', () => r(), { once: true }));
    return reply('unused');
  });
  const engine = new Workflows({ ...script, directory, workflows: [flow] });
  const run = await engine.start(flow.name, 'pause and cancel');
  try {
    await Promise.race([entered.promise, run.done.then(() => assert.fail('missed provider'))]);
    const paused = await engine.pause(run.id);
    assert.equal(paused.status, 'paused');
    const g = paused.graphs![0], job = node(paused, 'job')!, binding = paused.turns.at(-1)!.graph!;
    assert.equal(binding.phase, phase);
    if (phase === 'analysis') assert.equal(job.reason, 'verification_failed');
    const pending = await engine.cancelNode(run.id, { position: g.position, generation: g.generation, node: job.key, revision: job.revision });
    assert.equal(node(pending, 'job')?.status, 'cancelling');
    assert.equal(pending.turns.at(-1)?.graph?.promptHash, binding.promptHash);
    const fresh = scripted();
    const owner = new Workflows({ ...fresh, directory, workflows: [flow] });
    try {
      const waiting = await (await owner.resume(run.id)).done;
      assert.equal(node(waiting, 'job')?.status, 'cancelled');
      assert.equal(waiting.status, 'waiting');
      await owner.respond(run.id, node(waiting, 'island')!.wait!.key, { type: 'answer', value: 'OK' });
      const state = await (await owner.resume(run.id)).done;
      assert.deepEqual([node(state, 'job')?.status, node(state, 'island')?.status], ['cancelled', 'verified']);
      assert.deepEqual(state.turns.map(x => x.graph?.promptHash), paused.turns.map(x => x.graph?.promptHash));
      assert.equal(fresh.faux.state.callCount, 0);
    } finally {
      t.diagnostic(JSON.stringify({ phase, before: job.reason, pending: node(pending, 'job')?.reason, newCalls: fresh.faux.state.callCount }));
      await owner.close();
    }
  } finally { await engine.close(); }
});

test('R06 trusted definition throws after verified graph; writer publishes redacted interruption', { timeout: 12_000 }, async t => {
  const marker = 'PRIVATE_SYNTHETIC_ERROR';
  const release = Promise.withResolvers<void>(), entered = Promise.withResolvers<void>();
  const flow: Workflow = { name: 'interruption', version: 1, graphFormat: 1, async run(ctx) {
    await ctx.graph({ id: 'g', generation: 1, version: 1, nodes: [{ id: 'done', kind: 'reduce', reduce: () => 'OK', verify: pass }] });
    entered.resolve(); await release.promise;
    throw new Error(marker);
  } };
  const opts = { ...scripted(), directory: temp(t), workflows: [flow] };
  const owner = new Workflows(opts), reader = new Workflows(opts);
  const run = await owner.start(flow.name, 'PRIVATE_SYNTHETIC_GOAL');
  let detached = 0;
  let stop: (() => void) | undefined;
  try {
    await Promise.race([entered.promise, run.done.then(() => assert.fail('missed definition'))]);
    const live = await owner.observeGraph(run.id);
    assert.ok(live?.realtime);
    stop = watchGraph(live, after => reader.observeGraph(run.id, after), () => {}, () => { detached++; });
    release.resolve();
    await assert.rejects(run.done, new RegExp(marker));
    const frame = await reader.observeGraph(run.id);
    assert.ok(frame);
    const saved = await reader.status(run.id);
    assert.equal(saved.status, 'interrupted');
    assert.equal(node(saved, 'done')?.status, 'verified');
    assert.ok(!JSON.stringify(frame).includes('PRIVATE_SYNTHETIC_'));
    t.diagnostic(JSON.stringify({ locked: saved.status, projected: frame.snapshot.status, realtime: frame.realtime, redacted: true }));
    assert.deepEqual([frame.realtime, frame.snapshot.status, graphWatchFinished(frame)], [false, 'interrupted', true]);
    await until(() => detached, n => n === 1, 'subscription detached');
  } finally { release.resolve(); stop?.(); await owner.close(); }
});
