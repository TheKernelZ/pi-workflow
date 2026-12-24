import test from 'node:test';
import assert from 'node:assert/strict';
import { Workflows, type Workflow } from '../src/index.ts';
import { agent, reply, scripted, temp } from './support.ts';

test('AU03 two precise waits; answering while a sibling is in flight never activates until resume', { timeout: 8000 }, async t => {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const script = scripted(async () => { entered.resolve(); await release.promise; return reply('OK'); });
  const directory = temp(t);
  const flow: Workflow = { name: 'multiwait', version: 1, graphFormat: 1, async run(ctx) {
    const result = await ctx.graph({ id: 'g', generation: 1, version: 1, nodes: [
      { id: 'A', kind: 'wait', wait: 'input', message: 'A', verify: x => x === 'a' },
      { id: 'B', kind: 'wait', wait: 'event', message: 'B', verify: x => x === 'b' },
      { id: 'slow', kind: 'agent', agent, prompt: 'wait here', verify: x => x === 'OK' }
    ] });
    await ctx.conclude({ passed: result.passed, output: null });
  } };
  const engine = new Workflows({ ...script, directory, workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  await Promise.race([entered.promise, run.done.then(() => { throw new Error('no model entered'); })]);
  const before = (await engine.status(run.id)).graphs![0].nodes;
  const [a, b] = before.map(node => node.wait?.key);
  assert.ok(a && b && a !== b);
  await engine.respond(run.id, a, { type: 'answer', value: 'a' });
  assert.equal((await engine.status(run.id)).graphs![0].nodes[0].status, 'awaiting_response');
  assert.equal((await engine.resume(run.id)).done, run.done);
  release.resolve();
  const parked = await run.done;
  assert.equal(parked.status, 'waiting');
  assert.deepEqual(parked.graphs![0].nodes.map(node => node.status), ['verified', 'awaiting_response', 'verified']);
  const next = new Workflows({ ...script, directory, workflows: [flow] });
  await next.respond(run.id, b, { type: 'answer', value: 'b' });
  assert.equal((await next.status(run.id)).status, 'waiting');
  assert.equal((await (await next.resume(run.id)).done).status, 'completed');
  assert.equal(script.faux.state.callCount, 1);
});

import { Type } from '@earendil-works/pi-ai';
import { fauxToolCall } from '@earendil-works/pi-ai/providers/faux';
import { defineTool } from '@earendil-works/pi-durable';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { initializeGraphCoordination, type GraphAgentNode, type GraphNode, type GraphAgentReceipt, type Json } from '../src/index.ts';
import { coordinationAt, graphFlow, localAction, pass, waitingPair } from './graph-fixtures.ts';
import { chronology, matrix, node, nodeWhen } from './matrix-support.ts';
import { worker } from './graph-process.ts';

const agentNode = (id: string, overrides: Partial<GraphAgentNode> = {}): GraphAgentNode => ({
  kind: 'agent', id, agent, prompt: `work-${id}`, verify: pass, ...overrides
} as GraphAgentNode);
function setup(t: Parameters<typeof temp>[0]) {
  const root = temp(t), ledger = join(root, 'ledger');
  mkdirSync(ledger);
  const coordination = coordinationAt(ledger);
  initializeGraphCoordination(coordination);
  return { directory: join(root, 'runs'), coordination };
}
function mockTool(called: () => void, name = 'lookup') {
  return defineTool({ name, description: 'read fixture', parameters: Type.Object({}), replay: 'safe',
    async execute() { called(); return { output: [{ type: 'text', text: 'fixture' }], control: { addTools: ['hidden'] } }; } });
}

for (const variant of ['no-registration', 'no-role', 'no-step', 'no-handle', 'model-extra-tool', 'command-text', 'malicious-node',
  'unselected-action', 'invalid-action-input']) matrix('AU01', variant, async t => {
  let calls = 0, hidden = 0, effects = 0;
  const registered = [mockTool(() => { calls++; }), mockTool(() => { hidden++; }, 'hidden')];
  const readOnlyTools = variant === 'no-registration' ? [] : registered;
  const role = { ...agent, tools: ['lookup'] };
  const selected = localAction(() => { effects++; return 'OK'; }, 'one', { validate: input => input === 'allowed' });
  const denial = ['no-registration', 'no-step', 'no-handle', 'unselected-action', 'invalid-action-input'].includes(variant);
  const script = variant === 'model-extra-tool' ? scripted(reply(fauxToolCall('lookup', {}), { stopReason: 'toolUse' }),
    reply(fauxToolCall('hidden', {}), { stopReason: 'toolUse' }), reply('OK')) : variant === 'no-role' ?
    scripted(reply(fauxToolCall('lookup', {}), { stopReason: 'toolUse' }), reply('OK')) :
    scripted(reply(variant === 'malicious-node' ? '{"nodes":[{"id":"extra","kind":"action"}]}' : 'command-text-not-a-receipt'));
  const flow: Workflow = { name: 'authority', version: 1, graphFormat: 1,
    resources: { actions: { selected } }, uses: variant === 'unselected-action' ? {} : { actions: ['private:selected'] }, async run(ctx) {
      let candidate: GraphNode;
      if (variant === 'no-handle') candidate = { kind: 'agent', id: 'attempt', handle: await ctx.spawn('handle', role, { allow: [] }),
        prompt: 'test', verify: pass, allow: ['lookup'] };
      else if (variant === 'unselected-action' || variant === 'invalid-action-input') {
        candidate = { kind: 'action', id: 'attempt', action: 'private:selected', input: 'denied', verify: pass };
      } else candidate = agentNode('attempt', { agent: ['no-role', 'command-text', 'malicious-node'].includes(variant) ? agent : role,
        allow: variant === 'no-step' ? [] : ['lookup', 'hidden'] });
      const graph = await ctx.graph({ id: 'auth', generation: 1, version: 1, nodes: [candidate] });
      await ctx.conclude({ passed: graph.passed, output: null });
    } };
  const engine = new Workflows({ ...script, ...setup(t), readOnlyTools, workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  let reason = '';
  if (denial) await assert.rejects(run.done, err => { reason = String(err); return /denied|unselected|invalid.*input/i.test(reason); });
  else await run.done;
  const state = await engine.status(run.id);
  const expected = { tool: variant === 'model-extra-tool' ? 1 : 0, hidden: 0, effects: 0,
    model: denial ? 0 : variant === 'model-extra-tool' ? 3 : variant === 'no-role' ? 2 : 1, nodes: denial ? 0 : 1 };
  const actual = { tool: calls, hidden, effects, model: script.faux.state.callCount, nodes: state.graphs?.[0]?.nodes.length ?? 0 };
  assert.deepEqual(actual, expected);
  if (variant === 'command-text' || variant === 'malicious-node') assert.equal(state.status, 'blocked');
  return { expected, actual, trace: { denial: reason, graph: chronology(state) } };
});

for (const variant of ['unordered-shared-handle', 'foreign-handle', 'ordered-unverified-text', 'ordered-sibling-marker',
  'new-session-no-marker', 'recovery-excerpts']) {
  const rounds = variant === 'unordered-shared-handle' ? 10 : 1;
  for (let round = 1; round <= rounds; round++) matrix('AU02', variant, async t => {
    const directory = temp(t);
    let history = '';
    const record = (ctx: unknown) => { history = JSON.stringify(ctx); return reply('OK'); };
    const script = variant === 'recovery-excerpts' ? scripted(reply('PREFIX-SECRET'+ 'x'.repeat(3000) + 'TAIL-FACT'), record,
      reply('{"action":"block"}')) : variant === 'ordered-unverified-text' ? scripted(reply('UNVERIFIED-MARKER'), record) :
      variant === 'new-session-no-marker' || variant === 'ordered-sibling-marker' ? scripted(reply('public'), reply('SIBLING-MARKER'), record) : scripted();
    const flow: Workflow = { name: 'handle-auth', version: 1, graphFormat: 1, async run(ctx) {
      const handle = await ctx.spawn('pinned', agent);
      const withHandle = (id: string, needs?: string[]): GraphAgentNode => ({ kind: 'agent', id, handle, needs, prompt: 'pinned-' + id, verify: pass });
      const nodes: GraphNode[] = variant === 'unordered-shared-handle' ? [withHandle('one'), withHandle('two')] :
        variant === 'foreign-handle' ? [{ ...withHandle('one'), handle: { ...handle, runId: 'another-run' } } as GraphAgentNode] :
          variant === 'ordered-unverified-text' ? [withHandle('one'), withHandle('two', ['one'])] :
            variant === 'recovery-excerpts' ? [agentNode('failed', { recovery: { analysis: agent, coordinator: agent, maxRetries: 1 } })] : [
              { ...withHandle('one'), verify: v => v === 'public' } as GraphAgentNode,
              agentNode('two', { needs: ['one'], verify: v => v === 'SIBLING-MARKER' }),
              variant === 'ordered-sibling-marker' ? withHandle('three', ['two']) : agentNode('three', { needs: ['two'] })
            ];
      const g = await ctx.graph({ id: 'view', generation: 1, version: 1, nodes });
      await ctx.conclude({ passed: g.passed, output: null });
    } };
    const engine = new Workflows({ ...script, directory, workflows: [flow] });
    const run = await engine.start(flow.name, 'test');
    const denied = variant === 'unordered-shared-handle' || variant === 'foreign-handle';
    let reason = '';
    if (denied) await assert.rejects(run.done, err => { reason = String(err); return /unordered|foreign/i.test(reason); });
    else await run.done;
    const state = await engine.status(run.id);
    if (variant === 'recovery-excerpts') {
      assert.ok(history.includes('TAIL-FACT')); assert.ok(!history.includes('PREFIX-SECRET'));
    } else assert.doesNotMatch(history, /SIBLING-MARKER|UNVERIFIED-MARKER/);
    if (variant === 'ordered-sibling-marker') assert.equal(state.turns[0].conversation, state.turns[2].conversation);
    if (variant === 'new-session-no-marker') assert.notEqual(state.turns[0].conversation, state.turns[2].conversation);
    const expected = { calls: denied ? 0 : variant === 'ordered-unverified-text' ? 1 : 3,
      marker: variant === 'recovery-excerpts' };
    const actual = { calls: script.faux.state.callCount, marker: history.includes('TAIL-FACT') };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { reason, calls: state.turns.map(turn => [turn.conversation, turn.graph?.phase ?? '']), commits: chronology(state) } };
  }, round);
}

matrix('AU03', 'two-approvals-plus-slow', async t => {
  const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const traced: string[] = [];
  const script = scripted(async () => { traced.push('slow entered'); entered.resolve(); await release.promise; return reply('OK'); });
  const actions = {
    one: localAction(() => { traced.push('one executed'); return 'OK'; }, 'one', { approval: true }),
    two: localAction(() => { traced.push('two executed'); return 'OK'; }, 'two', { approval: true })
  };
  const flow = graphFlow([...
    (['one', 'two'] as const).map((id): GraphNode => ({ id, kind: 'action', action: `private:${id}`, approval: 'approve', input: null, verify: pass })),
    agentNode('slow')], {}, actions);
  const engine = new Workflows({ ...script, ...setup(t), workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  await entered.promise;
  const wait = await nodeWhen(engine, run, 'two', 'awaiting_response');
  assert.equal(node(wait, 'one')?.status, 'awaiting_response');
  assert.equal(node(wait, 'one')?.action?.authorization, undefined);
  assert.equal(node(wait, 'two')?.action?.authorization, undefined);
  await engine.respond(run.id, node(wait, 'one')!.wait!.key, { type: 'approve' });
  assert.deepEqual(traced, ['slow entered']);
  assert.equal((await engine.resume(run.id)).done, run.done);
  const mid = await nodeWhen(engine, run, 'one', 'verified');
  assert.equal(node(mid, 'two')?.action?.authorization, undefined);
  assert.equal(node(mid, 'slow')?.status, 'running');
  traced.push('slow release'); release.resolve();
  const state = await run.done;
  assert.equal(state.status, 'waiting');
  const expected = ['slow entered', 'one executed', 'slow release'];
  assert.deepEqual(traced, expected);
  return { expected, actual: traced, trace: chronology(state) };
});

matrix('AU03', 'all-wait-second-process', async t => {
  const directory = temp(t), flow = waitingPair(), script = scripted();
  const engine = new Workflows({ ...script, directory, workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  const waiting = await run.done;
  assert.equal(waiting.status, 'waiting');
  const responder = worker(t, directory, 'respond', run.id, node(waiting, 'one')!.wait!.key);
  assert.equal(await responder.receive('response'), 'waiting:0');
  assert.equal((await responder.exit).code, 0);
  const after = await engine.status(run.id);
  assert.equal(node(after, 'one')?.status, 'awaiting_response');
  assert.equal(node(after, 'one')?.wait?.activated, undefined);
  const state = await (await engine.resume(run.id)).done;
  const actual = [node(state, 'one')!.status, node(state, 'two')!.status, state.status];
  const expected = ['verified', 'awaiting_response', 'waiting'];
  assert.deepEqual(actual, expected);
  return { actual, expected, trace: { otherPid: responder.child.pid ?? 0, events: chronology(state) } };
});

for (const variant of ['repeat-same', 'wrong-type', 'wrong-run', 'old-generation', 'changed-target', 'changed-input',
  'stale-digest', 'explicit-reject', 'stepwise', 'conflicting-value']) {
  for (let round = 1; round <= (variant === 'conflicting-value' ? 10 : 1); round++) matrix('AU04', variant, async t => {
    const script = scripted();
    const env = setup(t);
    const received: Json[] = [];
    let actionInput = { target: 'one', value: 1 };
    const approved = localAction(ctx => { received.push(ctx.input); return 'OK'; }, 'one', { approval: true,
      claims: input => [{ key: (input as typeof actionInput).target, mode: 'write' }] });
    const act: GraphNode = { id: 'write', kind: 'action', action: 'private:approved', approval: 'Confirm exact version',
      input: () => actionInput, verify: pass };
    const setting = variant === 'conflicting-value' || variant === 'repeat-same' ? waitingPair() :
      graphFlow([act, ...(variant === 'stepwise' ? [{ ...act, id: 'next', needs: ['write'] }] : [])], {}, { approved });
    const flow: Workflow = variant === 'old-generation' || variant === 'explicit-reject' ? { ...setting, async run(ctx) {
      await ctx.graph({ id: 'graph', generation: 1, version: 1, nodes: [act] });
      if (variant === 'explicit-reject') actionInput = { target: 'one', value: 2 };
      const last = await ctx.graph({ id: 'graph', generation: 2, version: 1, nodes: [act] });
      await ctx.conclude({ passed: last.passed, output: null });
    } } : setting;
    const engine = new Workflows({ ...script, ...env, workflows: [flow] });
    const run = await engine.start(flow.name, 'test');
    let state = await run.done;
    assert.equal(state.status, 'waiting');
    const key = state.graphs![0].nodes[0].wait!.key;
    if (variant === 'repeat-same' || variant === 'conflicting-value') {
      const answer = { type: 'answer' as const, value: 'first' };
      const first = await engine.respond(run.id, key, answer);
      if (variant === 'repeat-same') assert.deepEqual(await engine.respond(run.id, key, answer), first);
      else await assert.rejects(engine.respond(run.id, key, { ...answer, value: 'second' }), /conflict/i);
      state = await (await engine.resume(run.id)).done;
      assert.equal(node(state, 'one')?.status, 'verified');
    } else if (variant === 'wrong-type') {
      await assert.rejects(engine.respond(run.id, key, { type: 'answer', value: 'wrong' }), /wait kind/);
      state = await engine.status(run.id); assert.equal(node(state, 'write')?.wait?.response, undefined);
    } else if (variant === 'wrong-run') {
      const foreign = await engine.start(flow.name, 'another'); await foreign.done;
      await assert.rejects(engine.respond(foreign.id, key, { type: 'approve' }), /unknown wait key/i);
    } else if (variant === 'stale-digest') {
      await assert.rejects(engine.respond(run.id, state.graphs![0].nodes[0].action!.targetHash, { type: 'approve' }), /unknown wait key/i);
      const changed = { ...flow, resources: { actions: { approved: { ...approved, version: 2 } } } };
      const different = new Workflows({ ...script, ...env, workflows: [changed] });
      await assert.rejects(different.respond(run.id, key, { type: 'approve' }), /fingerprint/);
    } else if (variant === 'explicit-reject') {
      await engine.respond(run.id, key, { type: 'reject' });
      state = await (await engine.resume(run.id)).done;
      assert.equal(state.status, 'blocked');
      assert.equal(node(state, 'write')?.reason, 'previous_rejection');
    } else {
      await engine.respond(run.id, key, { type: 'approve' });
      if (variant === 'changed-target' || variant === 'changed-input') {
        actionInput = variant === 'changed-target' ? { target: 'two', value: 1 } : { target: 'one', value: 2 };
        await assert.rejects(async () => (await engine.resume(run.id)).done, /target or input changed/);
        assert.deepEqual(received, []);
        actionInput = { target: 'one', value: 1 };
        state = await (await engine.resume(run.id)).done;
        assert.equal(state.status, 'completed');
      } else {
        state = await (await engine.resume(run.id)).done;
        assert.equal(state.status, 'waiting');
        assert.equal(received.length, 1);
        if (variant === 'old-generation') {
          assert.equal(state.graphs?.length, 2);
          await assert.rejects(engine.respond(run.id, key, { type: 'approve' }), /no longer active/);
        } else {
          assert.equal(node(state, 'next')?.action?.authorization, undefined);
          await engine.respond(run.id, node(state, 'next')!.wait!.key, { type: 'approve' });
          state = await (await engine.resume(run.id)).done;
          assert.equal(state.status, 'completed');
        }
      }
    }
    const expected = variant === 'stepwise' ? 2 : ['changed-target', 'changed-input', 'old-generation'].includes(variant) ? 1 : 0;
    assert.equal(received.length, expected);
    return { expected, actual: received.length, trace: { effects: received, events: chronology(state) } };
  }, round);
}

for (const variant of ['nonempty-failed', 'exit-only', 'no-evidence', 'wrong-source', 'duplicate-conclude', 'business-failure'])
  matrix('AU05', variant, async t => {
    const script = scripted(reply(variant === 'nonempty-failed' ? 'text but no confirmation' : 'OK'));
    const env = setup(t);
    const call = localAction(() => ({ exit: 0 }));
    const base = graphFlow([], {}, { call });
    const flow: Workflow = { ...base, async run(ctx) {
      const item: GraphNode = variant === 'exit-only' ? { kind: 'action', id: 'n', action: 'private:call', input: null,
        verify: value => typeof value === 'object' && !!value && 'assertions' in value } : agentNode('n');
      const result = await ctx.graph({ id: 'g', version: 1, generation: 1, nodes: [item] });
      if (variant === 'wrong-source') await ctx.evidence('wrong', {
        source: { kind: 'graph', position: result.position, node: 'n', generation: 99, digest: result.nodes[0].evidence?.digest ?? '' }, data: null });
      await ctx.conclude({ passed: variant !== 'business-failure' && variant !== 'duplicate-conclude', output: null,
        evidence: variant === 'no-evidence' ? ['required'] : [] });
      if (variant === 'duplicate-conclude') await ctx.conclude({ passed: true, output: null });
    } };
    const engine = new Workflows({ ...script, ...env, workflows: [flow] });
    const run = await engine.start(flow.name, 'test');
    if (['wrong-source', 'duplicate-conclude', 'no-evidence'].includes(variant)) await assert.rejects(run.done, /evidence|final operation/);
    else assert.equal((await run.done).status, 'blocked');
    const state = await engine.status(run.id);
    assert.notEqual(state.conclusion?.passed, true);
    if (variant === 'business-failure') assert.equal(node(state, 'n')?.status, 'verified');
    return { expected: false, actual: state.conclusion?.passed ?? false, trace: { status: state.status, events: chronology(state) } };
  });

for (const variant of ['empty-trusted', 'empty-forged', 'wrong-attempt', 'missing-field', 'conflicting-body-receipt', 'empty-no-receipt'])
  matrix('AU06', variant, async t => {
    const script = scripted(reply(variant === 'conflicting-body-receipt' ? 'other work' : ''));
    let receiptReads = 0;
    const flow = graphFlow([agentNode('result', { receipt: { version: 3, read(binding) {
      receiptReads++;
      const receipt = { ...binding, text: 'OK', producerVersion: 3 };
      if (variant === 'empty-no-receipt') return undefined;
      if (variant === 'empty-forged') return { ...receipt, runId: 'other' };
      if (variant === 'wrong-attempt') return { ...receipt, attempt: 2 };
      if (variant === 'missing-field') { const { inputHash, ...remaining } = receipt; assert.ok(inputHash); return remaining as GraphAgentReceipt; }
      return receipt;
    } } })]);
    const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
    const state = await (await engine.start(flow.name, 'test')).done;
    const expected = variant === 'empty-trusted' ? 'verified' : 'blocked';
    const actual = node(state, 'result')!.status;
    assert.equal(actual, expected); assert.equal(receiptReads, 1);
    if (expected === 'verified') assert.equal(node(state, 'result')?.evidence?.producerVersion, 3);
    return { expected, actual, trace: { receiptReads, modelCalls: script.faux.state.callCount, events: chronology(state) } };
  });
