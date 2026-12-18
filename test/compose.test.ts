import test from 'node:test';
import assert from 'node:assert/strict';
import { Type } from '@earendil-works/pi-ai';
import { fauxToolCall } from '@earendil-works/pi-ai/providers/faux';
import { defineTool } from '@earendil-works/pi-durable';
import { Workflows, type Task, type Workflow } from '../src/index.ts';
import { agent, scripted, reply, temp } from './support.ts';

const step = (id: string): Task => ({ id, agent, prompt: id, verify: text => text === 'ok' });

test('parallel joins in input order, isolates failure, and blocks only downstream dependencies', async t => {
  const both = Promise.withResolvers<void>();
  const script = scripted(async () => {
    await both.promise;
    return reply('bad');
  }, () => {
    both.resolve();
    return reply('ok');
  }, reply('ok'));
  let order: string[] = [];
  const flow: Workflow = {
    name: 'fork', version: 1,
    async run(ctx) {
      const pair = await ctx.parallel([step('A'), step('B')]);
      order = pair.map(r => r.id);
      const failed = pair.find(s => s.status === 'blocked')!;
      const good = pair.find(s => s.status === 'verified')!;
      await ctx.run({ ...step('dependent'), needs: [failed.id] });
      if (good) await ctx.run({ ...step('independent'), needs: [good.id] });
    }
  };
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const state = await (await engine.start('fork', 'hello')).done;
  assert.deepEqual(order, ['A', 'B']);
  assert.equal(state.status, 'blocked');
  assert.equal(state.steps.find(s => s.id === 'independent')?.status, 'verified');
  assert.match(state.steps.find(s => s.id === 'dependent')!.reason!, /dependency/);
  assert.equal(state.turns.length, 3);
  assert.equal(new Set(state.turns.map(turn => turn.conversation)).size, 3);
});

test('context is opt-in, independent of agent names, and excludes unverified output', async t => {
  const prompts: string[] = [];
  const script = scripted(reply('priorFact'), reply('badData'),
    ctx => { prompts.push(JSON.stringify(ctx)); return reply('ok'); },
    ctx => { prompts.push(JSON.stringify(ctx)); return reply('ok'); });
  const flow: Workflow = {
    name: 'views', version: 1,
    async run(ctx) {
      await ctx.run({ ...step('producer'), verify: text => text === 'priorFact' });
      await ctx.run(step('failure'));
      await ctx.run({ ...step('fresh'), agent: { ...agent, name: 'coordinator' } });
      await ctx.run({ ...step('broad'), agent: { ...agent, name: 'x' }, view: { goal: true, results: 'all' } });
    }
  };
  const run = await new Workflows({ ...script, directory: temp(t), workflows: [flow] }).start('views', 'globalGoal');
  await run.done;
  assert.doesNotMatch(prompts[0], /priorFact|globalGoal|badData/);
  assert.match(prompts[1], /priorFact/);
  assert.match(prompts[1], /globalGoal/);
  assert.doesNotMatch(prompts[1], /badData/);
});

test('invoking a tool requires all three grants: registry, role and step', async t => {
  let calls = 0;
  const lookup = defineTool({
    name: 'lookup', description: 'Read an immutable fixture', parameters: Type.Object({}), replay: 'safe',
    async execute() {
      calls++;
      return { output: [{ type: 'text', text: 'fixture' }] };
    }
  });
  const reader = { ...agent, tools: ['lookup'] };
  const script = scripted(reply(fauxToolCall('lookup', {}), { stopReason: 'toolUse' }), reply('ok'));
  const flow: Workflow = {
    name: 'tools', version: 1,
    async run(ctx) {
      await ctx.run({ ...step('test'), agent: reader, allow: ctx.goal === 'permit' ? ['lookup'] : [] });
    }
  };
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow], readOnlyTools: [lookup] });
  await assert.rejects((await engine.start('tools', 'deny')).done, /denied/);
  assert.equal(script.faux.state.callCount, 0);
  const result = await (await engine.start('tools', 'permit')).done;
  assert.equal(result.status, 'completed');
  assert.equal(calls, 1);
  const forged = scripted(reply(fauxToolCall('lookup', {}), { stopReason: 'toolUse' }), reply('ok'));
  const noGrant: Workflow = {
    name: 'denied', version: 1,
    async run(ctx) { await ctx.run({ ...step('none'), allow: ['lookup'] }); }
  };
  const anonymous = new Workflows({
    ...forged, directory: temp(t), workflows: [noGrant], readOnlyTools: [lookup]
  });
  await (await anonymous.start('denied', 'test')).done;
  assert.equal(calls, 1, 'a forged request must not execute a tool absent from the role');
});

test('duplicate keys, empty groups and hidden dependencies cannot silently succeed', async t => {
  const flows: Workflow[] = [
    {
      name: 'duplicate', version: 1,
      async run(ctx) { await ctx.parallel([step('a'), step('a')]); }
    },
    { name: 'empty', version: 1, async run(ctx) { await ctx.parallel([]); } },
    {
      name: 'missing', version: 1,
      async run(ctx) { await ctx.run({ ...step('a'), needs: ['does_not_exist'] }); }
    }
  ];
  const script = scripted();
  const engine = new Workflows({ ...script, directory: temp(t), workflows: flows });
  await assert.rejects((await engine.start('duplicate', 'x')).done, /duplicate/);
  await assert.rejects((await engine.start('empty', 'x')).done, /tasks per group/);
  assert.equal((await (await engine.start('missing', 'x')).done).status, 'blocked');
  assert.equal(script.faux.state.callCount, 0);
});
