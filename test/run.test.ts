import test from 'node:test';
import assert from 'node:assert/strict';
import { Workflows, type Workflow } from '../src/index.ts';
import { agent, scripted, reply, temp } from './support.ts';

const single: Workflow = {
  name: 'single', version: 1,
  async run(ctx) {
    await ctx.run({ id: 'first', agent, prompt: ctx.goal, verify: text => text === 'READY' });
  }
};

test('one durable agent receives the requested instructions and must pass verification', async t => {
  let prompt = '';
  const script = scripted(ctx => { prompt = JSON.stringify(ctx); return reply('READY'); }, reply('not ready'));
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [single] });
  const run = await engine.start('single', 'Check availability');
  const state = await run.done;
  assert.equal(state.status, 'completed');
  assert.equal(state.steps[0].text, 'READY');
  assert.equal(state.steps[0].status, 'verified');
  assert.match(prompt, /Check availability/);
  assert.match(prompt, /Only report supported findings/);
  const invalid = await (await engine.start('single', 'Again')).done;
  assert.equal(invalid.status, 'blocked');
  assert.equal(invalid.steps[0].status, 'blocked');
  assert.equal(script.faux.state.callCount, 2);
});
