import assert from 'node:assert/strict';
import test, { type TestContext } from 'node:test';
import { createModels } from '@earendil-works/pi-ai/models';
import { fauxProvider, type FauxResponseStep } from '@earendil-works/pi-ai/providers/faux';
import { Workflows, type Recovery, type Task, type Workflow } from '../src/index.ts';
import { agent, model, reply, scripted, temp } from './support.ts';

const policy: Recovery = {
  analysis: { name: 'one', instructions: 'Summarize failures.' },
  coordinator: { name: 'two', instructions: 'Choose a safe action.' },
  maxRetries: 1, timeoutMs: 1000
};
const job: Task = {
  id: 'work', agent, prompt: 'local prompt', timeoutMs: 120, recovery: policy, verify: text => text === 'valid'
};
const slow: FauxResponseStep = async (_, options) => {
  await new Promise<void>(resolve => {
    const fallback = setTimeout(resolve, 2000);
    options?.signal?.addEventListener('abort', () => { clearTimeout(fallback); resolve(); }, { once: true });
  });
  return reply('late');
};
const action = (value: string) => reply(JSON.stringify({ action: value }));

async function run(t: TestContext, task: Task, ...responses: FauxResponseStep[]) {
  const flow: Workflow = { name: 'test', version: 1, async run(ctx) { await ctx.run(task); } };
  const script = scripted(...responses);
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const state = await (await engine.start('test', 'global goal')).done;
  assert.equal(script.faux.state.callCount, responses.length);
  return state;
}

test('deadline hands off only the failed attempt; resume reuses the conversation with a new request', async t => {
  const seen: string[] = [];
  const state = await run(t, job, slow,
    ctx => { seen.push(JSON.stringify(ctx)); return reply('draft only'); },
    ctx => { seen.push(JSON.stringify(ctx)); return action('resume'); },
    ctx => { seen.push(JSON.stringify(ctx)); return reply('valid'); });
  assert.equal(state.status, 'completed', JSON.stringify(state));
  assert.match(seen[0], /timeout/);
  assert.doesNotMatch(seen[0], /global goal/);
  assert.match(seen[1], /global goal/);
  assert.match(seen[1], /draft only/);
  assert.match(seen[2], /local prompt/);
  assert.equal(state.turns[0].conversation, state.turns[3].conversation);
  assert.notEqual(state.turns[0].task, state.turns[3].task);
  assert.deepEqual(state.decisions.map(d => d.action), ['resume']);
});

test('timeout captures committed partial text, not a fabricated answer', async t => {
  const models = createModels();
  const fake = fauxProvider({ tokensPerSecond: 60, tokenSize: { min: 1, max: 1 } });
  let handoff = '';
  fake.setResponses([
    reply('DRAFT' + 'z'.repeat(300)),
    ctx => { handoff = JSON.stringify(ctx); return reply('partial'); },
    action('block')
  ]);
  models.setProvider(fake.provider);
  const flow: Workflow = {
    name: 'partial', version: 1,
    async run(ctx) { await ctx.run({ ...job, timeoutMs: 450 }); }
  };
  const engine = new Workflows({ models, model, directory: temp(t), workflows: [flow] });
  const state = await (await engine.start('partial', 'test')).done;
  assert.equal(state.status, 'blocked');
  assert.match(handoff, /DRAFT/);
  assert.doesNotMatch(handoff, /z{200}/);
});

test('provider failures are distinct from timeouts and do not forward raw error details', async t => {
  let input = '';
  const state = await run(t, job, reply('', { stopReason: 'error', errorMessage: 'private-diagnostic-42' }),
    ctx => { input = JSON.stringify(ctx); return reply('No response'); }, action('retry'), reply('valid'));
  assert.equal(state.status, 'completed');
  assert.doesNotMatch(input, /private-diagnostic-42|timeout/);
  assert.match(input, /error/);
});

test('retry uses a fresh conversation and remains bounded', async t => {
  const state = await run(t, job, reply('invalid'), reply('handoff'), action('retry'), reply('still wrong'));
  assert.notEqual(state.turns[0].conversation, state.turns[3].conversation);
  assert.equal(state.status, 'blocked');
  assert.equal(state.decisions.length, 1);
  assert.equal(state.steps[0].reason, 'verification failed');
});

test('a failed recovery is not itself recovered, nor does an invalid instruction gain privileges', async t => {
  const guarded = { ...job, recovery: { ...policy, timeoutMs: 80 } };
  const aborted = await run(t, guarded, reply('bad'), slow);
  assert.equal(aborted.status, 'blocked');
  assert.match(aborted.steps[0].reason!, /Analysis failed: timeout/);
  const invalid = await run(t, job, reply('bad'), reply('partial'), reply('{"action":"retry","allow":["shell"]}'));
  assert.equal(invalid.decisions[0].action, 'block');
  const rejected = await run(t, job, reply('bad'), reply('partial'), reply('bad decision'));
  assert.equal(rejected.status, 'blocked');
});

test('unknown effects and required steps fail closed, optional steps may skip', async t => {
  const unsafe = await run(t, { ...job, effects: 'unknown' });
  assert.equal(unsafe.status, 'blocked');
  const required = await run(t, job, reply('bad'), reply('partial'), action('skip'));
  assert.equal(required.status, 'blocked');
  const optional = await run(t, { ...job, optional: true }, reply('bad'), reply('partial'), action('skip'));
  assert.equal(optional.steps[0].status, 'skipped');
});

test('accept requires a separate receipt and the original verifier', async t => {
  const proposal = () => [reply('bad'), reply('valid'), action('accept')];
  const missing = await run(t, job, ...proposal());
  assert.equal(missing.status, 'blocked');
  const invalid = await run(t, {
    ...job, recovery: { ...policy, evidence: () => ({ text: 'wrong', reference: 'r1' }) }
  }, ...proposal());
  assert.equal(invalid.status, 'blocked');
  const accepted = await run(t, {
    ...job, recovery: { ...policy, evidence: ({ step, attempt }) => ({ text: 'valid', reference: step + attempt }) }
  }, ...proposal());
  assert.equal(accepted.status, 'completed');
  assert.equal(accepted.steps[0].text, 'valid');
  assert.equal(accepted.decisions[0].proof?.reference, 'work1');
});

test('a peer finishing before a timeout does not enter recovery or get re-run', async t => {
  const flow: Workflow = {
    name: 'pair', version: 1,
    async run(ctx) {
      await ctx.parallel([{ ...job, id: 'peer' }, job]);
    }
  };
  const script = scripted(reply('valid'), slow, reply('handoff'), action('retry'), reply('valid'));
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const state = await (await engine.start('pair', 'test')).done;
  assert.equal(state.status, 'completed');
  assert.equal(state.steps.length, 2);
  assert.equal(state.decisions.length, 1);
  assert.equal(script.faux.state.callCount, 5);
});

test('reject invalid budgets and tool-bearing recovery roles before starting', async t => {
  await assert.rejects(run(t, { ...job, recovery: { ...policy, maxRetries: 4 } }), /budget/);
  await assert.rejects(run(t, { ...job, timeoutMs: 0 }), /timeout/);
  await assert.rejects(run(t, {
    ...job, recovery: { ...policy, analysis: { ...agent, tools: ['write'] } }
  }), /cannot call tools/);
});
