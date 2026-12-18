import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { Workflows, type Workflow } from '../src/index.ts';
import { agent, reply, scripted } from './support.ts';

export const sequence: Workflow = {
  name: 'pair', version: 1,
  async run(ctx) {
    const first = await ctx.run({ id: 'A', agent, prompt: ctx.goal, verify: s => s === 'one' });
    if (first.status === 'verified') {
      await ctx.run({ id: 'B', agent, prompt: 'do B', verify: s => s === 'two' });
    }
  }
};

export const retry: Workflow = {
  name: 'retry', version: 1,
  async run(ctx) {
    await ctx.run({
      id: 'one', agent, prompt: 'complete', verify: s => s === 'ok',
      recovery: { maxRetries: 1, analysis: agent, coordinator: agent }
    });
  }
};

export const answered: Workflow = {
  name: 'answered', version: 1,
  async run(ctx) {
    await ctx.run({
      id: 'ready', agent, prompt: ctx.goal,
      verify(text) {
        if (import.meta.main) process.exit(73);
        return text === 'sealed';
      }
    });
  }
};

if (import.meta.main) {
  const directory = process.argv[2];
  const flow = [sequence, retry, answered].find(f => f.name === process.argv[3]) ?? sequence;
  const crash = () => process.exit(73);
  const script = flow === answered ? scripted(reply('sealed')) :
    flow === sequence ? scripted(reply('one'), crash) :
    scripted(reply('bad'), reply('draft'), reply('{"action":"retry"}'), crash);
  const run = await new Workflows({ ...script, directory, workflows: [flow] }).start(flow.name, 'do A');
  writeFileSync(join(directory, 'id'), run.id);
  await run.done;
}
