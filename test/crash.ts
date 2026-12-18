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

if (import.meta.main) {
  const directory = process.argv[2];
  const script = scripted(reply('one'), () => process.exit(73));
  const run = await new Workflows({ ...script, directory, workflows: [sequence] }).start('pair', 'do A');
  writeFileSync(join(directory, 'id'), run.id);
  await run.done;
}
