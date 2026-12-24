import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout } from 'node:timers/promises';
import { Workflows, type Action, type Workflow } from '../src/index.ts';
import { agent, reply, scripted } from './support.ts';

const task = (id: string, prompt: string) => ({ id, prompt, verify: (text: string) => text === 'sealed' });

export const continuity: Workflow = {
  name: 'continuity', version: 1,
  async run(ctx) {
    const handle = await ctx.spawn('owner', agent);
    await ctx.send(handle, task('first', 'historical seed'));
    await ctx.set('counter', 1);
    const old = await ctx.get('counter');
    await ctx.artifact('original', { value: old ?? null });
    await ctx.evidence('origin', { source: { kind: 'artifact', id: 'original' }, data: { measured: true } });
    await ctx.set('counter', 2);
    const result = await ctx.send(handle, {
      ...task('second', 'review ' + old + ': ' + JSON.stringify((await ctx.readArtifact('original'))?.data)),
      verify(text) {
        if (import.meta.main) process.exit(74);
        return text === 'sealed';
      }
    });
    await ctx.conclude({ passed: result.status === 'verified', output: { old: old ?? null, latest: (await ctx.get('counter')) ?? null },
      evidence: ['origin'] });
  }
};

export function publication(directory: string, crash?: string): Workflow {
  const ledger = join(directory, 'effects');
  const calls = join(directory, 'reconciliations');
  const write: Action = {
    version: 1,
    async execute({ key }) {
      appendFileSync(ledger, key + '\n');
      if (crash === 'effect' || crash === 'unknown') process.exit(75);
      if (crash === 'active') {
        process.stdout.write('holding the writer\n');
        await setTimeout(15000);
      }
      return { reference: key };
    },
    async reconcile({ key }) {
      appendFileSync(calls, key + '\n');
      return existsSync(ledger) && readFileSync(ledger, 'utf8').trim().split('\n').includes(key) ?
        { status: 'completed', output: { reference: key } } : { status: 'unknown' };
    }
  };
  return {
    name: 'publication', version: 1, uses: { actions: ['private:write'] }, resources: { actions: { write } },
    async run(ctx) {
      const receipt = await ctx.action({ id: 'record', action: 'private:write', input: { goal: ctx.goal } });
      if (crash === 'receipt') process.exit(75);
      await ctx.evidence('recorded', { source: { kind: 'action', id: 'record' }, data: receipt.output });
      await ctx.conclude({ passed: true, output: receipt.output, evidence: ['recorded'] });
    }
  };
}

export const waiting: Workflow = {
  name: 'waiting', version: 1,
  uses: { actions: ['private:record'] },
  resources: { actions: { record: {
    version: 1, requiresApproval: true,
    async execute({ input }) { return input; },
    async reconcile() { return { status: 'unknown' }; }
  } } },
  async run(ctx) {
    const data = await ctx.waitFor({ id: 'report', kind: 'event', message: 'Supply offline measurement' });
    const result = await ctx.action({ id: 'record', action: 'private:record', input: data,
      approval: { message: 'Confirm the measured value' } });
    await ctx.conclude({ passed: true, output: result.output });
  }
};

if (import.meta.main) {
  const directory = process.argv[2];
  const variant = process.argv[3];
  const flow = variant.startsWith('continuity') ? continuity : variant === 'waiting' ? waiting : publication(directory, variant);
  const script = scripted(reply('sealed'), ctx => {
    if (!JSON.stringify(ctx.messages).includes('historical seed') || ctx.messages.filter(m => m.role === 'user').length !== 2) process.exit(76);
    if (variant === 'continuity-pending') process.exit(74);
    return reply('sealed');
  });
  const run = await new Workflows({ ...script, directory, workflows: [flow] }).start(flow.name, 'fixture');
  writeFileSync(join(directory, 'id'), run.id);
  await run.done;
}
