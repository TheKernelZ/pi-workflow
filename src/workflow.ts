import { randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Harness } from '@earendil-works/pi-durable';
import { invoke, journal, open, snapshot } from './runtime.ts';
import type { Options, Run, Workflow, Result, State } from './types.ts';

export class Workflows {
  private readonly options: Options;

  constructor(options: Options) {
    this.options = options;
  }

  async start(name: string, goal: string): Promise<Run> {
    const workflow = this.options.workflows.find(flow => flow.name === name);
    if (!workflow) throw new Error('Unknown workflow: ' + name);
    const id = randomUUID();
    const dir = join(this.options.directory, id);
    mkdirSync(dir, { mode: 0o700, recursive: true });
    const h = await open(join(dir, 'workflow.sqlite'), this.options.models);
    try {
      await h.root(bg);
      const initial: State = {
        id, workflow: name, version: workflow.version, goal, model: this.options.model,
        status: 'running', steps: [], turns: []
      };
      await h.commit(async tx => { (await tx.doc(journal)).run = initial; }, bg);
      return { id, done: execute(h, workflow, goal).finally(() => h.close(bg)) };
    } catch (error) {
      await h.close(bg);
      throw error;
    }
  }
}

async function execute(h: Harness, workflow: Workflow, goal: string): Promise<State> {
  h.resume();
  const used = new Set<string>();
  await workflow.run({
    goal,
    async run(task) {
      if (used.has(task.id)) throw new Error('Duplicate step: ' + task.id);
      used.add(task.id);
      const { text, error } = await invoke(h, task.id, task.agent, task.prompt);
      const result: Result = !error && task.verify(text) === true
        ? { id: task.id, status: 'verified', text }
        : { id: task.id, status: 'blocked', text, reason: error || 'verification failed' };
      await h.commit(async tx => { (await tx.doc(journal)).run!.steps.push(result); }, bg);
      return result;
    }
  });
  await h.commit(async tx => {
    const run = (await tx.doc(journal)).run!;
    run.status = run.steps.length && run.steps.every(s => s.status === 'verified') ? 'completed' : 'blocked';
  }, bg);
  return snapshot(h);
}
