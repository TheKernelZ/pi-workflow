import { createHash } from 'node:crypto';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Harness, ToolRegistration } from '@earendil-works/pi-durable';
import { invoke, journal, snapshot } from './runtime.ts';
import type { Result, State, Task, Workflow } from './types.ts';

function prepare(task: Task, goal: string, prior: Map<string, Result>, available: readonly ToolRegistration[]) {
  const tools = (task.agent.tools ?? []).map(name => {
    const found = available.find(t => t.name === name);
    if (!found || !task.allow?.includes(name)) throw new Error('Tool denied: ' + name);
    return found;
  });
  const view = task.view;
  const selected = view?.results === 'all' ? [...prior.keys()] : view?.results ?? [];
  const results = selected.map(id => {
    const step = prior.get(id);
    if (!step) throw new Error('Unknown context source: ' + id);
    return { id, status: step.status, text: step.status === 'verified' ? step.text.slice(0, 2000) : '' };
  });
  const prompt = view ? JSON.stringify({
    task: task.prompt, goal: view.goal ? goal : undefined, results
  }) : task.prompt;
  if (!prompt.trim() || prompt.length > 64000) throw new Error('Invalid prompt length');
  return { task, prompt, tools };
}

async function perform(h: Harness, prepared: ReturnType<typeof prepare>, prior: Map<string, Result>): Promise<Result> {
  const { task, prompt, tools } = prepared;
  const { id } = task;
  const failed = task.needs?.find(key => prior.get(key)?.status !== 'verified');
  if (failed !== undefined) return { id, status: 'blocked', text: '', reason: 'Unverified dependency: ' + failed };
  const { text, error } = await invoke(h, id, task.agent, prompt, tools);
  try {
    if (!error && task.verify(text) === true) return { id, status: 'verified', text };
  } catch {
    return { id, status: 'blocked', text, reason: 'Verifier threw' };
  }
  return { id, status: 'blocked', text, reason: error || 'verification failed' };
}

export async function execute(h: Harness, workflow: Workflow, initial: State,
  available: readonly ToolRegistration[] = []): Promise<State> {
  const prior = new Map<string, Result>();
  const seen = new Set<string>();
  let position = 0;
  let busy = false;
  async function parallel(tasks: readonly Task[]) {
    if (busy) throw new Error('Await each group; use ctx.parallel for concurrent calls');
    busy = true;
    try {
      if (!tasks.length || tasks.length > 16 || seen.size + tasks.length > 128) {
        throw new Error('Expected 1–16 tasks per group and at most 128 steps');
      }
      const plans = tasks.map(task => {
        if (!/^[A-Za-z0-9_-]{1,80}$/.test(task.id) || seen.has(task.id)) {
          throw new Error('Invalid or duplicate step: ' + task.id);
        }
        seen.add(task.id);
        return prepare(task, initial.goal, prior, available);
      });
      const digest = createHash('sha256').update(JSON.stringify(tasks, (_key, value) =>
        typeof value === 'function' ? String(value) : value)).digest('hex');
      const index = position++;
      await h.commit(async tx => {
        const run = (await tx.doc(journal)).run!;
        if (run.groups.length === index) run.groups.push(digest);
        else if (run.groups[index] !== digest) throw new Error('Workflow definition changed; refusing replay');
      }, bg);

      const settled = await Promise.allSettled(plans.map(async plan => {
        const cached = initial.steps.find(s => s.id === plan.task.id);
        if (cached) return cached;
        const result = await perform(h, plan, prior);
        await h.commit(async tx => { (await tx.doc(journal)).run!.steps.push(result); }, bg);
        return result;
      }));
      const ordered = settled.map(item => {
        if (item.status === 'rejected') throw item.reason;
        return item.value;
      });
      for (const result of ordered) prior.set(result.id, result);
      return structuredClone(ordered);
    } finally {
      busy = false;
    }
  }

  await workflow.run({ goal: initial.goal, parallel, run: async task => (await parallel([task]))[0] });
  if (busy || position < initial.groups.length) throw new Error('Incomplete workflow replay');
  await h.commit(async tx => {
    const run = (await tx.doc(journal)).run!;
    if (run.status !== 'running') return;
    run.status = run.steps.length && run.steps.every(s => s.status === 'verified') ? 'completed' : 'blocked';
  }, bg);
  return snapshot(h);
}
